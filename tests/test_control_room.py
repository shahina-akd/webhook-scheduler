"""The control room's numbers must be true, and "Lost" must be able to move."""

import asyncio
import signal
import tempfile
import uuid
from contextlib import contextmanager

import httpx
import pytest

from tools.control_room import room as room_module
from tools.control_room.room import Room
from tools.control_room.server import create_app
from tools.harness import wait_for


@contextmanager
def control_room(system, workers=1, restart_delay=1):
    """The load starts paused, so tests decide which jobs exist."""
    names = {system.webhook_url: "orders", f"{system.webhook_url}?customer=billing": "billing"}
    with tempfile.NamedTemporaryFile("w") as output:
        system.output = output  # the supervisor reads what the workers print
        room = Room(system, names, workers, restart_delay, jobs_per_second=0, lease_seconds=3)
        room.start()
        try:
            yield room
        finally:
            room.stop()
            system.output = None


def submit(room, payload, on_unknown="retry"):
    job = room.system.submit(room.system.webhook_url, payload, on_unknown)
    room.load.accepted.append(job["id"])
    return job["id"]


@pytest.fixture
def idle(system):
    """A control room where three jobs were delivered and one was rejected."""
    with control_room(system) as room:
        job_ids = [submit(room, {}) for _ in range(3)]
        submit(room, {"receiver": "status=400"})
        wait_for(lambda: room.stats.read()["totals"]["waiting"] == 0)
        yield room, job_ids


def test_totals_match_the_database_when_idle(system, idle):
    room, _ = idle
    assert system.count_by_state() == {"succeeded": 3, "dead": 1}
    assert room.stats.read()["totals"] == {
        "accepted": 4, "delivered": 3, "waiting": 0, "needs_review": 0, "dead": 1,
        "lost": 0, "duplicates": 0,
    }


def test_a_deleted_job_counts_as_lost(system, idle):
    room, job_ids = idle
    system.db.execute("DELETE FROM attempts WHERE job_id = %s", [job_ids[0]])
    system.db.execute("DELETE FROM jobs WHERE id = %s", [job_ids[0]])
    assert room.stats.read()["totals"]["lost"] == 1


def test_a_success_the_receiver_never_saw_counts_as_lost(system, idle):
    room, job_ids = idle
    lines = system.receiver_log.read_text().splitlines(keepends=True)
    system.receiver_log.write_text("".join(line for line in lines if job_ids[0] not in line))
    assert room.stats.read()["totals"]["lost"] == 1


def test_a_killed_worker_shows_as_crashed_then_its_job_recovers(system):
    with control_room(system) as room:
        # Longer than the kill takes, but only for the first attempt.
        job_id = submit(room, {"receiver": "stall=0.8&times=1"})
        wait_for(lambda: system.received(job_id))
        room.supervisor.workers[0].process.kill()

        [worker] = wait_for(
            lambda: [w for w in room.stats.read()["workers"] if w["state"] == "crashed"]
        )
        assert 0 < worker["restarts_in"] <= 1
        assert [(j["id"], j["from_previous_process"]) for j in worker["jobs"]] == [(job_id, False)]

        [worker] = wait_for(
            lambda: [w for w in room.stats.read()["workers"] if w["state"] == "running"]
        )
        # The lease lasts 3 seconds, so the old process's job is still waiting for it.
        assert [(j["id"], j["from_previous_process"]) for j in worker["jobs"]] == [(job_id, True)]

        wait_for(lambda: room.stats.read()["totals"]["delivered"] == 1)
        after = room.stats.read()

    kinds = [e["kind"] for e in after["events"]]
    assert kinds == ["recovered", "outcome_unknown", "restarted", "crashed"]
    assert after["events"][1]["text"].endswith("outcome unknown (policy: retry)")
    assert after["totals"]["lost"] == 0
    assert after["totals"]["duplicates"] == 1  # it arrived both times


def test_pausing_and_resuming_an_endpoint_are_events(system):
    with control_room(system) as room:
        endpoint_id = next(iter(room.urls))
        for health in ("paused", "testing", "healthy"):
            system.db.execute(
                "UPDATE endpoints SET health = %s WHERE id = %s", [health, endpoint_id]
            )
            events = room.stats.read()["events"]
    assert [e["kind"] for e in events] == ["resumed", "paused"]


def request(app, method, path, json=None, **headers):
    async def send():
        transport = httpx.ASGITransport(app)
        async with httpx.AsyncClient(transport=transport, base_url="http://127.0.0.1") as client:
            return await client.request(method, path, json=json, headers=headers)

    return asyncio.run(send())


def test_the_page_and_its_files_are_served():
    app = create_app(room=None)
    page = request(app, "GET", "/")
    assert page.headers["content-type"].startswith("text/html")
    for name in ("app.js", "style.css"):
        assert name in page.text
        assert request(app, "GET", f"/{name}").status_code == 200


CONTROL = {"X-Control-Room": "1"}


def test_killing_a_worker_through_the_api_recovers_its_job(system):
    with control_room(system, workers=2) as room:
        app = create_app(room)
        read = lambda: request(app, "GET", "/stats").json()
        job_id = submit(room, {"receiver": "stall=0.8&times=1"})
        wait_for(lambda: system.received(job_id))
        [n] = [w["n"] for w in read()["workers"] if w["jobs"]]
        victim = room.supervisor.workers[n - 1].process

        kill = f"/control/workers/{n}/kill"
        assert request(app, "POST", kill, **CONTROL).status_code == 204
        assert victim.wait(timeout=1) == -signal.SIGKILL
        assert request(app, "POST", kill, **CONTROL).status_code == 409  # already dead

        # The step's limit is 10 seconds. The lease is 3 here, and 8 in the demo.
        wait_for(lambda: read()["totals"]["delivered"] == 1, timeout=10)
        wait_for(lambda: all(w["state"] == "running" for w in read()["workers"]))
        after = read()

    texts = [e["text"] for e in after["events"]]
    assert f"you killed worker {n}" in texts
    assert f"worker {n} crashed" not in texts  # one event for one kill
    assert f"job {job_id[:4]} recovered: delivered on attempt 2" in texts
    assert after["totals"]["lost"] == 0


def test_other_websites_cannot_use_the_controls(system):
    with control_room(system) as room:
        app = create_app(room)
        kill = "/control/workers/1/kill"
        assert request(app, "POST", kill).status_code == 403
        assert request(app, "POST", kill, Host="evil.example", **CONTROL).status_code == 400
        assert request(app, "GET", "/stats", Host="evil.example").status_code == 400
        # A browser asks this before it lets another site send our header.
        asked = request(
            app, "OPTIONS", kill, Origin="http://evil.example",
            **{"Access-Control-Request-Method": "POST"},
        )
        assert "access-control-allow-origin" not in asked.headers
        assert room.supervisor.workers[0].process.poll() is None

        assert request(app, "POST", "/control/workers/2/kill", **CONTROL).status_code == 404


def control(room, path, json=None):
    return request(create_app(room), "POST", f"/control/{path}", json, **CONTROL)


def endpoint_card(room, name):
    [card] = [e for e in room.stats.read()["endpoints"] if e["name"] == name]
    return card


def test_changing_the_behavior_affects_only_that_endpoint(system):
    with control_room(system) as room:
        orders, billing = room.urls
        assert control(room, f"endpoints/{orders}/behavior", {"behavior": "500s"}).status_code == 204
        assert endpoint_card(room, "orders")["behavior"] == "500s"
        assert endpoint_card(room, "billing")["behavior"] == "OK"

        broken = system.submit(room.urls[orders], {})["id"]
        working = system.submit(room.urls[billing], {})["id"]
        assert system.wait_until_final(working)["state"] == "succeeded"
        wait_for(lambda: system.job(broken)["attempts"][0]["status_code"] == 500)

        # Fixed again: the same job now gets through.
        assert control(room, f"endpoints/{orders}/behavior", {"behavior": "OK"}).status_code == 204
        assert system.wait_until_final(broken)["state"] == "succeeded"

        assert control(room, f"endpoints/{orders}/behavior", {"behavior": "?"}).status_code == 422
        assert control(room, "endpoints/999999/behavior", {"behavior": "OK"}).status_code == 404


def test_load_and_burst(system):
    with control_room(system) as room:
        endpoint_id = next(iter(room.urls))
        burst = control(room, "burst", {"endpoint_id": endpoint_id, "count": 20})
        assert burst.json() == {"accepted": 20}
        assert room.stats.read()["totals"]["accepted"] == 20  # the load is still paused

        assert control(room, "load", {"jobs_per_second": 10}).status_code == 204
        assert room.stats.read()["jobs_per_second"] == 10
        wait_for(lambda: len(room.load.accepted) > 20)
        assert room.stats.read()["totals"]["lost"] == 0

        assert control(room, "load", {"jobs_per_second": 11}).status_code == 422
        assert control(room, "burst", {"endpoint_id": endpoint_id, "count": 201}).status_code == 422
        assert control(room, "burst", {"endpoint_id": 999999, "count": 1}).status_code == 404


def test_reset_refuses_any_other_database(system, idle):
    room, _ = idle
    before = room.stats.read()
    assert control(room, "reset").status_code == 409
    after = room.stats.read()
    assert after["totals"] == before["totals"]
    assert after["workers"] == before["workers"]  # not even restarted


def test_reset_starts_over_while_jobs_flow(system, monkeypatch):
    monkeypatch.setattr(room_module, "DATABASE", system.db.info.dbname)
    with control_room(system, workers=2) as room:
        orders = next(iter(room.urls))
        control(room, f"endpoints/{orders}/behavior", {"behavior": "Slow"})
        control(room, "burst", {"endpoint_id": orders, "count": 20})
        control(room, "load", {"jobs_per_second": 10})
        wait_for(lambda: endpoint_card(room, "orders")["in_flight"] > 0)
        old_ids = set(room.load.accepted)

        assert control(room, "reset").status_code == 204
        after = room.stats.read()
        assert set(after["totals"].values()) == {0}
        assert after["events"] == []
        assert after["jobs_per_second"] == 0  # what this room started with
        assert [(e["in_flight"], e["behavior"]) for e in after["endpoints"]] == [(0, "OK")] * 2

        # The restarted workers deliver new jobs, and nothing old comes back.
        new_id = submit(room, {})
        assert system.wait_until_final(new_id)["state"] == "succeeded"
        assert new_id not in old_ids
        totals = room.stats.read()["totals"]
        assert (totals["accepted"], totals["delivered"], totals["lost"]) == (1, 1, 0)


def busy_worker(room):
    [n] = wait_for(lambda: [w["n"] for w in room.stats.read()["workers"] if w["jobs"]])
    return n


def test_a_frozen_worker_reports_too_late(system):
    with control_room(system, workers=2) as room:
        job_id = submit(room, {"receiver": "stall=0.8&times=1"})
        wait_for(lambda: system.received(job_id))
        n = busy_worker(room)
        assert control(room, f"workers/{n}/freeze").status_code == 204
        assert control(room, f"workers/{n}/freeze").status_code == 409  # already frozen
        card = room.stats.read()["workers"][n - 1]
        assert card["state"] == "frozen"
        assert 0 < card["wakes_in"] <= 6  # the lease plus 3 seconds
        assert [j["id"] for j in card["jobs"]] == [job_id]

        # The other worker takes over while this one is still frozen.
        wait_for(lambda: room.stats.read()["totals"]["delivered"] == 1)
        assert room.stats.read()["workers"][n - 1]["state"] == "frozen"
        before = system.job(job_id)

        rejected = lambda: [
            e for e in room.stats.read()["events"] if e["kind"] == "result_rejected"
        ]
        [event] = wait_for(rejected)
        assert event["job_id"] == job_id
        assert event["text"] == f"worker {n} reported job {job_id[:4]} too late: result rejected"
        assert room.stats.read()["workers"][n - 1]["state"] == "running"
        assert system.job(job_id) == before  # the late result changed nothing

        kinds = [e["kind"] for e in room.stats.read()["events"]]
        assert kinds == ["result_rejected", "woke_up", "recovered", "outcome_unknown", "frozen"]


def test_a_frozen_worker_can_be_killed(system):
    with control_room(system) as room:
        assert control(room, "workers/1/freeze").status_code == 204
        assert control(room, "workers/1/kill").status_code == 204
        wait_for(lambda: room.stats.read()["workers"][0]["state"] == "crashed")
        assert room.stats.read()["workers"][0]["wakes_in"] is None
        assert control(room, "workers/1/freeze").status_code == 409
        wait_for(lambda: room.stats.read()["workers"][0]["state"] == "running")


def test_job_details(system):
    with control_room(system) as room:
        job_id = submit(room, {"receiver": "status=500&times=1"})
        system.wait_until_final(job_id)
        app = create_app(room)
        job = request(app, "GET", f"/jobs/{job_id}").json()
        assert (job["endpoint"], job["on_unknown"], job["state"]) == ("orders", "retry", "succeeded")
        assert [(a["attempt"], a["worker"], a["outcome"], a["status_code"]) for a in job["attempts"]] == [
            (1, 1, "failed", 500), (2, 1, "succeeded", 200),
        ]
        assert request(app, "GET", f"/jobs/{uuid.uuid4()}").status_code == 404
