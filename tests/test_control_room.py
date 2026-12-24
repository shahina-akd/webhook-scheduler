"""The control room's numbers must be true, and "Lost" must be able to move."""

import asyncio
import signal
from contextlib import contextmanager

import httpx
import pytest

from tools.control_room.load import Load
from tools.control_room.server import create_app
from tools.control_room.stats import Stats
from tools.control_room.supervisor import Supervisor
from tools.harness import wait_for


@contextmanager
def control_room(system, workers=1, restart_delay=1):
    url = system.webhook_url
    names = {system.endpoint_id(url): "orders"}
    supervisor = Supervisor(system, workers, restart_delay)
    load = Load(system, [url], jobs_per_second=2)  # not started: tests submit by hand
    supervisor.start()
    try:
        yield Stats(system, supervisor, load, names, lease_seconds=3)
    finally:
        supervisor.stop()


def submit(stats, payload, on_unknown="retry"):
    job = stats.system.submit(stats.system.webhook_url, payload, on_unknown)
    stats.load.accepted.append(job["id"])
    return job["id"]


@pytest.fixture
def idle(system):
    """A control room where three jobs were delivered and one was rejected."""
    with control_room(system) as stats:
        job_ids = [submit(stats, {}) for _ in range(3)]
        submit(stats, {"receiver": "status=400"})
        wait_for(lambda: stats.read()["totals"]["waiting"] == 0)
        yield stats, job_ids


def test_totals_match_the_database_when_idle(system, idle):
    stats, _ = idle
    assert system.count_by_state() == {"succeeded": 3, "dead": 1}
    assert stats.read()["totals"] == {
        "accepted": 4, "delivered": 3, "waiting": 0, "needs_review": 0, "dead": 1,
        "lost": 0, "duplicates": 0,
    }


def test_a_deleted_job_counts_as_lost(system, idle):
    stats, job_ids = idle
    system.db.execute("DELETE FROM attempts WHERE job_id = %s", [job_ids[0]])
    system.db.execute("DELETE FROM jobs WHERE id = %s", [job_ids[0]])
    assert stats.read()["totals"]["lost"] == 1


def test_a_success_the_receiver_never_saw_counts_as_lost(system, idle):
    stats, job_ids = idle
    lines = system.receiver_log.read_text().splitlines(keepends=True)
    system.receiver_log.write_text("".join(line for line in lines if job_ids[0] not in line))
    assert stats.read()["totals"]["lost"] == 1


def test_a_killed_worker_shows_as_crashed_then_its_job_recovers(system):
    with control_room(system) as stats:
        # Longer than the kill takes, but only for the first attempt.
        job_id = submit(stats, {"receiver": "stall=0.8&times=1"})
        wait_for(lambda: system.received(job_id))
        stats.supervisor.workers[0].process.kill()

        [worker] = wait_for(
            lambda: [w for w in stats.read()["workers"] if w["state"] == "crashed"]
        )
        assert 0 < worker["restarts_in"] <= 1
        assert [(j["id"], j["from_previous_process"]) for j in worker["jobs"]] == [(job_id, False)]

        [worker] = wait_for(
            lambda: [w for w in stats.read()["workers"] if w["state"] == "running"]
        )
        # The lease lasts 3 seconds, so the old process's job is still waiting for it.
        assert [(j["id"], j["from_previous_process"]) for j in worker["jobs"]] == [(job_id, True)]

        wait_for(lambda: stats.read()["totals"]["delivered"] == 1)
        after = stats.read()

    kinds = [e["kind"] for e in after["events"]]
    assert kinds == ["recovered", "outcome_unknown", "restarted", "crashed"]
    assert after["events"][1]["text"].endswith("outcome unknown (policy: retry)")
    assert after["totals"]["lost"] == 0
    assert after["totals"]["duplicates"] == 1  # it arrived both times


def test_pausing_and_resuming_an_endpoint_are_events(system):
    with control_room(system) as stats:
        for health in ("paused", "testing", "healthy"):
            system.db.execute("UPDATE endpoints SET health = %s", [health])
            events = stats.read()["events"]
    assert [e["kind"] for e in events] == ["resumed", "paused"]


def request(app, method, path, **headers):
    async def send():
        transport = httpx.ASGITransport(app)
        async with httpx.AsyncClient(transport=transport, base_url="http://127.0.0.1") as client:
            return await client.request(method, path, headers=headers)

    return asyncio.run(send())


def test_the_page_and_its_files_are_served():
    app = create_app(stats=None, supervisor=None)
    page = request(app, "GET", "/")
    assert page.headers["content-type"].startswith("text/html")
    for name in ("app.js", "style.css"):
        assert name in page.text
        assert request(app, "GET", f"/{name}").status_code == 200


CONTROL = {"X-Control-Room": "1"}


def test_killing_a_worker_through_the_api_recovers_its_job(system):
    with control_room(system, workers=2) as stats:
        app = create_app(stats, stats.supervisor)
        read = lambda: request(app, "GET", "/stats").json()
        job_id = submit(stats, {"receiver": "stall=0.8&times=1"})
        wait_for(lambda: system.received(job_id))
        [n] = [w["n"] for w in read()["workers"] if w["jobs"]]
        victim = stats.supervisor.workers[n - 1].process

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
    with control_room(system) as stats:
        app = create_app(stats, stats.supervisor)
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
        assert stats.supervisor.workers[0].process.poll() is None

        assert request(app, "POST", "/control/workers/2/kill", **CONTROL).status_code == 404
