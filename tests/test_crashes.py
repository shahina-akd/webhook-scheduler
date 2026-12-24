"""What happens to a job when its worker is killed or frozen during a delivery."""

import asyncio
import signal

from holding_server import holding_server

from scheduler import config, queries
from tools.harness import wait_for

# The worker that gets into trouble has a short lease, so tests need not wait long. Its
# request limit is long, so that after a freeze it still reads the receiver's answer.
VICTIM = {"LEASE_SECONDS": "1", "REQUEST_TIMEOUT_SECONDS": "30", "WORKER_SLOTS": "2"}
# The worker that takes over must not lose its own lease while the test holds a request.
RESCUER = {"LEASE_SECONDS": "60", "REQUEST_TIMEOUT_SECONDS": "30", "WORKER_SLOTS": "2"}


def outcomes(job):
    return [a["outcome"] for a in job["attempts"]]


def test_sigkill_with_retry_sends_again(system):
    with holding_server() as (url, requests):
        victim = system.start_worker(**VICTIM)
        job_id = system.submit(url, {}, "retry")["id"]
        wait_for(lambda: len(requests) == 1)
        victim.kill()

        system.start_worker(**RESCUER)
        wait_for(lambda: len(requests) == 2)
        requests[1].release.set()
        job = system.wait_until_final(job_id)

    assert job["state"] == "succeeded"
    assert outcomes(job) == ["unknown", "succeeded"]
    assert job["failure_count"] == 1  # so a job that kills workers eventually stops
    assert [(r.event_id, r.attempt) for r in requests] == [(job_id, 1), (job_id, 2)]
    assert system.in_flight(url) == 0


def test_sigkill_with_stop_becomes_unknown(system):
    with holding_server() as (url, requests):
        victim = system.start_worker(**VICTIM)
        job_id = system.submit(url, {}, "stop")["id"]
        wait_for(lambda: len(requests) == 1)
        victim.kill()

        system.start_worker(**RESCUER)
        job = system.wait_until_final(job_id)

        # Give the rescuer the chance to get it wrong: let it handle another job first.
        system.wait_until_final(system.submit(system.webhook_url, {})["id"])
        assert len(requests) == 1

    assert job["state"] == "unknown"
    assert outcomes(job) == ["unknown"]
    assert system.in_flight(url) == 0


def test_late_result_does_not_change_a_final_job(system):
    with holding_server() as (url, requests):
        victim = system.start_worker(**VICTIM)
        job_id = system.submit(url, {}, "stop")["id"]
        wait_for(lambda: len(requests) == 1)
        victim.send_signal(signal.SIGSTOP)

        system.start_worker(**RESCUER)
        before = system.wait_until_final(job_id)
        assert before["state"] == "unknown"

        # The frozen worker wakes up to a 200 and tries to record a success.
        requests[0].release.set()
        victim.send_signal(signal.SIGCONT)
        wait_for(lambda: system.job(job_id)["attempts"][0]["late_status_code"] == 200)

    after = system.job(job_id)
    after["attempts"][0]["late_status_code"] = None
    assert after == before
    assert system.in_flight(url) == 0


def test_late_result_does_not_disturb_the_new_owner(system):
    with holding_server() as (url, requests):
        victim = system.start_worker(**VICTIM)
        job_id = system.submit(url, {}, "retry")["id"]
        wait_for(lambda: len(requests) == 1)
        victim.send_signal(signal.SIGSTOP)

        system.start_worker(**RESCUER)
        wait_for(lambda: len(requests) == 2)
        before = system.job(job_id)
        assert (before["state"], before["attempt"]) == ("running", 2)

        # The old owner reports while the new owner is still sending.
        requests[0].release.set()
        victim.send_signal(signal.SIGCONT)
        wait_for(lambda: system.job(job_id)["attempts"][0]["late_status_code"] == 200)

        during = system.job(job_id)
        during["attempts"][0]["late_status_code"] = None
        assert during == before
        assert system.in_flight(url) == 1  # the new owner's delivery still counts

        requests[1].release.set()
        job = system.wait_until_final(job_id)

    assert job["state"] == "succeeded"
    assert outcomes(job) == ["unknown", "succeeded"]
    assert system.in_flight(url) == 0


def test_a_worker_frozen_inside_a_transaction_does_not_block_the_endpoint(system, monkeypatch):
    monkeypatch.setattr(config, "DATABASE_URL", system.env["DATABASE_URL"])
    monkeypatch.setattr(config, "IDLE_TRANSACTION_TIMEOUT_SECONDS", 0.5)
    job_id = system.submit(system.webhook_url, {})["id"]

    async def claim_and_freeze():
        conn = await queries.connect()
        try:
            await conn.execute("BEGIN")
            assert await queries.pick_endpoint(conn)
            # We now hold the endpoint's lock and never commit. Postgres must step in.
            system.start_worker()
            assert system.wait_until_final(job_id)["state"] == "succeeded"
        finally:
            await conn.close()

    asyncio.run(claim_and_freeze())
