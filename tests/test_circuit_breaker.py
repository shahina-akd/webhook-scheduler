import threading
from contextlib import contextmanager
from datetime import datetime, timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import httpx
import pytest
from holding_server import holding_server
from test_crashes import RESCUER, VICTIM

from scheduler.delivery import Result, classify_response
from scheduler.worker import decide
from tools.harness import wait_for

BREAKER = {"PAUSE_AFTER_FAILURES": "5", "TEST_INTERVAL_SECONDS": "0.5"}


class StatusServer(ThreadingHTTPServer):
    """Answers every request with `status`, which the test can change at any time."""

    def __init__(self):
        super().__init__(("127.0.0.1", 0), StatusHandler)
        self.url = f"http://127.0.0.1:{self.server_port}/"
        self.status = 500
        self.lock = threading.Lock()
        self.active = self.most_active = 0


class StatusHandler(BaseHTTPRequestHandler):
    def do_POST(self):
        server = self.server
        self.rfile.read(int(self.headers["Content-Length"]))
        with server.lock:
            server.active += 1
            server.most_active = max(server.most_active, server.active)
        threading.Event().wait(0.02)  # long enough for requests to overlap
        with server.lock:
            server.active -= 1
        self.send_response(server.status)
        self.end_headers()

    def log_message(self, *args):
        pass


@contextmanager
def status_server():
    with StatusServer() as server:
        threading.Thread(target=server.serve_forever, daemon=True).start()
        yield server
        server.shutdown()


def health(system, url):
    [value] = system.db.execute(
        "SELECT health FROM endpoints WHERE id = %s", [system.endpoint_id(url)]
    ).fetchone()
    return value


def pause(system, url, next_test="now()"):
    system.db.execute(
        f"""
        UPDATE endpoints
        SET health = 'paused', failure_streak = 5, next_test_at = {next_test}
        WHERE id = %s
        """,
        [system.endpoint_id(url)],
    )


def test_dead_endpoint_is_paused_then_recovers_with_its_jobs(system):
    with status_server() as server:
        jobs = [system.submit(server.url, n, "retry")["id"] for n in range(30)]
        system.start_worker(**BREAKER)

        def attempts(is_test):
            return system.db.execute(
                "SELECT started_at, finished_at FROM attempts WHERE is_test = %s ORDER BY 1",
                [is_test],
            ).fetchall()

        wait_for(lambda: len(attempts(is_test=True)) >= 4)
        # 5 results to pause it, plus at most 4 requests that were already running.
        assert 5 <= len(attempts(is_test=False)) <= 9
        tests = attempts(is_test=True)
        for (_, finished), (started, _) in zip(tests, tests[1:]):
            assert started - finished >= timedelta(seconds=0.5)
        # Every job is still there, whether waiting or being used as the test.
        assert set(system.count_by_state()) <= {"queued", "running"}

        server.status = 200
        server.most_active = 0
        wait_for(lambda: system.count_by_state() == {"succeeded": 30})
        assert health(system, server.url) == "healthy"
        assert system.in_flight(server.url) == 0
        assert 1 < server.most_active <= 5

    # Failures during tests did not count toward any job's limit.
    for job in map(system.job, jobs):
        failures = [a for a in job["attempts"] if a["outcome"] == "failed" and not a["is_test"]]
        assert job["failure_count"] == len(failures)


def test_crash_during_a_test_send_does_not_leave_the_endpoint_stuck(system):
    with holding_server() as (url, requests):
        pause(system, url)
        job_id = system.submit(url, {}, "retry")["id"]
        victim = system.start_worker(**VICTIM)
        wait_for(lambda: len(requests) == 1)
        assert health(system, url) == "testing"
        victim.kill()

        system.start_worker(**RESCUER)
        wait_for(lambda: len(requests) == 2)
        requests[1].release.set()
        job = system.wait_until_final(job_id)

    assert job["state"] == "succeeded"
    assert [a["is_test"] for a in job["attempts"]] == [True, True]
    assert job["failure_count"] == 0
    assert health(system, url) == "healthy"


def test_only_one_test_runs_at_a_time(system):
    with holding_server() as (url, requests):
        pause(system, url)
        for n in range(5):
            system.submit(url, n)
        system.start_worker(REQUEST_TIMEOUT_SECONDS="30", LEASE_SECONDS="60")
        wait_for(lambda: len(requests) == 1)

        # Give the other slots the chance to get it wrong: let them handle another job.
        system.wait_until_final(system.submit(system.webhook_url, {})["id"])
        assert len(requests) == 1

        # The answer proves that the endpoint is back, so the rest follow at once.
        requests[0].release.set()
        wait_for(lambda: len(requests) == 5)


def test_a_test_send_prefers_a_retry_job(system):
    with holding_server() as (url, requests):
        pause(system, url)
        system.submit(url, {}, "stop")
        retry_id = system.submit(url, {}, "retry")["id"]
        system.start_worker(REQUEST_TIMEOUT_SECONDS="30", LEASE_SECONDS="60")
        wait_for(lambda: requests)
        assert requests[0].event_id == retry_id


def test_jobs_expire_after_three_days(system):
    # Paused, so that nothing is sent.
    pause(system, system.webhook_url, next_test="now() + interval '1 day'")
    old_id = system.submit(system.webhook_url, "old")["id"]
    recent_id = system.submit(system.webhook_url, "recent")["id"]
    for job_id, age in [(old_id, "73 hours"), (recent_id, "71 hours")]:
        system.db.execute(
            "UPDATE jobs SET created_at = now() - %s::interval WHERE id = %s", [age, job_id]
        )

    system.start_worker()
    job = system.wait_until_final(old_id)
    assert job["state"] == "dead"
    assert datetime.fromisoformat(job["finished_at"])
    assert job["attempts"] == []
    assert system.job(recent_id)["state"] == "queued"


@pytest.mark.parametrize(
    "status, looks",
    [(200, "up"), (301, "up"), (404, "up"), (408, "up"), (429, "up"), (500, "down"), (503, "down")],
)
def test_what_a_response_says_about_the_endpoint(status, looks):
    assert classify_response(httpx.Response(status)).endpoint_looks == looks


def test_a_failed_test_send_waits_one_interval_and_does_not_count():
    job = {"failure_count": 7, "max_failures": 8, "on_unknown": "retry", "is_test": True}
    assert decide(job, Result("failed", endpoint_looks="down")) == ("queued", 0, 120)
    assert decide(job | {"on_unknown": "stop"}, Result("unknown"))[0] == "unknown"
