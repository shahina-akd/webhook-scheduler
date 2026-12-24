import socket
from datetime import datetime

import httpx
import pytest

from scheduler import config
from scheduler.delivery import Result, parse_retry_after
from scheduler.worker import decide
from tools.harness import wait_for


def outcomes(job):
    return [a["outcome"] for a in job["attempts"]]


# --- The classification table in DESIGN.md section 6, end to end ---


@pytest.mark.parametrize("status", [200, 204])
def test_2xx_succeeds(system, worker, status):
    job_id = system.submit(f"{system.webhook_url}?status={status}", {})["id"]
    job = system.wait_until_final(job_id)
    assert job["state"] == "succeeded"
    assert job["attempts"][0]["status_code"] == status


@pytest.mark.parametrize("status", [301, 400, 410])
def test_other_3xx_and_4xx_are_dead_without_a_retry(system, worker, status):
    job_id = system.submit(f"{system.webhook_url}?status={status}&times=1", {}, "retry")["id"]
    job = system.wait_until_final(job_id)
    assert job["state"] == "dead"
    assert outcomes(job) == ["failed"]


@pytest.mark.parametrize("status", [408, 429, 500, 503])
def test_known_failures_are_retried_even_with_stop(system, worker, status):
    # We know these failed, so a retry cannot cause a duplicate.
    job_id = system.submit(f"{system.webhook_url}?status={status}&times=1", {}, "stop")["id"]
    job = system.wait_until_final(job_id)
    assert job["state"] == "succeeded"
    assert outcomes(job) == ["failed", "succeeded"]


def test_connect_timeout_is_a_known_failure(system, worker):
    # This accepts the TCP connection but never answers the TLS handshake, so the
    # webhook itself cannot have been sent.
    with socket.create_server(("127.0.0.1", 0)) as server:
        url = f"https://127.0.0.1:{server.getsockname()[1]}/"
        job_id = system.submit(url, {}, "stop")["id"]
        wait_for(lambda: len(system.job(job_id)["attempts"]) >= 2)

    first = system.job(job_id)["attempts"][0]
    assert first["outcome"] == "failed"
    assert first["error"].startswith("ConnectTimeout")


@pytest.mark.parametrize("trouble", ["stall=1.5", "close=1"])
def test_unknown_with_stop_is_not_sent_again(system, worker, trouble):
    job_id = system.submit(f"{system.webhook_url}?{trouble}&times=1", {}, "stop")["id"]
    job = system.wait_until_final(job_id)
    assert job["state"] == "unknown"
    assert job["finished_at"] is not None
    assert outcomes(job) == ["unknown"]

    # Give the worker the chance to get it wrong: let it handle another job first.
    system.wait_until_final(system.submit(system.webhook_url, {})["id"])
    assert len(system.received(job_id)) == 1


@pytest.mark.parametrize("trouble", ["stall=1.5", "close=1"])
def test_unknown_with_retry_is_sent_again(system, worker, trouble):
    job_id = system.submit(f"{system.webhook_url}?{trouble}&times=1", {}, "retry")["id"]
    job = system.wait_until_final(job_id)
    assert job["state"] == "succeeded"
    assert outcomes(job) == ["unknown", "succeeded"]
    # received() filters by event ID, so both requests carried the same one.
    assert [e["attempt"] for e in system.received(job_id)] == [1, 2]


# --- Retrying ---


def test_500_twice_then_success(system, worker):
    job_id = system.submit(f"{system.webhook_url}?status=500&times=2", {})["id"]
    job = system.wait_until_final(job_id)
    assert job["state"] == "succeeded"
    assert outcomes(job) == ["failed", "failed", "succeeded"]
    assert job["failure_count"] == 2
    received = [(e["attempt"], e["status"]) for e in system.received(job_id)]
    assert received == [(1, 500), (2, 500), (3, 200)]


def test_always_failing_job_is_dead_after_max_failures(system, worker):
    job_id = system.submit(f"{system.webhook_url}?status=500", {})["id"]
    job = system.wait_until_final(job_id)
    assert job["state"] == "dead"
    assert job["failure_count"] == job["max_failures"] == 8
    assert len(system.received(job_id)) == 8


def test_retry_after_delays_the_next_attempt(system, worker):
    url = f"{system.webhook_url}?status=429&retry_after=1&times=1"
    job_id = system.submit(url, {})["id"]
    assert system.wait_until_final(job_id)["state"] == "succeeded"

    first, second = [datetime.fromisoformat(e["time"]) for e in system.received(job_id)]
    # Without the header, the test settings would retry within about 0.1s.
    assert (second - first).total_seconds() >= 1


# --- Delays, checked without waiting for them ---


def job_with(failure_count, on_unknown="retry"):
    return {
        "failure_count": failure_count,
        "max_failures": 20,
        "on_unknown": on_unknown,
        "is_test": False,
    }


@pytest.mark.parametrize(
    "earlier_failures, longest", [(0, 5), (1, 10), (2, 20), (9, 2560), (10, 3600), (18, 3600)]
)
def test_backoff_doubles_up_to_an_hour(earlier_failures, longest):
    delays = [decide(job_with(earlier_failures), Result("failed"))[2] for _ in range(200)]
    assert all(longest / 2 <= delay <= longest for delay in delays)
    assert len(set(delays)) > 1  # jitter


def test_the_longer_of_backoff_and_retry_after_wins():
    assert decide(job_with(0), Result("failed", retry_after=60))[2] == 60
    assert decide(job_with(9), Result("failed", retry_after=60))[2] >= 1280


@pytest.mark.parametrize(
    "headers, expected",
    [
        ({"Retry-After": "120"}, 120),
        (
            {
                "Retry-After": "Wed, 21 Oct 2026 07:28:30 GMT",
                "Date": "Wed, 21 Oct 2026 07:28:00 GMT",
            },
            30,
        ),
        ({"Retry-After": "Wed, 21 Oct 2026 07:28:30 GMT"}, 0),  # nothing to compare with
        ({"Retry-After": "-5"}, 0),
        ({"Retry-After": "soon"}, 0),
        ({"Retry-After": "9" * 30}, config.JOB_EXPIRY_SECONDS),
        ({}, 0),
    ],
)
def test_parse_retry_after(headers, expected):
    assert parse_retry_after(httpx.Headers(headers)) == expected
