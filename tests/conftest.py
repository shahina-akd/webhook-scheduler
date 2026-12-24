"""Fixtures that run the real system: Postgres, the API, the receiver, and workers.

Tests use a separate database, so they never touch development data.
"""

import os

import pytest

from tools.harness import running_system, stop_all

# Override this to run parts of the suite at the same time.
TEST_DB = os.environ.get("TEST_DB", "scheduler_test")

SETTINGS = {
    "REQUEST_TIMEOUT_SECONDS": "1",
    "CONNECT_TIMEOUT_SECONDS": "0.3",
    "LEASE_SECONDS": "3",
    "REAPER_INTERVAL_SECONDS": "0.2",
    "POLL_INTERVAL_SECONDS": "0.05",
    "BACKOFF_BASE_SECONDS": "0.01",
    # Off, except in the circuit breaker tests. Otherwise a test about retries would have
    # its endpoint paused halfway.
    "PAUSE_AFTER_FAILURES": "1000000",
}


@pytest.fixture(scope="session")
def services(tmp_path_factory):
    """The API and the receiver, shared by all tests."""
    receiver_log = tmp_path_factory.mktemp("receiver") / "receiver.log"
    with running_system(TEST_DB, receiver_log, SETTINGS) as system:
        yield system


@pytest.fixture
def system(services):
    """The shared services with no jobs and no workers. Each test starts its own."""
    services.db.execute("TRUNCATE jobs, attempts, endpoints")
    services.endpoint_ids.clear()
    services.receiver_log.write_text("")
    shared = list(services.processes)
    yield services
    stop_all(services.processes[len(shared):])
    services.processes = shared


@pytest.fixture
def worker(system):
    return system.start_worker()
