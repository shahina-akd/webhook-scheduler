import signal
from collections import Counter
from concurrent.futures import ThreadPoolExecutor

import pytest
from holding_server import holding_server

from tools.harness import wait_for


def test_many_workers_deliver_each_job_once(system):
    # 20 endpoints, so the cap of 5 each leaves room for all 40 slots to work.
    urls = [f"{system.webhook_url}?customer={n}" for n in range(20)]
    for url in urls:
        system.endpoint_id(url)
    with ThreadPoolExecutor(20) as pool:
        jobs = list(pool.map(lambda n: system.submit(urls[n % 20], n), range(1000)))

    # Start with the whole backlog waiting, so all 40 slots compete for the same rows.
    workers = [system.start_worker() for _ in range(4)]
    wait_for(lambda: system.count_by_state() == {"succeeded": 1000}, timeout=60)

    times_received = Counter(entry["event_id"] for entry in system.received())
    assert times_received == {job["id"]: 1 for job in jobs}
    assert all(worker.poll() is None for worker in workers)


@pytest.mark.parametrize("sig", [signal.SIGTERM, signal.SIGINT])
def test_graceful_shutdown_loses_nothing(system, sig):
    with holding_server() as (url, requests):
        # The usual test limits could end the delivery before we release it.
        worker = system.start_worker(REQUEST_TIMEOUT_SECONDS="30", LEASE_SECONDS="60")
        held_id = system.submit(url, {})["id"]
        wait_for(lambda: requests)

        worker.send_signal(sig)
        # Let the idle slots finish leaving: only the busy slot's connection remains.
        wait_for(lambda: open_worker_connections(system) == 1)
        waiting_id = system.submit(system.webhook_url, {})["id"]
        assert worker.poll() is None  # still finishing its job

        requests[0].release.set()
        assert worker.wait(timeout=10) == 0

    held = system.job(held_id)
    assert held["state"] == "succeeded", held["attempts"]
    assert [r.event_id for r in requests] == [held_id]
    # The stopping worker did not claim new work. The next worker picks it up.
    assert system.job(waiting_id)["state"] == "queued"
    system.start_worker()
    assert system.wait_until_final(waiting_id)["state"] == "succeeded"
    assert len(system.received(waiting_id)) == 1


def open_worker_connections(system):
    """Connections to the test database, other than this test's own."""
    [count] = system.db.execute(
        """
        SELECT count(*) FROM pg_stat_activity
        WHERE datname = current_database() AND pid <> pg_backend_pid()
        """
    ).fetchone()
    return count
