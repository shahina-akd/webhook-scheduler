import signal
import threading
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest
from conftest import wait_for


def test_many_workers_deliver_each_job_once(system):
    with ThreadPoolExecutor(20) as pool:
        jobs = list(pool.map(lambda n: system.submit(system.webhook_url, n), range(1000)))

    # Start with the whole backlog waiting, so all 40 slots compete for the same rows.
    workers = [system.start_worker() for _ in range(4)]
    wait_for(lambda: system.count_by_state() == {"succeeded": 1000}, timeout=60)

    times_received = Counter(entry["event_id"] for entry in system.received())
    assert times_received == {job["id"]: 1 for job in jobs}
    assert all(worker.poll() is None for worker in workers)


@contextmanager
def holding_server():
    """Holds every request open until `release` is set, then answers 200."""
    release = threading.Event()
    arrived = []

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            self.rfile.read(int(self.headers["Content-Length"]))
            arrived.append(self.headers["X-Event-Id"])
            release.wait(10)
            self.send_response(200)
            self.end_headers()

        def log_message(self, *args):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    try:
        yield f"http://127.0.0.1:{server.server_port}/", arrived, release
    finally:
        release.set()
        server.shutdown()
        server.server_close()


@pytest.mark.parametrize("sig", [signal.SIGTERM, signal.SIGINT])
def test_graceful_shutdown_loses_nothing(system, monkeypatch, sig):
    # The normal test limit of 1s could end the delivery before we release it.
    monkeypatch.setitem(system.env, "REQUEST_TIMEOUT_SECONDS", "10")

    with holding_server() as (url, arrived, release):
        worker = system.start_worker()
        held_id = system.submit(url, {})["id"]
        wait_for(lambda: arrived == [held_id])

        worker.send_signal(sig)
        # Let the idle slots finish leaving: only the busy slot's connection remains.
        wait_for(lambda: open_worker_connections(system) == 1)
        waiting_id = system.submit(system.webhook_url, {})["id"]
        assert worker.poll() is None  # still finishing its job

        release.set()
        assert worker.wait(timeout=10) == 0

    held = system.job(held_id)
    assert held["state"] == "succeeded", held["attempts"]
    assert arrived == [held_id]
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
