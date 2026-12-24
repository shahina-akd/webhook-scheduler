import hashlib
import hmac
import json
import socket
import threading
import time
from contextlib import contextmanager
from datetime import datetime

from tools.harness import SECRET, free_port, wait_for


def test_job_is_delivered(system, worker):
    job_id = system.submit(system.webhook_url, {"order": 42})["id"]

    job = system.wait_until_final(job_id)
    assert job["state"] == "succeeded"
    assert job["finished_at"] is not None
    [attempt] = job["attempts"]
    assert attempt["outcome"] == "succeeded"
    assert attempt["status_code"] == 200
    assert attempt["error"] is None
    assert attempt["finished_at"] is not None

    # Do not take our database's word for it: check the receiver's own log.
    [entry] = system.received(job_id)
    assert json.loads(entry["body"]) == {"order": 42}


def test_receiver_can_verify_the_signature(system, worker):
    job = system.submit(system.webhook_url, {"name": "Zoë", "n": 1.50})
    system.wait_until_final(job["id"])

    # Computed the way a receiver would, from only the request and the shared secret.
    [entry] = system.received(job["id"])
    message = f"{entry['created']}.{entry['body']}".encode()
    assert entry["signature"] == hmac.new(SECRET.encode(), message, hashlib.sha256).hexdigest()
    assert datetime.fromisoformat(entry["created"]) == datetime.fromisoformat(job["created_at"])


def test_closed_port_is_retried_then_dead(system, worker):
    job_id = system.submit(f"http://127.0.0.1:{free_port()}/webhook", {})["id"]

    job = system.wait_until_final(job_id)
    assert job["state"] == "dead"
    assert len(job["attempts"]) == job["failure_count"] == job["max_failures"] == 8
    for attempt in job["attempts"]:
        assert attempt["outcome"] == "failed"
        assert attempt["status_code"] is None
        assert attempt["error"].startswith("ConnectError: ")


def test_rejection_is_dead_at_once(system, worker):
    job_id = system.submit(system.webhook_url + "/nowhere", {})["id"]

    job = system.wait_until_final(job_id)
    assert job["state"] == "dead"
    [attempt] = job["attempts"]
    assert attempt["outcome"] == "failed"
    assert attempt["status_code"] == 404
    assert attempt["error"] == "receiver returned 404"
    assert len(system.received(job_id)) == 1


def test_worker_keeps_running_after_a_failed_job(system, worker):
    bad_id = system.submit(f"http://127.0.0.1:{free_port()}/webhook", {})["id"]
    good_id = system.submit(system.webhook_url, {})["id"]

    assert system.wait_until_final(bad_id)["state"] == "dead"
    assert system.wait_until_final(good_id)["state"] == "succeeded"
    assert worker.poll() is None


@contextmanager
def trickling_server():
    """Answers with one byte every 0.1s, so no single read is ever slow."""
    stop = threading.Event()
    server = socket.create_server(("127.0.0.1", 0))

    def serve():
        conn, _ = server.accept()
        with conn:
            try:
                conn.sendall(b"HTTP/1.1 200 OK\r\nContent-Length: 1000\r\n\r\n")
                while not stop.wait(0.1):
                    conn.sendall(b"x")
            except OSError:
                pass  # the worker gave up, as it should

    threading.Thread(target=serve, daemon=True).start()
    try:
        yield f"http://127.0.0.1:{server.getsockname()[1]}/"
    finally:
        stop.set()
        server.close()


def test_time_limit_covers_the_whole_request(system, worker):
    with trickling_server() as url:
        job_id = system.submit(url, {})["id"]

        # Visible from another connection, so the claim committed before the send.
        wait_for(lambda: system.job(job_id)["state"] == "running")
        started = time.monotonic()

        job = system.wait_until_final(job_id)
        assert job["state"] == "unknown"
        assert job["attempts"][0]["error"] == "timed out after 1s"
        assert time.monotonic() - started < 3
