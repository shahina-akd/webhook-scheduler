"""Runs the real system for the tests: Postgres, the API, the receiver, and workers.

Tests use a separate database, so they never touch development data.
"""

import json
import os
import socket
import subprocess
import sys
import time
import uuid
from pathlib import Path

import httpx
import psycopg
import pytest
from psycopg.conninfo import make_conninfo

from scheduler import config

ROOT = Path(__file__).parent.parent
# Override this to run parts of the suite at the same time.
TEST_DB = os.environ.get("TEST_DB", "scheduler_test")


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def wait_for(check, timeout=10):
    """Call check() until it returns something truthy, and return that."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if value := check():
            return value
        time.sleep(0.02)
    raise AssertionError(f"condition not met within {timeout}s")


class System:
    def __init__(self, env, api_port, receiver_port, receiver_log):
        self.env = env
        self.api = httpx.Client(base_url=f"http://127.0.0.1:{api_port}", timeout=30)
        self.db = psycopg.connect(env["DATABASE_URL"], autocommit=True)
        self.webhook_url = f"http://127.0.0.1:{receiver_port}/webhook"
        self.receiver_log = receiver_log
        self.processes = []

    def start(self, *args):
        process = subprocess.Popen([sys.executable, "-m", *args], cwd=ROOT, env=self.env)
        self.processes.append(process)
        return process

    def start_worker(self):
        return self.start("scheduler.worker")

    def post_job(self, url, payload, on_unknown="stop", key=None):
        return self.api.post(
            "/jobs",
            json={"url": url, "payload": payload, "on_unknown": on_unknown},
            headers={"Idempotency-Key": key or str(uuid.uuid4())},
        )

    def submit(self, url, payload, on_unknown="stop"):
        response = self.post_job(url, payload, on_unknown)
        assert response.status_code == 202, response.text
        return response.json()

    def job(self, job_id):
        return self.api.get(f"/jobs/{job_id}").json()

    def wait_until_final(self, job_id):
        def final():
            job = self.job(job_id)
            return job if job["state"] in ("succeeded", "dead", "unknown") else None

        return wait_for(final)

    def count_by_state(self):
        return dict(self.db.execute("SELECT state, count(*) FROM jobs GROUP BY state"))

    def received(self, job_id=None):
        """What the receiver itself says it got, for one job or for all of them."""
        entries = [json.loads(line) for line in self.receiver_log.read_text().splitlines()]
        return [e for e in entries if job_id in (None, e["event_id"])]


def accepts_connections(port):
    with socket.socket() as s:
        return s.connect_ex(("127.0.0.1", port)) == 0


@pytest.fixture(scope="session")
def services(tmp_path_factory):
    """A fresh database, the API, and the receiver, shared by all tests."""
    with psycopg.connect(config.DATABASE_URL, autocommit=True) as conn:
        conn.execute(f"DROP DATABASE IF EXISTS {TEST_DB} WITH (FORCE)")
        conn.execute(f"CREATE DATABASE {TEST_DB}")

    env = os.environ | {
        "DATABASE_URL": make_conninfo(config.DATABASE_URL, dbname=TEST_DB),
        "REQUEST_TIMEOUT_SECONDS": "1",
        "CONNECT_TIMEOUT_SECONDS": "0.3",
        "POLL_INTERVAL_SECONDS": "0.05",
        "BACKOFF_BASE_SECONDS": "0.01",
    }
    receiver_log = tmp_path_factory.mktemp("receiver") / "receiver.log"
    receiver_log.touch()
    api_port, receiver_port = free_port(), free_port()

    subprocess.run([sys.executable, "-m", "scheduler.migrate"], cwd=ROOT, env=env, check=True)
    system = System(env, api_port, receiver_port, receiver_log)
    try:
        system.start("uvicorn", "scheduler.api:app", "--port", str(api_port), "--no-access-log")
        system.start("tools.receiver", "--port", str(receiver_port), "--log", str(receiver_log))
        wait_for(lambda: accepts_connections(api_port))
        wait_for(lambda: accepts_connections(receiver_port))
        yield system
    finally:
        system.api.close()
        system.db.close()
        stop_all(system.processes)


@pytest.fixture
def system(services):
    """The shared services with no jobs and no workers. Each test starts its own."""
    services.db.execute("TRUNCATE jobs, attempts")
    services.receiver_log.write_text("")
    shared = list(services.processes)
    yield services
    stop_all(services.processes[len(shared):])
    services.processes = shared


@pytest.fixture
def worker(system):
    return system.start_worker()


def stop_all(processes):
    for process in processes:
        process.kill()
    for process in processes:
        process.wait(timeout=10)
