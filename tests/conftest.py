"""Runs the real system for the tests: Postgres, the API, one worker, and the receiver.

Tests use a separate database, so they never touch development data.
"""

import json
import os
import socket
import subprocess
import sys
import time
from pathlib import Path

import httpx
import psycopg
import pytest
from psycopg.conninfo import make_conninfo

from scheduler import config

ROOT = Path(__file__).parent.parent
TEST_DB = "scheduler_test"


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
    def __init__(self, api_port, receiver_port, receiver_log):
        self.api = httpx.Client(base_url=f"http://127.0.0.1:{api_port}")
        self.webhook_url = f"http://127.0.0.1:{receiver_port}/webhook"
        self.receiver_log = receiver_log
        self.worker = None

    def submit(self, url, payload):
        response = self.api.post("/jobs", json={"url": url, "payload": payload})
        assert response.status_code == 202, response.text
        return response.json()

    def job(self, job_id):
        return self.api.get(f"/jobs/{job_id}").json()

    def wait_until_final(self, job_id):
        def final():
            job = self.job(job_id)
            return job if job["state"] in ("succeeded", "dead") else None

        return wait_for(final)

    def received(self, job_id):
        """What the receiver itself says it got for this job."""
        entries = [json.loads(line) for line in self.receiver_log.read_text().splitlines()]
        return [e for e in entries if e["event_id"] == job_id]


@pytest.fixture(scope="session")
def system(tmp_path_factory):
    with psycopg.connect(config.DATABASE_URL, autocommit=True) as conn:
        conn.execute(f"DROP DATABASE IF EXISTS {TEST_DB} WITH (FORCE)")
        conn.execute(f"CREATE DATABASE {TEST_DB}")

    env = os.environ | {
        "DATABASE_URL": make_conninfo(config.DATABASE_URL, dbname=TEST_DB),
        "REQUEST_TIMEOUT_SECONDS": "1",
        "POLL_INTERVAL_SECONDS": "0.05",
    }
    receiver_log = tmp_path_factory.mktemp("receiver") / "receiver.log"
    receiver_log.touch()
    api_port, receiver_port = free_port(), free_port()

    processes = []

    def start(*args):
        process = subprocess.Popen([sys.executable, "-m", *args], cwd=ROOT, env=env)
        processes.append(process)
        return process

    def accepts_connections(port):
        with socket.socket() as s:
            return s.connect_ex(("127.0.0.1", port)) == 0

    subprocess.run([sys.executable, "-m", "scheduler.migrate"], cwd=ROOT, env=env, check=True)
    system = System(api_port, receiver_port, receiver_log)
    try:
        start("uvicorn", "scheduler.api:app", "--port", str(api_port))
        start("tools.receiver", "--port", str(receiver_port), "--log", str(receiver_log))
        system.worker = start("scheduler.worker")
        wait_for(lambda: accepts_connections(api_port))
        wait_for(lambda: accepts_connections(receiver_port))
        yield system
    finally:
        system.api.close()
        for process in processes:
            process.terminate()
        for process in processes:
            process.wait(timeout=10)
