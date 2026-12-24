"""Starts the real system as separate processes, for the tests and the chaos run."""

import json
import os
import socket
import subprocess
import sys
import time
import uuid
from contextlib import contextmanager
from pathlib import Path

import httpx
import psycopg
from psycopg.conninfo import make_conninfo

from scheduler import config

ROOT = Path(__file__).parent.parent
SECRET = "test secret"  # shared by every endpoint the harness registers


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
    def __init__(self, env, api_port, receiver_port, receiver_log, output):
        self.env = env
        self.api = httpx.Client(base_url=f"http://127.0.0.1:{api_port}", timeout=30)
        self.db = psycopg.connect(env["DATABASE_URL"], autocommit=True)
        self.webhook_url = f"http://127.0.0.1:{receiver_port}/webhook"
        self.receiver_log = receiver_log
        self.output = output
        self.processes = []
        self.endpoint_ids = {}  # by URL

    def start(self, *args, **settings):
        process = subprocess.Popen(
            [sys.executable, "-m", *args],
            cwd=ROOT,
            env=self.env | settings,
            stdout=self.output,
            stderr=self.output,
        )
        self.processes.append(process)
        return process

    def start_worker(self, **settings):
        """Settings override config.py for this worker only."""
        return self.start("scheduler.worker", **settings)

    def endpoint_id(self, url):
        """The endpoint for this URL, registered the first time it is needed."""
        if url not in self.endpoint_ids:
            response = self.api.post("/endpoints", json={"url": url, "secret": SECRET})
            assert response.status_code == 201, response.text
            self.endpoint_ids[url] = response.json()["id"]
        return self.endpoint_ids[url]

    def in_flight(self, url):
        [count] = self.db.execute(
            "SELECT in_flight FROM endpoints WHERE id = %s", [self.endpoint_id(url)]
        ).fetchone()
        return count

    def post_job(self, url, payload, on_unknown="stop", key=None):
        return self.api.post(
            "/jobs",
            json={
                "endpoint_id": self.endpoint_id(url),
                "payload": payload,
                "on_unknown": on_unknown,
            },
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


@contextmanager
def running_system(database, receiver_log, settings, output=None):
    """A fresh database, the API, and the receiver. The caller starts the workers.

    The database is dropped and created again, so never pass one you want to keep.
    `output` is a file for what the processes print. By default they share ours.
    """
    with psycopg.connect(config.DATABASE_URL, autocommit=True) as conn:
        assert database != conn.info.dbname, "refusing to drop the main database"
        conn.execute(f"DROP DATABASE IF EXISTS {database} WITH (FORCE)")
        conn.execute(f"CREATE DATABASE {database}")

    env = os.environ | settings
    env["DATABASE_URL"] = make_conninfo(config.DATABASE_URL, dbname=database)
    receiver_log.touch()
    api_port, receiver_port = free_port(), free_port()

    subprocess.run(
        [sys.executable, "-m", "scheduler.migrate"], cwd=ROOT, env=env, check=True, stdout=output
    )
    system = System(env, api_port, receiver_port, receiver_log, output)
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


def stop_all(processes):
    for process in processes:
        process.kill()
    for process in processes:
        process.wait(timeout=10)
