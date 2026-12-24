"""Things that happened in the control room itself, stamped with Postgres time."""

import threading
from collections import deque

import psycopg


class Events:
    def __init__(self, database_url):
        self.database_url = database_url
        self.events = deque(maxlen=30)
        self.lock = threading.Lock()

    def add(self, kind, text, job_id=None):
        try:
            with psycopg.connect(self.database_url) as conn:
                [at] = conn.execute("SELECT now()").fetchone()
        except psycopg.OperationalError:
            return  # no Postgres, no time to show. What we were doing matters more.
        with self.lock:
            self.events.append({"at": at, "kind": kind, "text": text, "job_id": job_id})

    def list(self):
        with self.lock:
            return list(self.events)

    def clear(self):
        with self.lock:
            self.events.clear()
