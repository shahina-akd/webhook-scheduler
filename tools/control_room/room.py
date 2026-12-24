"""Holds the parts of the control room together, and does what involves several of them."""

import httpx
import psycopg

from tools.control_room.events import Events
from tools.control_room.load import Load
from tools.control_room.stats import Stats
from tools.control_room.supervisor import Supervisor, parse_worker_id

DATABASE = "scheduler_demo"

# What the receiver is told, in the format described at the top of tools/receiver.py.
BEHAVIORS = {
    "OK": "",  # the delay in each job's payload, then 200
    "500s": "status=500",
    "Stalls": "stall=10",  # longer than the request limit
    "Slow": "stall=3.5",  # just within it
}


class WrongDatabase(Exception):
    pass


class Room:
    def __init__(self, system, names, workers, restart_delay, jobs_per_second, lease_seconds):
        self.system = system
        self.names = names  # {url: name}
        self.urls = {system.endpoint_id(url): url for url in names}
        self.behavior = {endpoint_id: "OK" for endpoint_id in self.urls}
        self.normal_load = jobs_per_second

        self.events = Events(system.env["DATABASE_URL"])
        self.supervisor = Supervisor(
            system, self.events, workers, restart_delay,
            # Long enough for another worker to take over the frozen worker's jobs.
            freeze_seconds=lease_seconds + 3,
        )
        self.load = Load(system, list(names), jobs_per_second)
        self.stats = Stats(self, lease_seconds)

    def name(self, endpoint_id):
        return self.names[self.urls[endpoint_id]]

    def start(self):
        self.supervisor.start()
        self.load.start()

    def stop(self):
        self.supervisor.stop()
        self.load.stop()

    def job(self, job_id):
        """One job with its attempts, from the scheduler's own API. None if it is gone."""
        response = self.system.api.get(f"/jobs/{job_id}")
        if response.status_code == 404:
            return None
        response.raise_for_status()
        job = response.json()
        for attempt in job["attempts"]:
            attempt["worker"], _ = parse_worker_id(attempt["worker_id"])
        return job | {"endpoint": self.name(job["endpoint_id"])}

    def set_behavior(self, endpoint_id, behavior):
        self.tell_receiver(endpoint_id, behavior)
        self.events.add("behavior", f"you set {self.name(endpoint_id)} to {behavior}")

    def tell_receiver(self, endpoint_id, behavior):
        response = httpx.put(self.urls[endpoint_id], content=BEHAVIORS[behavior], timeout=3)
        response.raise_for_status()
        # Only now, so the page never shows a behavior the receiver did not accept.
        self.behavior[endpoint_id] = behavior

    def burst(self, endpoint_id, count):
        accepted = self.load.burst(self.urls[endpoint_id], count)
        self.events.add("burst", f"you sent {accepted} jobs to {self.name(endpoint_id)}")
        return accepted

    def reset(self):
        """Back to an empty system with normal behavior and load."""
        with psycopg.connect(self.system.env["DATABASE_URL"]) as conn:
            [database] = conn.execute("SELECT current_database()").fetchone()
        if database != DATABASE:
            raise WrongDatabase(f"refusing to empty {database}, which is not {DATABASE}")

        for endpoint_id in self.urls:
            self.tell_receiver(endpoint_id, "OK")
        # Nobody may read, submit, or deliver while the records are being cleared.
        # Otherwise jobs would look lost, because only some of the records are gone.
        with self.stats.lock, self.load.lock, self.supervisor.all_stopped():
            with psycopg.connect(self.system.env["DATABASE_URL"]) as conn:
                conn.execute("TRUNCATE jobs, attempts")
                conn.execute(
                    """
                    UPDATE endpoints
                    SET in_flight = 0, last_claimed_at = NULL,
                        health = 'healthy', failure_streak = 0, next_test_at = NULL
                    """
                )
            self.system.receiver_log.write_text("")
            self.load.accepted.clear()
            self.load.jobs_per_second = self.normal_load
            self.stats.paused.clear()
            self.events.clear()
