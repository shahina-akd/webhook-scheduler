"""Builds the /stats response from Postgres, the receiver's log, and the supervisor."""

import threading
from collections import Counter, deque

import psycopg
from psycopg.rows import dict_row

RUNNING_JOBS = """
    SELECT j.id::text, j.worker_id, j.endpoint_id, j.attempt, j.lease_expires_at, a.started_at
    FROM jobs j
    JOIN attempts a ON a.job_id = j.id AND a.attempt = j.attempt
    WHERE j.state = 'running'
    ORDER BY a.started_at
"""

ENDPOINTS = """
    SELECT e.id, e.health, e.in_flight, e.max_in_flight AS cap, e.next_test_at,
           (SELECT count(*) FROM jobs j
            WHERE j.endpoint_id = e.id AND j.state = 'queued') AS waiting
    FROM endpoints e
    ORDER BY e.id
"""

# Ordinary successes are left out, or they would drown out everything else.
ATTEMPT_EVENTS = """
    SELECT a.job_id::text, a.attempt, a.worker_id, a.finished_at AS at, a.outcome, a.error,
           j.on_unknown
    FROM attempts a
    JOIN jobs j ON j.id = a.job_id
    LEFT JOIN attempts prev ON prev.job_id = a.job_id AND prev.attempt = a.attempt - 1
    WHERE a.finished_at IS NOT NULL
      AND (a.outcome <> 'succeeded' OR prev.outcome = 'unknown')
    ORDER BY a.finished_at DESC
    LIMIT 30
"""


class Stats:
    def __init__(self, system, supervisor, load, endpoint_names, lease_seconds):
        self.system = system
        self.supervisor = supervisor
        self.load = load
        self.endpoint_names = endpoint_names  # by ID, because the table has no names
        self.lease_seconds = lease_seconds
        self.paused = set()  # endpoints that were paused the last time we looked
        self.health_events = deque(maxlen=30)
        self.lock = threading.Lock()  # one reader at a time, because of the two above

    def read(self):
        with self.lock:
            return self.build()

    def build(self):
        # The order matters. A job is accepted after it is stored, and succeeds after the
        # receiver logged it. Reading in any other order could show a loss that is not real.
        accepted = list(self.load.accepted)
        workers, events = self.supervisor.snapshot()
        with psycopg.connect(self.system.env["DATABASE_URL"], row_factory=dict_row) as conn:
            # One snapshot for every query, so the numbers agree with each other.
            conn.isolation_level = psycopg.IsolationLevel.REPEATABLE_READ
            conn.read_only = True
            now = conn.execute("SELECT now()").fetchone()["now"]
            states = {j["id"]: j["state"] for j in conn.execute("SELECT id::text, state FROM jobs")}
            running = conn.execute(RUNNING_JOBS).fetchall()
            endpoints = conn.execute(ENDPOINTS).fetchall()
            attempts = conn.execute(ATTEMPT_EVENTS).fetchall()
        received = self.system.received()

        self.note_health_changes(endpoints, now)
        events += self.health_events
        events += [describe_attempt(a) for a in attempts]
        return {
            "now": now,
            "lease_seconds": self.lease_seconds,
            "totals": count_totals(accepted, states, received),
            "workers": [self.worker_card(w, running) for w in workers],
            "endpoints": [
                # The receiver cannot change its behavior yet, so it is always OK (step 4).
                e | {"name": self.endpoint_names[e["id"]], "behavior": "OK"}
                for e in endpoints
            ],
            "events": sorted(events, key=lambda e: e["at"], reverse=True)[:30],
        }

    def worker_card(self, worker, running):
        jobs = []
        for job in running:
            n, generation = parse_worker_id(job["worker_id"])
            if n != worker["n"]:
                continue
            jobs.append(
                {
                    "id": job["id"],
                    "endpoint": self.endpoint_names[job["endpoint_id"]],
                    "attempt": job["attempt"],
                    "started_at": job["started_at"],
                    "lease_expires_at": job["lease_expires_at"],
                    # The worker restarted, but this job still waits for its old lease.
                    "from_previous_process": generation < worker["generation"],
                }
            )
        return {key: worker[key] for key in ("n", "state", "restarts_in")} | {"jobs": jobs}

    def note_health_changes(self, endpoints, now):
        """`testing` counts as paused, or every test send would add two events."""
        for endpoint in endpoints:
            name = self.endpoint_names[endpoint["id"]]
            was_paused = endpoint["id"] in self.paused
            if endpoint["health"] != "healthy" and not was_paused:
                self.paused.add(endpoint["id"])
                kind = "paused"
            elif endpoint["health"] == "healthy" and was_paused:
                self.paused.remove(endpoint["id"])
                kind = "resumed"
            else:
                continue
            self.health_events.append(
                {"at": now, "kind": kind, "text": f"endpoint {name} {kind}", "job_id": None}
            )


def count_totals(accepted, states, received):
    by_state = Counter(states.values())
    deliveries = Counter(r["event_id"] for r in received if r["status"] in range(200, 300))
    missing = [job_id for job_id in accepted if job_id not in states]
    never_received = [
        job_id for job_id, state in states.items()
        if state == "succeeded" and job_id not in deliveries
    ]
    return {
        "accepted": len(accepted),
        "delivered": by_state["succeeded"],
        "waiting": by_state["queued"] + by_state["running"],
        "needs_review": by_state["unknown"],
        "dead": by_state["dead"],
        "lost": len(missing) + len(never_received),
        "duplicates": sum(count - 1 for count in deliveries.values()),
    }


def parse_worker_id(worker_id):
    """'w2-3-a1b2c3d4' is worker 2, third process. The rest is the scheduler's own suffix."""
    n, generation, _ = worker_id.removeprefix("w").split("-")
    return int(n), int(generation)


def describe_attempt(attempt):
    job = f"job {attempt['job_id'][:4]}"
    worker, _ = parse_worker_id(attempt["worker_id"])
    if attempt["outcome"] == "succeeded":
        kind, text = "recovered", f"{job} recovered: delivered on attempt {attempt['attempt']}"
    elif attempt["outcome"] == "failed":
        kind, text = "failed", f"{job} attempt {attempt['attempt']} failed: {attempt['error']}"
    else:
        # The policy says what happens next: `retry` sends it again, `stop` never does.
        kind = "outcome_unknown"
        if "disappeared" in attempt["error"]:  # written by the reaper
            text = f"worker {worker} lost {job}: outcome unknown"
        else:
            text = f"{job} outcome unknown: {attempt['error']}"
        text += f" (policy: {attempt['on_unknown']})"
    return {"at": attempt["at"], "kind": kind, "text": text, "job_id": attempt["job_id"]}
