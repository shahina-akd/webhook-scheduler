"""Kills and freezes workers while they deliver jobs, then checks that nothing broke.

Run with: python -m tools.chaos [--jobs 1000] [--workers 4] [--seconds 30] [--seed N]
The full test: python -m tools.chaos --jobs 10000 --workers 6 --seconds 180

Uses its own database, scheduler_chaos, which is recreated on every run. The invariants
it checks are the ones in docs/TESTING.md.
"""

import argparse
import random
import signal
import sys
import tempfile
import threading
import time
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import psycopg
from psycopg.rows import dict_row

from tools.harness import running_system, wait_for

# Shorter than the real settings, but in similar proportions.
SETTINGS = {
    "REQUEST_TIMEOUT_SECONDS": "1",
    "CONNECT_TIMEOUT_SECONDS": "0.4",
    "LEASE_SECONDS": "3",
    "REAPER_INTERVAL_SECONDS": "0.5",
    "POLL_INTERVAL_SECONDS": "0.1",
    "BACKOFF_BASE_SECONDS": "0.1",
    "IDLE_TRANSACTION_TIMEOUT_SECONDS": "2",
    "TEST_INTERVAL_SECONDS": "4",
}
FREEZE_SECONDS = 5  # longer than the lease plus the reaper interval

# Two of the ten customers are down for a while at first, long enough to be paused.
CUSTOMERS = ["down_for=10&customer=0", "down_for=10&customer=1"]
CUSTOMERS += [f"customer={n}" for n in range(2, 10)]

# How the receiver behaves for one job. The stalls make it likely that a worker is hit
# in the middle of a delivery.
RECEIVER_BEHAVIOR = [
    "stall=0.3",
    "stall=0.8",
    "status=500&times=2",
    "stall=1.5&times=1",  # longer than the request limit
    "close=1&times=1",
    "status=400",
]

FINAL_STATES = {"succeeded", "dead", "unknown"}


def submit_jobs(system, rng, count, seconds, accepted):
    """Submit jobs at a steady pace, so there is always work while the chaos runs."""
    for n in range(count):
        url = f"{system.webhook_url}?{rng.choice(CUSTOMERS)}"
        payload = {"n": n, "receiver": rng.choice(RECEIVER_BEHAVIOR)}
        accepted.append(system.submit(url, payload, rng.choice(["retry", "stop"]))["id"])
        time.sleep(seconds / count)


def cause_chaos(system, rng, workers, keep_going):
    """Kill or freeze random workers until told to stop. Returns what it did."""
    done = Counter()
    ever_frozen = set()
    frozen = []  # (when to wake it, worker), oldest first
    while keep_going():
        time.sleep(rng.uniform(0.3, 1))
        while frozen and frozen[0][0] <= time.monotonic():
            frozen.pop(0)[1].send_signal(signal.SIGCONT)

        # A worker frozen inside a transaction loses its connection and exits when it
        # wakes. Restart it, as a supervisor would. No other exit is acceptable.
        for i, worker in enumerate(workers):
            if worker.poll() is not None and worker in ever_frozen:
                workers[i] = system.start_worker()
                done["restarts"] += 1

        asleep = [worker for _, worker in frozen]
        awake = [worker for worker in workers if worker not in asleep]
        victim = rng.choice(awake)
        # Always leave one worker awake to do the recovering.
        if len(awake) > 1 and rng.random() < 0.5:
            victim.send_signal(signal.SIGSTOP)
            frozen.append((time.monotonic() + FREEZE_SECONDS, victim))
            ever_frozen.add(victim)
            done["freezes"] += 1
        else:
            victim.kill()
            workers[workers.index(victim)] = system.start_worker()
            done["kills"] += 1

    for _, worker in frozen:
        worker.send_signal(signal.SIGCONT)
    return done, ever_frozen


def watch_counters(system, keep_going, problems):
    """Invariants 7 and 8, checked all through the run. Returns how many times it looked."""
    looks = 0
    with psycopg.connect(system.env["DATABASE_URL"], autocommit=True) as conn:
        while keep_going():
            # One query, so both numbers come from the same moment.
            rows = conn.execute(
                """
                SELECT * FROM (
                  SELECT e.id, e.health, e.in_flight, e.max_in_flight,
                         (SELECT count(*) FROM jobs j
                          WHERE j.endpoint_id = e.id AND j.state = 'running') AS running
                  FROM endpoints e
                ) counts
                WHERE in_flight <> running OR in_flight > max_in_flight
                   OR (health = 'testing' AND running = 0)
                """
            ).fetchall()
            for endpoint, health, in_flight, cap, running in rows:
                problems.append(
                    f"7/8. endpoint {endpoint} is {health} with in_flight {in_flight} (cap {cap}) "
                    f"but {running} running jobs"
                )
            looks += 1
            time.sleep(0.05)
    return looks


def check_invariants(accepted, jobs, attempts, received):
    """Returns a list of problems. Empty means every invariant holds."""
    problems = []
    attempts_of = defaultdict(list)
    for a in attempts:
        attempts_of[a["job_id"]].append(a)
    outcome_of = {(a["job_id"], a["attempt"]): a["outcome"] for a in attempts}
    delivered = {(r["event_id"], r["attempt"]) for r in received if r["status"] in range(200, 300)}

    # 1. Nothing lost.
    for job_id in accepted:
        state = jobs[job_id]["state"] if job_id in jobs else "missing"
        if state not in FINAL_STATES:
            problems.append(f"1. job {job_id} was accepted but is {state}")

    for job_id, job in jobs.items():
        history = attempts_of[job_id]
        successes = [a["attempt"] for a in history if a["outcome"] == "succeeded"]

        # 2. No false success. The receiver's own log must agree.
        if job["state"] == "succeeded" and not successes:
            problems.append(f"2. job {job_id} succeeded without a successful attempt")
        for attempt in successes:
            if (job_id, attempt) not in delivered:
                problems.append(f"2. job {job_id} attempt {attempt} was never received")

        # 3. At most one recorded success.
        if len(successes) > 1:
            problems.append(f"3. job {job_id} succeeded {len(successes)} times")

        # 6. `stop` is respected.
        if job["on_unknown"] == "stop" and any(a["outcome"] == "unknown" for a in history[:-1]):
            problems.append(f"6. job {job_id} was sent again after an unknown outcome")

    # 4. Duplicates are explained: a 2xx we did not record as a success is an unknown.
    for job_id, attempt in delivered:
        outcome = outcome_of.get((job_id, attempt))
        if outcome not in ("succeeded", "unknown"):
            problems.append(f"4. job {job_id} attempt {attempt} arrived but is {outcome}")

    # 5. No repeated sends.
    for (job_id, attempt), count in Counter(
        (r["event_id"], r["attempt"]) for r in received
    ).items():
        if count > 1:
            problems.append(f"5. job {job_id} attempt {attempt} was sent {count} times")

    return problems


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--jobs", type=int, default=1000)
    parser.add_argument("--workers", type=int, default=4)
    parser.add_argument("--seconds", type=float, default=30, help="how long the chaos lasts")
    parser.add_argument("--seed", type=int, default=random.randrange(10**6))
    args = parser.parse_args()

    logs = Path(tempfile.mkdtemp(prefix="chaos-"))
    print(f"seed {args.seed}, logs in {logs}", flush=True)

    with (
        open(logs / "processes.log", "w") as output,
        running_system("scheduler_chaos", logs / "receiver.log", SETTINGS, output) as system,
        ThreadPoolExecutor(1) as pool,
    ):
        workers = [system.start_worker() for _ in range(args.workers)]
        accepted = []
        # Separate generators, so the timing of one thread cannot affect the other.
        submitter = threading.Thread(
            target=submit_jobs,
            args=(system, random.Random(args.seed), args.jobs, args.seconds, accepted),
        )
        submitter.start()
        problems = []
        finished = threading.Event()
        watcher = pool.submit(watch_counters, system, lambda: not finished.is_set(), problems)
        done, ever_frozen = cause_chaos(
            system, random.Random(args.seed + 1), workers, submitter.is_alive
        )
        submitter.join()

        try:
            wait_for(lambda: set(system.count_by_state()) <= FINAL_STATES, timeout=60)
        except AssertionError:
            problems.append("1. some jobs did not reach a final state within 60s")
        finished.set()
        looks = watcher.result()
        [in_flight] = system.db.execute("SELECT sum(in_flight) FROM endpoints").fetchone()
        if in_flight != 0:
            problems.append(f"7. in_flight adds up to {in_flight} after every job finished")
        if system.db.execute("SELECT 1 FROM endpoints WHERE health = 'testing'").fetchone():
            problems.append("8. an endpoint is stuck in testing after every job finished")
        if len(accepted) != args.jobs:
            problems.append(f"only {len(accepted)} of {args.jobs} jobs were accepted")
        if any(w.poll() is not None and w not in ever_frozen for w in workers):
            problems.append("a worker exited on its own")

        cur = system.db.cursor(row_factory=dict_row)
        jobs = {j["id"]: j for j in cur.execute("SELECT id::text, state, on_unknown FROM jobs")}
        attempts = cur.execute(
            """
            SELECT job_id::text, attempt, outcome, error, is_test
            FROM attempts ORDER BY job_id, attempt
            """
        ).fetchall()
        received = system.received()

    problems += check_invariants(accepted, jobs, attempts, received)

    # Counted from the log, because late_status_code stays empty when the worker woke up
    # after its own request limit and so never read an answer.
    late_results = (logs / "processes.log").read_text().count("came back too late")

    deliveries = Counter(r["event_id"] for r in received if r["status"] in range(200, 300))
    print(f"jobs:       {len(accepted)} accepted, {dict(Counter(j['state'] for j in jobs.values()))}")
    print(f"chaos:      {done['kills']} kills, {done['freezes']} freezes, {done['restarts']} restarts")
    print(f"counters:   checked {looks} times")
    print(f"test sends: {sum(a['is_test'] for a in attempts)} to paused endpoints")
    print(f"recovered:  {sum('disappeared' in (a['error'] or '') for a in attempts)} attempts")
    print(f"late:       {late_results} results ignored")
    print(f"duplicates: {sum(n - 1 for n in deliveries.values())} extra deliveries")
    for problem in problems[:20]:
        print(f"PROBLEM {problem}")
    print("FAILED" if problems else "all invariants hold")
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main())
