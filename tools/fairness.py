"""Measures how long a fast customer waits while a slow one has a huge backlog.

Run with: python -m tools.fairness

Prints the queue delay of the fast customer's jobs: the time from submitting a job to
starting its first attempt. Uses its own database, and the real settings except for the circuit breaker.
"""

import argparse
import statistics
import tempfile
import time
from pathlib import Path

from tools.harness import running_system

# The slow customer's requests all time out, so the circuit breaker would pause it. Turn
# that off, to measure what fairness does on its own.
SETTINGS = {"PAUSE_AFTER_FAILURES": "1000000"}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--slow-jobs", type=int, default=5000)
    parser.add_argument("--fast-jobs", type=int, default=20)
    parser.add_argument("--workers", type=int, default=2)
    parser.add_argument("--give-up-after", type=float, default=30, help="seconds")
    parser.add_argument("--database", default="scheduler_fairness")
    args = parser.parse_args()

    logs = Path(tempfile.mkdtemp(prefix="fairness-"))
    with (
        open(logs / "processes.log", "w") as output,
        running_system(args.database, logs / "receiver.log", SETTINGS, output) as system,
    ):
        # Each slow request holds a slot for the full 10-second request limit.
        slow_url = f"{system.webhook_url}?stall=10"
        system.submit(slow_url, {})
        # Copy that job in SQL. Sending thousands of requests would only test the API.
        system.db.execute(
            """
            INSERT INTO jobs (endpoint_id, payload, on_unknown, idempotency_key, request_hash)
            SELECT endpoint_id, payload, on_unknown, 'copy-' || n, request_hash
            FROM jobs, generate_series(1, %s) n
            """,
            [args.slow_jobs - 1],
        )

        for _ in range(args.workers):
            system.start_worker()
        time.sleep(5)  # let the slow customer fill every slot it can get

        fast_ids = []
        for n in range(args.fast_jobs):
            fast_ids.append(system.submit(system.webhook_url, n)["id"])
            time.sleep(0.5)

        deadline = time.monotonic() + args.give_up_after
        while True:
            delays = [
                float(delay)
                for (delay,) in system.db.execute(
                    """
                    SELECT extract(epoch FROM a.started_at - j.created_at)
                    FROM jobs j JOIN attempts a ON a.job_id = j.id AND a.attempt = 1
                    WHERE j.id = ANY(%s::uuid[])
                    """,
                    [fast_ids],
                )
            ]
            if len(delays) == len(fast_ids) or time.monotonic() > deadline:
                break
            time.sleep(0.2)

    print(f"fast jobs started: {len(delays)} of {len(fast_ids)}")
    if len(delays) == len(fast_ids):
        print(f"queue delay: median {statistics.median(delays):.2f}s, max {max(delays):.2f}s")
    else:
        print(f"gave up {args.give_up_after:g}s after submitting the last one")


if __name__ == "__main__":
    main()
