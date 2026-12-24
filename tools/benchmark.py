"""Measures throughput, queue delay, and crash recovery time.

Run with: python -m tools.benchmark

Uses its own database and the real settings. Each measurement runs three times and
reports the median. For fairness, see tools/fairness.py.
"""

import argparse
import signal
import statistics
import tempfile
import time
from contextlib import contextmanager
from pathlib import Path

from tools.harness import running_system, wait_for

RUNS = 3
CUSTOMERS = 20  # with a cap of 5 each, never the limit for 40 slots


@contextmanager
def benchmark_system():
    logs = Path(tempfile.mkdtemp(prefix="benchmark-"))
    with (
        open(logs / "processes.log", "w") as output,
        running_system("scheduler_benchmark", logs / "receiver.log", {}, output) as system,
    ):
        yield system


def customer_urls(system, delay):
    return [f"{system.webhook_url}?stall={delay}&customer={n}" for n in range(CUSTOMERS)]


def throughput(jobs, workers, delay):
    """Jobs per second while working through a backlog."""
    with benchmark_system() as system:
        for url in customer_urls(system, delay):
            system.endpoint_id(url)
        system.db.execute(
            """
            INSERT INTO jobs (endpoint_id, payload, on_unknown, idempotency_key, request_hash)
            SELECT e.id, '{}', 'stop', e.id || '-' || n, ''
            FROM generate_series(1, %s) n, endpoints e
            """,
            [jobs // CUSTOMERS],
        )
        system.db.execute("ANALYZE jobs")
        for _ in range(workers):
            system.start_worker()
        wait_for(lambda: system.count_by_state() == {"succeeded": jobs}, timeout=300)

        # Only the middle 80%, to leave out starting up and running dry.
        [seconds] = system.db.execute(
            """
            SELECT extract(epoch FROM
              percentile_disc(0.9) WITHIN GROUP (ORDER BY finished_at)
              - percentile_disc(0.1) WITHIN GROUP (ORDER BY finished_at))
            FROM jobs
            """
        ).fetchone()
        return 0.8 * jobs / float(seconds)


def queue_delay(rate, seconds, workers, delay):
    """p50 and p99 of the time from creating a job to starting its first attempt."""
    with benchmark_system() as system:
        urls = customer_urls(system, delay)
        for url in urls:
            system.endpoint_id(url)
        for _ in range(workers):
            system.start_worker()
        time.sleep(2)  # let the workers start

        count = rate * seconds
        start = time.monotonic()
        for n in range(count):
            system.submit(urls[n % CUSTOMERS], {})
            time.sleep(max(0, start + (n + 1) / rate - time.monotonic()))
        actual_rate = count / (time.monotonic() - start)
        wait_for(lambda: system.count_by_state() == {"succeeded": count}, timeout=60)

        p50, p99 = system.db.execute(
            """
            SELECT percentile_cont(ARRAY[0.5, 0.99]) WITHIN GROUP
                     (ORDER BY extract(epoch FROM a.started_at - j.created_at)::float8)
            FROM jobs j JOIN attempts a ON a.job_id = j.id AND a.attempt = 1
            """
        ).fetchone()[0]
        return p50, p99, actual_rate


def recovery_times():
    """Seconds from SIGKILL to the job's next attempt, for RUNS separate crashes."""
    with benchmark_system() as system:
        crashes = []
        for n in range(RUNS):
            # A one-slot worker, killed while the receiver is still holding its request.
            url = f"{system.webhook_url}?stall=8&times=1&customer={n}"
            job_id = system.submit(url, {}, "retry")["id"]
            victim = system.start_worker(WORKER_SLOTS="1")
            wait_for(lambda: system.received(job_id))
            victim.send_signal(signal.SIGKILL)
            [killed_at] = system.db.execute("SELECT now()").fetchone()
            crashes.append((job_id, killed_at))

        for _ in range(2):
            system.start_worker()

        def next_attempts():
            rows = system.db.execute("SELECT job_id::text, started_at FROM attempts WHERE attempt = 2")
            found = dict(rows.fetchall())
            return found if len(found) == RUNS else None

        started = wait_for(next_attempts, timeout=60)
        return [(started[job_id] - killed_at).total_seconds() for job_id, killed_at in crashes]


def report(name, values, unit):
    each = ", ".join(f"{value:.3g}" for value in values)
    print(f"{name}: median {statistics.median(values):.3g} {unit}  (runs: {each})", flush=True)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--jobs", type=int, default=10000)
    parser.add_argument("--workers", type=int, default=4)
    parser.add_argument("--rate", type=int, default=50, help="jobs per second for queue delay")
    parser.add_argument("--seconds", type=int, default=15, help="length of a queue delay run")
    args = parser.parse_args()
    print(f"{args.workers} workers with 10 slots each, {CUSTOMERS} endpoints", flush=True)

    for delay in (0, 0.05):
        values = [throughput(args.jobs, args.workers, delay) for _ in range(RUNS)]
        report(f"throughput, receiver delay {delay * 1000:.0f} ms", values, "jobs/s")

    runs = [queue_delay(args.rate, args.seconds, args.workers, 0.05) for _ in range(RUNS)]
    report("submitted, receiver delay 50 ms", [run[2] for run in runs], "jobs/s")
    report("queue delay p50", [run[0] * 1000 for run in runs], "ms")
    report("queue delay p99", [run[1] * 1000 for run in runs], "ms")

    report("recovery after SIGKILL", recovery_times(), "s")


if __name__ == "__main__":
    main()
