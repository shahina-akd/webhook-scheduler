"""The claim -> deliver -> record loop. Each process runs several slots of it, plus a
reaper that recovers jobs whose worker disappeared and expires old ones.

Run with: python -m scheduler.worker
Stop with SIGTERM or Ctrl-C: it stops claiming, finishes its current jobs, and exits.
"""

import asyncio
import logging
import random
import secrets
import signal

import httpx

from scheduler import config, queries
from scheduler.delivery import Result, deliver

log = logging.getLogger("worker")

# Unique per process start, so a restarted worker is never mistaken for its old self.
WORKER_ID = f"{config.WORKER_LABEL}-{secrets.token_hex(4)}"


def decide(job, result):
    """What happens to the job now? Returns (new_state, failure_increment, delay_seconds)."""
    if result.outcome == "succeeded":
        return "succeeded", 0, 0
    if result.outcome == "unknown" and job["on_unknown"] == "stop":
        return "unknown", 0, 0
    if not result.can_retry:
        return "dead", 0, 0
    if job["is_test"]:
        # We chose this job to find out whether the endpoint is back. That should not
        # use up the job's own retries.
        return "queued", 0, max(config.TEST_INTERVAL_SECONDS, result.retry_after)

    failures = job["failure_count"] + 1
    if failures >= job["max_failures"]:
        return "dead", 1, 0
    return "queued", 1, max(backoff(failures), result.retry_after)


def backoff(failures):
    """Doubles with every failure. Jitter keeps jobs that failed together from all
    coming back together."""
    delay = config.BACKOFF_BASE_SECONDS * 2 ** (failures - 1)
    return min(config.BACKOFF_MAX_SECONDS, delay) * random.uniform(0.5, 1)


async def run_slot(client, stop):
    """Handle one job at a time until asked to stop."""
    async with await queries.connect() as conn:
        # Checked only between jobs, so a job we have claimed is always finished.
        while not stop.is_set():
            # The claim has committed when claim_job returns, so no transaction is open
            # while we wait for the receiver.
            job = await queries.claim_job(conn, WORKER_ID)
            if job is None:
                # Jitter keeps the slots from all polling at the same moment.
                await pause(stop, config.POLL_INTERVAL_SECONDS * random.uniform(0.5, 1.5))
                continue

            result = await deliver(client, job)
            new_state, failure_increment, delay = decide(job, result)
            still_owner = await queries.finish_job(
                conn, job, result, new_state, failure_increment, delay
            )
            if not still_owner:
                # Tools look for this line, because the database cannot always tell: a late
                # result may have no status code.
                log.warning(
                    "result_rejected job=%s attempt=%d worker=%s",
                    job["id"], job["attempt"], WORKER_ID,
                )
                continue
            log.info(
                "job %s attempt %d %s, now %s %s",
                job["id"], job["attempt"], result.outcome, new_state, result.error or "",
            )


async def run_reaper(stop):
    """Regularly recover every job whose lease has expired, and expire old jobs."""
    async with await queries.connect() as conn:
        while not stop.is_set():
            if expired := await queries.expire_old_jobs(conn):
                log.warning("%d jobs were queued for too long, now dead", expired)
            if not await reap_one(conn):
                await pause(stop, config.REAPER_INTERVAL_SECONDS)


async def reap_one(conn):
    """Recover one job, if there is one. One per transaction, so locks stay short."""
    async with conn.transaction():
        job = await queries.pick_expired(conn)
        if job is None:
            return False
        # The worker may have died before, during, or after sending. Nobody can tell.
        result = Result(
            "unknown",
            error="worker disappeared before recording a result",
            endpoint_looks="no evidence",
        )
        new_state, failure_increment, _ = decide(job, result)
        # No delay: a crashed worker says nothing about the receiver's health.
        await queries.finish_job(conn, job, result, new_state, failure_increment, 0)
    log.warning("job %s attempt %d recovered, now %s", job["id"], job["attempt"], new_state)
    return True


async def pause(stop, seconds):
    """Sleep, but wake at once when asked to stop."""
    try:
        await asyncio.wait_for(stop.wait(), timeout=seconds)
    except TimeoutError:
        pass


async def run():
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, stop.set)

    async with httpx.AsyncClient() as client, asyncio.TaskGroup() as tasks:
        for _ in range(config.WORKER_SLOTS):
            tasks.create_task(run_slot(client, stop))
        tasks.create_task(run_reaper(stop))
        log.info("worker %s started with %d slots", WORKER_ID, config.WORKER_SLOTS)
    log.info("worker stopped")


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    logging.getLogger("httpx").setLevel(logging.WARNING)
    asyncio.run(run())
