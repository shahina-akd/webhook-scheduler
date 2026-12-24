"""The claim -> deliver -> record loop. Each process runs several slots of it.

Run with: python -m scheduler.worker
Stop with SIGTERM or Ctrl-C: it stops claiming, finishes its current jobs, and exits.
"""

import asyncio
import logging
import random
import signal

import httpx

from scheduler import config, queries
from scheduler.delivery import deliver

log = logging.getLogger("worker")


async def run_slot(client, stop):
    """Handle one job at a time until asked to stop."""
    async with await queries.connect() as conn:
        # Checked only between jobs, so a job we have claimed is always finished.
        while not stop.is_set():
            # The claim has committed when claim_job returns, so no transaction is open
            # while we wait for the receiver.
            job = await queries.claim_job(conn)
            if job is None:
                await idle(stop)
                continue

            result = await deliver(client, job)
            await queries.finish_job(
                conn, job["id"], result.state, result.status_code, result.error
            )
            log.info("job %s %s %s", job["id"], result.state, result.error or "")


async def idle(stop):
    """Wait before polling again, but wake at once when asked to stop."""
    # Jitter keeps the slots from all polling at the same moment.
    delay = config.POLL_INTERVAL_SECONDS * random.uniform(0.5, 1.5)
    try:
        await asyncio.wait_for(stop.wait(), timeout=delay)
    except TimeoutError:
        pass


async def run():
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, stop.set)

    async with httpx.AsyncClient() as client, asyncio.TaskGroup() as slots:
        for _ in range(config.WORKER_SLOTS):
            slots.create_task(run_slot(client, stop))
        log.info("worker started with %d slots", config.WORKER_SLOTS)
    log.info("worker stopped")


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    logging.getLogger("httpx").setLevel(logging.WARNING)
    asyncio.run(run())
