"""The claim -> deliver -> record loop. Handles one job at a time.

Run with: python -m scheduler.worker
"""

import asyncio
import logging

import httpx

from scheduler import config, queries
from scheduler.delivery import deliver

log = logging.getLogger("worker")


async def run():
    async with await queries.connect() as conn, httpx.AsyncClient() as client:
        log.info("worker started")
        while True:
            # The claim has committed when claim_job returns, so no transaction is open
            # while we wait for the receiver.
            job = await queries.claim_job(conn)
            if job is None:
                await asyncio.sleep(config.POLL_INTERVAL_SECONDS)
                continue

            result = await deliver(client, job)
            await queries.finish_job(
                conn, job["id"], result.state, result.status_code, result.error
            )
            log.info("job %s %s %s", job["id"], result.state, result.error or "")


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    logging.getLogger("httpx").setLevel(logging.WARNING)
    try:
        asyncio.run(run())
    except KeyboardInterrupt:
        pass
