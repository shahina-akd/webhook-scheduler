"""Sends one webhook and classifies the result."""

import asyncio
from dataclasses import dataclass

import httpx

from scheduler import config


@dataclass
class Result:
    state: str  # 'succeeded' or 'dead'
    status_code: int | None = None
    error: str | None = None


async def deliver(client, job):
    try:
        # httpx timeouts apply to each phase separately, so a receiver that sends one
        # byte at a time could hold us forever. This limits the whole request.
        async with asyncio.timeout(config.REQUEST_TIMEOUT_SECONDS):
            response = await client.post(
                job["url"],
                json=job["payload"],
                headers={"X-Event-Id": str(job["id"])},
                timeout=None,
                follow_redirects=False,
            )
    except TimeoutError:
        return Result("dead", error=f"timed out after {config.REQUEST_TIMEOUT_SECONDS:g}s")
    except Exception as exc:
        # Deliberately broad: whatever goes wrong while sending is this job's problem,
        # and must not stop the worker.
        return Result("dead", error=f"{type(exc).__name__}: {exc}")

    if response.is_success:  # any 2xx
        return Result("succeeded", response.status_code)
    return Result("dead", response.status_code, f"receiver returned {response.status_code}")
