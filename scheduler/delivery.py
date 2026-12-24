"""Sends one webhook and classifies the result.

The question is always: do we know whether the receiver got it?
"""

import asyncio
from dataclasses import dataclass
from email.utils import parsedate_to_datetime

import httpx

from scheduler import config


@dataclass
class Result:
    outcome: str  # 'succeeded', 'failed' (we know it did not work), or 'unknown'
    status_code: int | None = None
    error: str | None = None
    can_retry: bool = True  # False when the receiver rejected the webhook for good
    retry_after: float = 0  # seconds the receiver asked us to wait


async def deliver(client, job):
    try:
        # httpx timeouts apply to each phase separately, so a receiver that sends one
        # byte at a time could hold us forever. The outer limit covers the whole request.
        # The shorter connect timeout tells "never connected" apart from "no answer".
        async with asyncio.timeout(config.REQUEST_TIMEOUT_SECONDS):
            response = await client.post(
                job["url"],
                json=job["payload"],
                headers={"X-Event-Id": str(job["id"]), "X-Attempt": str(job["attempt"])},
                timeout=httpx.Timeout(None, connect=config.CONNECT_TIMEOUT_SECONDS),
                follow_redirects=False,
            )
    except (httpx.ConnectError, httpx.ConnectTimeout) as exc:
        # Nothing was sent, so this is a definite failure.
        return Result("failed", error=f"{type(exc).__name__}: {exc}")
    except TimeoutError:
        return Result("unknown", error=f"timed out after {config.REQUEST_TIMEOUT_SECONDS:g}s")
    except Exception as exc:
        # Deliberately broad. The receiver may have the webhook, and one bad job must
        # not stop the worker.
        return Result("unknown", error=f"{type(exc).__name__}: {exc}")

    return classify_response(response)


def classify_response(response):
    status = response.status_code
    if response.is_success:  # any 2xx
        return Result("succeeded", status)

    error = f"receiver returned {status}"
    if status == 429:
        return Result("failed", status, error, retry_after=parse_retry_after(response.headers))
    if status == 408 or status >= 500:
        return Result("failed", status, error)
    return Result("failed", status, error, can_retry=False)


def parse_retry_after(headers):
    """Seconds to wait, or 0 if the header is missing or makes no sense.

    The header holds either a number of seconds or a date. A date is compared with the
    response's own Date header, so both times come from the receiver's clock.
    """
    value = headers.get("Retry-After", "")
    try:
        seconds = int(value)
    except ValueError:
        try:
            until = parsedate_to_datetime(value)
            seconds = (until - parsedate_to_datetime(headers.get("Date", ""))).total_seconds()
        except (ValueError, TypeError):
            return 0
    return min(max(seconds, 0), config.RETRY_AFTER_MAX_SECONDS)
