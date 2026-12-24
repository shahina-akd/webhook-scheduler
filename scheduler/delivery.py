"""Sends one webhook and classifies the result.

The question is always: do we know whether the receiver got it?
"""

import asyncio
import hashlib
import hmac
import json
from dataclasses import dataclass
from datetime import UTC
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
    endpoint_looks: str = "up"  # 'up', 'down', or 'no evidence'


def build_request(job):
    """The body and headers. The signature covers the exact bytes we send."""
    body = json.dumps(job["payload"]).encode()
    created = job["created_at"].astimezone(UTC).isoformat()
    headers = {
        "Content-Type": "application/json",
        "X-Event-Id": str(job["id"]),
        "X-Event-Created": created,
        "X-Attempt": str(job["attempt"]),
        "X-Signature": sign(job["secret"], created, body),
    }
    return body, headers


def sign(secret, created, body):
    """Lets the receiver check that a webhook is from us and was not changed."""
    message = created.encode() + b"." + body
    return hmac.new(secret.encode(), message, hashlib.sha256).hexdigest()


async def deliver(client, job):
    body, headers = build_request(job)
    try:
        # httpx timeouts apply to each phase separately, so a receiver that sends one
        # byte at a time could hold us forever. The outer limit covers the whole request.
        # The shorter connect timeout tells "never connected" apart from "no answer".
        async with asyncio.timeout(config.REQUEST_TIMEOUT_SECONDS):
            response = await client.post(
                job["url"],
                content=body,
                headers=headers,
                timeout=httpx.Timeout(None, connect=config.CONNECT_TIMEOUT_SECONDS),
                follow_redirects=False,
            )
    except (httpx.ConnectError, httpx.ConnectTimeout) as exc:
        # Nothing was sent, so this is a definite failure.
        return Result("failed", error=f"{type(exc).__name__}: {exc}", endpoint_looks="down")
    except TimeoutError:
        error = f"timed out after {config.REQUEST_TIMEOUT_SECONDS:g}s"
        return Result("unknown", error=error, endpoint_looks="down")
    except Exception as exc:
        # Deliberately broad. The receiver may have the webhook, and one bad job must
        # not stop the worker.
        return Result("unknown", error=f"{type(exc).__name__}: {exc}", endpoint_looks="down")

    return classify_response(response)


def classify_response(response):
    status = response.status_code
    if response.is_success:  # any 2xx
        return Result("succeeded", status)

    error = f"receiver returned {status}"
    if status == 429:
        return Result("failed", status, error, retry_after=parse_retry_after(response.headers))
    if status == 408:
        return Result("failed", status, error)
    if status >= 500:
        return Result("failed", status, error, endpoint_looks="down")
    # A rejection is about this webhook. The endpoint itself is up and answering.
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
    return min(max(seconds, 0), config.JOB_EXPIRY_SECONDS)
