"""HTTP endpoints. The API records jobs and reports on them. It never sends webhooks.

Run with: uvicorn scheduler.api:app --reload
"""

import hashlib
import json
from contextlib import asynccontextmanager
from typing import Annotated, Literal
from uuid import UUID

import psycopg
from fastapi import Depends, FastAPI, Header, HTTPException, Response
from pydantic import BaseModel, Field, HttpUrl, JsonValue

from scheduler import metrics, queries

pool = queries.create_pool()


@asynccontextmanager
async def lifespan(app):
    async with pool:
        yield


app = FastAPI(title="Webhook Scheduler", lifespan=lifespan)


class NewEndpoint(BaseModel):
    url: HttpUrl
    secret: str = Field(min_length=1)  # signs every webhook we send to this URL


class NewJob(BaseModel):
    endpoint_id: int = Field(ge=1, lt=2**63)
    payload: JsonValue
    # Required, so the client decides on purpose: risk a duplicate, or risk a loss.
    on_unknown: Literal["retry", "stop"]


async def get_conn():
    """Borrow a connection for one request."""
    async with pool.connection() as conn:
        yield conn


Conn = Annotated[psycopg.AsyncConnection, Depends(get_conn)]
IdempotencyKey = Annotated[str, Header(min_length=1, max_length=255)]


def hash_request(endpoint_id, payload, on_unknown):
    """Sorted keys, so the same JSON object in a different order is the same request."""
    request = {"endpoint_id": endpoint_id, "payload": payload, "on_unknown": on_unknown}
    text = json.dumps(request, sort_keys=True)
    return hashlib.sha256(text.encode()).hexdigest()


@app.post("/endpoints", status_code=201)
async def register_endpoint(new_endpoint: NewEndpoint, conn: Conn):
    try:
        return await queries.create_endpoint(conn, str(new_endpoint.url), new_endpoint.secret)
    except psycopg.DataError as exc:
        raise HTTPException(422, "secret contains a character that cannot be stored") from exc


@app.post("/jobs", status_code=202)
async def submit_job(
    new_job: NewJob, idempotency_key: IdempotencyKey, response: Response, conn: Conn
):
    request_hash = hash_request(new_job.endpoint_id, new_job.payload, new_job.on_unknown)
    try:
        # The job is committed before we answer, so a 202 means it is safely stored.
        job, created = await queries.create_job(
            conn,
            new_job.endpoint_id,
            new_job.payload,
            new_job.on_unknown,
            idempotency_key,
            request_hash,
        )
    except psycopg.errors.ForeignKeyViolation as exc:
        raise HTTPException(422, "endpoint_id does not exist") from exc
    except psycopg.DataError as exc:
        # Python accepts some JSON that jsonb cannot store, such as NaN or "\u0000".
        raise HTTPException(422, "payload contains a value that cannot be stored") from exc

    if not created:
        if job["request_hash"] != request_hash:
            raise HTTPException(409, "this Idempotency-Key was used for a different request")
        response.status_code = 200
    return job


@app.get("/jobs/{job_id}")
async def read_job(job_id: UUID, conn: Conn):
    job = await queries.get_job(conn, job_id)
    if job is None:
        raise HTTPException(404, "job not found")
    return job | {"attempts": await queries.get_attempts(conn, job_id)}


@app.get("/metrics")
async def read_metrics(conn: Conn):
    text = metrics.render(await queries.get_metrics(conn))
    return Response(text, media_type="text/plain; version=0.0.4")
