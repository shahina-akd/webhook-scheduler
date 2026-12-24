"""HTTP endpoints. The API records jobs and reports on them. It never sends webhooks.

Run with: uvicorn scheduler.api:app --reload
"""

from typing import Annotated
from uuid import UUID

import psycopg
from fastapi import Depends, FastAPI, HTTPException
from pydantic import BaseModel, HttpUrl, JsonValue

from scheduler import queries

app = FastAPI(title="Webhook Scheduler")


class NewJob(BaseModel):
    url: HttpUrl
    payload: JsonValue


async def get_conn():
    """One connection per request."""
    async with await queries.connect() as conn:
        yield conn


Conn = Annotated[psycopg.AsyncConnection, Depends(get_conn)]


@app.post("/jobs", status_code=202)
async def submit_job(new_job: NewJob, conn: Conn):
    try:
        # The job is committed before we answer, so a 202 means it is safely stored.
        return await queries.create_job(conn, str(new_job.url), new_job.payload)
    except psycopg.DataError as exc:
        # Python accepts some JSON that jsonb cannot store, such as NaN or "\u0000".
        raise HTTPException(422, "payload contains a value that cannot be stored") from exc


@app.get("/jobs/{job_id}")
async def read_job(job_id: UUID, conn: Conn):
    job = await queries.get_job(conn, job_id)
    if job is None:
        raise HTTPException(404, "job not found")
    return job
