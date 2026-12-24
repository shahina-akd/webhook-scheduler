"""All SQL lives here.

Connections are in autocommit mode, so each statement is its own transaction and has
committed by the time the function returns.
"""

import psycopg
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

from scheduler import config


async def connect():
    return await psycopg.AsyncConnection.connect(
        config.DATABASE_URL, autocommit=True, row_factory=dict_row
    )


async def create_job(conn, url, payload, key, request_hash):
    """Insert a job, or find the one that already has this key.

    Returns (job, created). Inserting first lets the unique constraint decide between
    simultaneous requests. Checking first would let two of them both see "no such key".
    """
    cur = await conn.execute(
        """
        INSERT INTO jobs (url, payload, idempotency_key, request_hash)
        VALUES (%(url)s, %(payload)s, %(key)s, %(hash)s)
        ON CONFLICT (idempotency_key) DO NOTHING
        RETURNING *
        """,
        {"url": url, "payload": Jsonb(payload), "key": key, "hash": request_hash},
    )
    if job := await cur.fetchone():
        return job, True

    cur = await conn.execute(
        "SELECT * FROM jobs WHERE idempotency_key = %(key)s", {"key": key}
    )
    return await cur.fetchone(), False


async def get_job(conn, job_id):
    cur = await conn.execute("SELECT * FROM jobs WHERE id = %(id)s", {"id": job_id})
    return await cur.fetchone()


async def claim_job(conn):
    """Mark the oldest queued job as running and return it, or None if there is none.

    FOR UPDATE locks the row while we change it, so nobody else can claim it. SKIP
    LOCKED makes other workers take the next job instead of waiting for this one.
    """
    cur = await conn.execute(
        """
        UPDATE jobs
        SET state = 'running'
        WHERE id = (
          SELECT id FROM jobs
          WHERE state = 'queued'
          ORDER BY created_at
          LIMIT 1
          FOR UPDATE SKIP LOCKED
        )
        RETURNING *
        """
    )
    return await cur.fetchone()


async def finish_job(conn, job_id, state, status_code, error):
    await conn.execute(
        """
        UPDATE jobs
        SET state = %(state)s,
            status_code = %(status_code)s,
            error = %(error)s,
            finished_at = now()
        WHERE id = %(id)s
        """,
        {"id": job_id, "state": state, "status_code": status_code, "error": error},
    )
