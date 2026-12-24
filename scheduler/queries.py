"""All SQL lives here.

Connections are in autocommit mode, so each statement is its own transaction unless it
is inside `conn.transaction()`. Either way, everything has committed by the time a
function returns.
"""

import psycopg
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

from scheduler import config


async def connect():
    return await psycopg.AsyncConnection.connect(
        config.DATABASE_URL, autocommit=True, row_factory=dict_row
    )


async def create_job(conn, url, payload, on_unknown, key, request_hash):
    """Insert a job, or find the one that already has this key.

    Returns (job, created). Inserting first lets the unique constraint decide between
    simultaneous requests. Checking first would let two of them both see "no such key".
    """
    cur = await conn.execute(
        """
        INSERT INTO jobs (url, payload, on_unknown, idempotency_key, request_hash)
        VALUES (%(url)s, %(payload)s, %(on_unknown)s, %(key)s, %(hash)s)
        ON CONFLICT (idempotency_key) DO NOTHING
        RETURNING *
        """,
        {
            "url": url,
            "payload": Jsonb(payload),
            "on_unknown": on_unknown,
            "key": key,
            "hash": request_hash,
        },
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


async def get_attempts(conn, job_id):
    cur = await conn.execute(
        """
        SELECT attempt, worker_id, started_at, finished_at, outcome, status_code, error
        FROM attempts
        WHERE job_id = %(id)s
        ORDER BY attempt
        """,
        {"id": job_id},
    )
    return await cur.fetchall()


async def claim_job(conn, worker_id):
    """Claim the job that has been due the longest and record that an attempt started.

    Returns the job, or None if nothing is due.

    FOR UPDATE locks the row while we change it, so nobody else can claim it. SKIP
    LOCKED makes other workers take the next job instead of waiting for this one.
    """
    async with conn.transaction():
        cur = await conn.execute(
            """
            UPDATE jobs
            SET state = 'running',
                attempt = attempt + 1,
                worker_id = %(worker_id)s
            WHERE id = (
              SELECT id FROM jobs
              WHERE state = 'queued' AND run_at <= now()
              ORDER BY run_at
              LIMIT 1
              FOR UPDATE SKIP LOCKED
            )
            RETURNING *
            """,
            {"worker_id": worker_id},
        )
        job = await cur.fetchone()
        if job is not None:
            await conn.execute(
                """
                INSERT INTO attempts (job_id, attempt, worker_id)
                VALUES (%(id)s, %(attempt)s, %(worker_id)s)
                """,
                {"id": job["id"], "attempt": job["attempt"], "worker_id": worker_id},
            )
    return job


async def finish_job(conn, job, result, new_state, failure_increment, delay_seconds):
    """Record how the attempt went and what happens to the job, in one transaction."""
    async with conn.transaction():
        await conn.execute(
            """
            UPDATE jobs
            SET state = %(new_state)s,
                failure_count = failure_count + %(failure_increment)s,
                run_at = CASE WHEN %(new_state)s = 'queued'
                         THEN now() + make_interval(secs => %(delay_seconds)s)
                         ELSE run_at END,
                worker_id = NULL,
                finished_at = CASE WHEN %(new_state)s = 'queued' THEN NULL ELSE now() END
            WHERE id = %(id)s
            """,
            {
                "id": job["id"],
                "new_state": new_state,
                "failure_increment": failure_increment,
                "delay_seconds": delay_seconds,
            },
        )
        await conn.execute(
            """
            UPDATE attempts
            SET finished_at = now(),
                outcome = %(outcome)s,
                status_code = %(status_code)s,
                error = %(error)s
            WHERE job_id = %(id)s AND attempt = %(attempt)s
            """,
            {
                "id": job["id"],
                "attempt": job["attempt"],
                "outcome": result.outcome,
                "status_code": result.status_code,
                "error": result.error,
            },
        )
