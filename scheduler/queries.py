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
        SELECT attempt, worker_id, started_at, finished_at, outcome, status_code, error,
               late_status_code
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
                worker_id = %(worker_id)s,
                lease_expires_at = now() + make_interval(secs => %(lease_seconds)s)
            WHERE id = (
              SELECT id FROM jobs
              WHERE state = 'queued' AND run_at <= now()
              ORDER BY run_at
              LIMIT 1
              FOR UPDATE SKIP LOCKED
            )
            RETURNING *
            """,
            {"worker_id": worker_id, "lease_seconds": config.LEASE_SECONDS},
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
    """Record how the attempt went and what happens to the job, in one transaction.

    Returns False if this attempt no longer owns the job. That happens when a worker
    froze for so long that its lease expired and the reaper took the job away. Then the
    job is left alone, and only the late status is saved, for debugging.
    """
    async with conn.transaction():
        cur = await conn.execute(
            """
            UPDATE jobs
            SET state = %(new_state)s,
                failure_count = failure_count + %(failure_increment)s,
                run_at = CASE WHEN %(new_state)s = 'queued'
                         THEN now() + make_interval(secs => %(delay_seconds)s)
                         ELSE run_at END,
                worker_id = NULL,
                lease_expires_at = NULL,
                finished_at = CASE WHEN %(new_state)s = 'queued' THEN NULL ELSE now() END
            WHERE id = %(id)s
              AND state = 'running'
              AND worker_id = %(worker_id)s
              AND attempt = %(attempt)s
            """,
            {
                "id": job["id"],
                "worker_id": job["worker_id"],
                "attempt": job["attempt"],
                "new_state": new_state,
                "failure_increment": failure_increment,
                "delay_seconds": delay_seconds,
            },
        )
        if cur.rowcount == 0:
            await conn.execute(
                """
                UPDATE attempts SET late_status_code = %(status_code)s
                WHERE job_id = %(id)s AND attempt = %(attempt)s
                """,
                {
                    "id": job["id"],
                    "attempt": job["attempt"],
                    "status_code": result.status_code,
                },
            )
            return False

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
    return True


async def pick_expired(conn):
    """Lock and return one job whose worker let its lease expire, or None.

    Call this inside a transaction, and finish the job in that same transaction. SKIP
    LOCKED lets several reapers run at once without recovering the same job twice.
    """
    cur = await conn.execute(
        """
        SELECT * FROM jobs
        WHERE state = 'running' AND lease_expires_at < now()
        ORDER BY lease_expires_at
        LIMIT 1
        FOR UPDATE SKIP LOCKED
        """
    )
    return await cur.fetchone()
