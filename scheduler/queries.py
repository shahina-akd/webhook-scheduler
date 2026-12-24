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


async def create_job(conn, url, payload):
    cur = await conn.execute(
        "INSERT INTO jobs (url, payload) VALUES (%(url)s, %(payload)s) RETURNING *",
        {"url": url, "payload": Jsonb(payload)},
    )
    return await cur.fetchone()


async def get_job(conn, job_id):
    cur = await conn.execute("SELECT * FROM jobs WHERE id = %(id)s", {"id": job_id})
    return await cur.fetchone()


async def claim_job(conn):
    """Mark the oldest queued job as running and return it, or None if there is none.

    Safe for one worker only. Stage 2 adds the locking that several workers need.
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
