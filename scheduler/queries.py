"""All SQL lives here.

Connections are in autocommit mode, so each statement is its own transaction unless it
is inside `conn.transaction()`. Either way, everything has committed by the time a
function returns.
"""

import psycopg
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb
from psycopg_pool import AsyncConnectionPool

from scheduler import config


def connection_settings(name):
    idle_ms = int(config.IDLE_TRANSACTION_TIMEOUT_SECONDS * 1000)
    return {
        "autocommit": True,
        "row_factory": dict_row,
        "application_name": name,  # shown in pg_stat_activity
        "options": f"-c idle_in_transaction_session_timeout={idle_ms}",
    }


async def connect():
    """One connection, for a worker slot or reaper to keep."""
    return await psycopg.AsyncConnection.connect(
        config.DATABASE_URL, **connection_settings("worker")
    )


def create_pool():
    """Connections that are reused. The caller opens and closes the pool."""
    return AsyncConnectionPool(
        config.DATABASE_URL,
        kwargs=connection_settings("api"),
        min_size=1,
        max_size=config.API_POOL_SIZE,
        open=False,
        # Replace connections that died, for example because Postgres restarted.
        check=AsyncConnectionPool.check_connection,
    )


async def create_endpoint(conn, url, secret):
    cur = await conn.execute(
        """
        INSERT INTO endpoints (url, secret) VALUES (%(url)s, %(secret)s)
        RETURNING id, url, max_in_flight
        """,
        {"url": url, "secret": secret},
    )
    return await cur.fetchone()


async def create_job(conn, endpoint_id, payload, on_unknown, key, request_hash):
    """Insert a job, or find the one that already has this key.

    Returns (job, created). Inserting first lets the unique constraint decide between
    simultaneous requests. Checking first would let two of them both see "no such key".
    """
    cur = await conn.execute(
        """
        INSERT INTO jobs (endpoint_id, payload, on_unknown, idempotency_key, request_hash)
        VALUES (%(endpoint_id)s, %(payload)s, %(on_unknown)s, %(key)s, %(hash)s)
        ON CONFLICT (idempotency_key) DO NOTHING
        RETURNING *
        """,
        {
            "endpoint_id": endpoint_id,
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
        SELECT attempt, worker_id, started_at, finished_at, is_test, outcome, status_code,
               error, late_status_code
        FROM attempts
        WHERE job_id = %(id)s
        ORDER BY attempt
        """,
        {"id": job_id},
    )
    return await cur.fetchall()


async def claim_job(conn, worker_id):
    """Claim a job and record that an attempt started.

    Returns the job with its endpoint's url and secret, and whether this is a test send to
    a paused endpoint. Returns None if there is nothing to do.
    """
    while True:
        async with conn.transaction():
            endpoint = await pick_endpoint(conn)
            if endpoint is None:
                return None
            job = await take_job(conn, endpoint, worker_id)
            if job is None:
                continue  # another worker took its last due job just before we locked it

            await conn.execute(
                """
                UPDATE endpoints
                SET in_flight = in_flight + 1,
                    last_claimed_at = now(),
                    health = CASE WHEN %(is_test)s THEN 'testing' ELSE health END
                WHERE id = %(id)s
                """,
                {"id": endpoint["id"], "is_test": endpoint["is_test"]},
            )
            await conn.execute(
                """
                INSERT INTO attempts (job_id, attempt, worker_id, is_test)
                VALUES (%(id)s, %(attempt)s, %(worker_id)s, %(is_test)s)
                """,
                {
                    "id": job["id"],
                    "attempt": job["attempt"],
                    "worker_id": worker_id,
                    "is_test": endpoint["is_test"],
                },
            )
            return job | {key: endpoint[key] for key in ("url", "secret", "is_test")}


async def pick_endpoint(conn):
    """Lock the endpoint that was served least recently, has work due, and is under its cap.

    A paused endpoint only qualifies when its next test is due. Claiming then moves it to
    `testing`, which never qualifies, so only one test runs at a time.

    The lock makes checking the cap and raising in_flight one step. SKIP LOCKED moves on
    to another endpoint instead of waiting. NO KEY leaves room for the lock that
    inserting a job takes on its endpoint, so submitting never waits for claiming.
    """
    cur = await conn.execute(
        """
        SELECT e.id, e.url, e.secret, (e.health = 'paused') AS is_test
        FROM endpoints e
        WHERE e.in_flight < e.max_in_flight
          AND (e.health = 'healthy'
               OR (e.health = 'paused' AND e.next_test_at <= now()))
          AND EXISTS (SELECT 1 FROM jobs j
                      WHERE j.endpoint_id = e.id
                        AND j.state = 'queued' AND j.run_at <= now())
        ORDER BY e.last_claimed_at NULLS FIRST
        LIMIT 1
        FOR NO KEY UPDATE OF e SKIP LOCKED
        """
    )
    return await cur.fetchone()


async def take_job(conn, endpoint, worker_id):
    """Take the endpoint's job that has been due the longest.

    A test is likely to fail, so it prefers a job with policy `retry`. A `stop` job could
    end as `unknown`.

    Finishing a job locks the job and then its endpoint, the opposite order from
    claiming. SKIP LOCKED is what prevents a deadlock: we never wait for a job here.
    """
    cur = await conn.execute(
        """
        UPDATE jobs
        SET state = 'running',
            attempt = attempt + 1,
            worker_id = %(worker_id)s,
            lease_expires_at = now() + make_interval(secs => %(lease_seconds)s)
        WHERE id = (
          SELECT id FROM jobs
          WHERE endpoint_id = %(endpoint_id)s
            AND state = 'queued' AND run_at <= now()
          ORDER BY (%(is_test)s AND on_unknown = 'stop'), run_at
          LIMIT 1
          FOR UPDATE SKIP LOCKED
        )
        RETURNING *
        """,
        {
            "endpoint_id": endpoint["id"],
            "is_test": endpoint["is_test"],
            "worker_id": worker_id,
            "lease_seconds": config.LEASE_SECONDS,
        },
    )
    return await cur.fetchone()


async def finish_job(conn, job, result, new_state, failure_increment, delay_seconds):
    """Record how the attempt went and what happens to the job, in one transaction.

    Returns False if this attempt no longer owns the job. That happens when a worker
    froze for so long that its lease expired and the reaper took the job away. Then the
    job and its endpoint are left alone, and only the late status is saved, for debugging.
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

        # We moved the job out of `running`, so we give its place at the endpoint back.
        await release_endpoint(conn, job["endpoint_id"], result.endpoint_looks)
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


async def release_endpoint(conn, endpoint_id, looks):
    """Give back one place at the endpoint, and update its health from what we learned."""
    if looks == "up":
        changes = """
            health = 'healthy', failure_streak = 0, next_test_at = NULL
        """
    elif looks == "down":
        # Every expression sees the row as it was before this update. A late "down" from
        # before the pause does not postpone a test that is already planned.
        changes = """
            failure_streak = failure_streak + 1,
            next_test_at = CASE
              WHEN health = 'testing'
                OR (health = 'healthy' AND failure_streak + 1 >= %(threshold)s)
              THEN now() + make_interval(secs => %(test_interval)s)
              ELSE next_test_at END,
            health = CASE
              WHEN health = 'testing' OR failure_streak + 1 >= %(threshold)s
              THEN 'paused' ELSE health END
        """
    else:
        # The worker crashed. If this was the test, plan another one right away, or the
        # endpoint would stay in `testing` forever.
        changes = """
            next_test_at = CASE WHEN health = 'testing' THEN now() ELSE next_test_at END,
            health = CASE WHEN health = 'testing' THEN 'paused' ELSE health END
        """
    await conn.execute(
        f"UPDATE endpoints SET in_flight = in_flight - 1, {changes} WHERE id = %(id)s",
        {
            "id": endpoint_id,
            "threshold": config.PAUSE_AFTER_FAILURES,
            "test_interval": config.TEST_INTERVAL_SECONDS,
        },
    )


async def expire_old_jobs(conn):
    """Give up on jobs that have been queued for too long. Returns how many."""
    cur = await conn.execute(
        """
        UPDATE jobs SET state = 'dead', finished_at = now()
        WHERE id IN (
          SELECT id FROM jobs
          WHERE state = 'queued'
            AND created_at < now() - make_interval(secs => %(expiry_seconds)s)
          LIMIT 500
          FOR UPDATE SKIP LOCKED
        )
        """,
        {"expiry_seconds": config.JOB_EXPIRY_SECONDS},
    )
    return cur.rowcount


async def pick_expired(conn):
    """Lock and return one job whose worker let its lease expire, or None.

    Call this inside a transaction, and finish the job in that same transaction. SKIP
    LOCKED lets several reapers run at once without recovering the same job twice.
    """
    cur = await conn.execute(
        """
        SELECT j.*, a.is_test
        FROM jobs j
        JOIN attempts a ON a.job_id = j.id AND a.attempt = j.attempt
        WHERE j.state = 'running' AND j.lease_expires_at < now()
        ORDER BY j.lease_expires_at
        LIMIT 1
        FOR UPDATE OF j SKIP LOCKED
        """
    )
    return await cur.fetchone()


async def get_metrics(conn):
    """Every metric in one query, so all the numbers come from the same moment.

    The lists of values make a state with no rows show up as 0 instead of going missing.
    """
    cur = await conn.execute(
        """
        SELECT 'webhook_jobs' AS metric, 'state' AS label, v AS label_value,
               count(j.id)::float8 AS value
        FROM unnest(ARRAY['queued','running','succeeded','dead','unknown']) v
        LEFT JOIN jobs j ON j.state = v
        GROUP BY v
        UNION ALL
        SELECT 'webhook_attempts_total', 'outcome', v, count(a.job_id)
        FROM unnest(ARRAY['succeeded','failed','unknown']) v
        LEFT JOIN attempts a ON a.outcome = v
        GROUP BY v
        UNION ALL
        SELECT 'webhook_endpoints', 'health', v, count(e.id)
        FROM unnest(ARRAY['healthy','paused','testing']) v
        LEFT JOIN endpoints e ON e.health = v
        GROUP BY v
        UNION ALL
        SELECT 'webhook_in_flight', NULL, NULL, coalesce(sum(in_flight), 0)
        FROM endpoints
        UNION ALL
        SELECT 'webhook_oldest_due_job_seconds', NULL, NULL,
               coalesce(extract(epoch FROM now() - min(j.run_at)), 0)
        FROM jobs j JOIN endpoints e ON e.id = j.endpoint_id
        WHERE j.state = 'queued' AND j.run_at <= now() AND e.health = 'healthy'
        """
    )
    return await cur.fetchall()
