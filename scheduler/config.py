"""Settings. Each can be overridden by an environment variable of the same name."""

import os
import socket

DATABASE_URL = os.environ.get(
    "DATABASE_URL", "postgresql://scheduler:scheduler@localhost:5432/scheduler"
)

# The most database connections the API holds at once. Workers do not use the pool: each
# slot keeps one connection of its own.
API_POOL_SIZE = int(os.environ.get("API_POOL_SIZE", "10"))

# Limit on one whole webhook request, from connecting to reading the response.
REQUEST_TIMEOUT_SECONDS = float(os.environ.get("REQUEST_TIMEOUT_SECONDS", "10"))

# Limit on connecting. Must be well below the limit above, or we could never tell "could
# not connect" (safe to retry) from "connected but got no answer" (unknown).
CONNECT_TIMEOUT_SECONDS = float(os.environ.get("CONNECT_TIMEOUT_SECONDS", "4"))

# How long a worker owns a job it claimed. Must be comfortably longer than the request
# limit, or healthy workers would lose jobs they are still sending.
LEASE_SECONDS = float(os.environ.get("LEASE_SECONDS", "30"))

# How often each worker looks for jobs whose lease has expired.
REAPER_INTERVAL_SECONDS = float(os.environ.get("REAPER_INTERVAL_SECONDS", "5"))

# Postgres ends a transaction that sits idle this long. Ours take milliseconds, so this
# only hits a worker that froze inside one, and frees the rows it had locked.
IDLE_TRANSACTION_TIMEOUT_SECONDS = float(os.environ.get("IDLE_TRANSACTION_TIMEOUT_SECONDS", "10"))

# The wait after a job's first failure. It doubles with each failure, up to the maximum.
BACKOFF_BASE_SECONDS = float(os.environ.get("BACKOFF_BASE_SECONDS", "5"))
BACKOFF_MAX_SECONDS = float(os.environ.get("BACKOFF_MAX_SECONDS", "3600"))

# A job still queued after this long becomes dead. Also the longest Retry-After we respect.
JOB_EXPIRY_SECONDS = float(os.environ.get("JOB_EXPIRY_SECONDS", 3 * 24 * 3600))

# Pause an endpoint after this many "down" results in a row.
PAUSE_AFTER_FAILURES = int(os.environ.get("PAUSE_AFTER_FAILURES", "5"))

# How long a paused endpoint is left alone between test sends. Must be longer than the
# lease, so every request from before the pause is settled when the first test goes out.
TEST_INTERVAL_SECONDS = float(os.environ.get("TEST_INTERVAL_SECONDS", "120"))

# The readable start of a worker's ID. The worker adds a random suffix to make it unique.
WORKER_LABEL = os.environ.get("WORKER_LABEL", socket.gethostname())

# How many jobs one worker process handles at the same time.
WORKER_SLOTS = int(os.environ.get("WORKER_SLOTS", "10"))

# Roughly how long a slot waits before looking again when there is no work.
POLL_INTERVAL_SECONDS = float(os.environ.get("POLL_INTERVAL_SECONDS", "1"))
