"""Settings. Each can be overridden by an environment variable of the same name."""

import os

DATABASE_URL = os.environ.get(
    "DATABASE_URL", "postgresql://scheduler:scheduler@localhost:5432/scheduler"
)

# Limit on one whole webhook request, from connecting to reading the response.
REQUEST_TIMEOUT_SECONDS = float(os.environ.get("REQUEST_TIMEOUT_SECONDS", "10"))

# How long the worker waits before looking again when there is no work.
POLL_INTERVAL_SECONDS = float(os.environ.get("POLL_INTERVAL_SECONDS", "1"))
