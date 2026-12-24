"""Starts the whole system with demo settings, and shows it on a local page.

Run with: python -m tools.control_room
Stop with Ctrl-C, which also stops every process it started.

Uses its own database, scheduler_demo, which is recreated on every start.
"""

import signal
import sys
import tempfile
from pathlib import Path

import uvicorn

from tools.control_room.load import Load
from tools.control_room.server import create_app
from tools.control_room.stats import Stats
from tools.control_room.supervisor import Supervisor
from tools.harness import accepts_connections, running_system

PORT = 8100
DATABASE = "scheduler_demo"
LEASE_SECONDS = 8

# Short enough to watch a recovery. The normal values are in scheduler/config.py.
SETTINGS = {
    "REQUEST_TIMEOUT_SECONDS": "4",
    "CONNECT_TIMEOUT_SECONDS": "1",  # must be below the request limit
    "LEASE_SECONDS": str(LEASE_SECONDS),
    "REAPER_INTERVAL_SECONDS": "1",
    "TEST_INTERVAL_SECONDS": "10",  # must be longer than the lease
    "IDLE_TRANSACTION_TIMEOUT_SECONDS": "4",
    "WORKER_SLOTS": "2",
}
WORKERS = 3
RESTART_DELAY_SECONDS = 5  # time to see that a worker is gone
CAP_PER_ENDPOINT = 3  # so one endpoint cannot fill all 6 slots
JOBS_PER_SECOND = 2
ENDPOINTS = ["orders", "billing", "shipping"]


def main():
    if accepts_connections(PORT):
        # A second control room would drop the database under the first one.
        sys.exit(f"port {PORT} is in use. Is the control room already running?")
    # By default these end Python on the spot, and the processes we started would live on.
    for sig in (signal.SIGTERM, signal.SIGHUP):
        signal.signal(sig, lambda *_: sys.exit())

    logs = Path(tempfile.mkdtemp(prefix="control-room-"))
    print(f"starting, logs in {logs}", flush=True)
    # The processes write to a file, not a pipe. A full pipe would block them.
    with (
        open(logs / "processes.log", "w") as output,
        running_system(DATABASE, logs / "receiver.log", SETTINGS, output) as system,
    ):
        urls = {name: f"{system.webhook_url}?customer={name}" for name in ENDPOINTS}
        names = {system.endpoint_id(url): name for name, url in urls.items()}
        # The API has no way to set the cap.
        system.db.execute("UPDATE endpoints SET max_in_flight = %s", [CAP_PER_ENDPOINT])

        supervisor = Supervisor(system, WORKERS, RESTART_DELAY_SECONDS)
        load = Load(system, list(urls.values()), JOBS_PER_SECOND)
        app = create_app(Stats(system, supervisor, load, names, LEASE_SECONDS), supervisor)
        try:
            supervisor.start()
            load.start()
            print(f"control room on http://127.0.0.1:{PORT}", flush=True)
            uvicorn.run(app, host="127.0.0.1", port=PORT, log_level="warning")
        finally:
            supervisor.stop()
            load.stop()


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        pass
