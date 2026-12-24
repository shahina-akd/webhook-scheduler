"""The control room's own HTTP routes. Separate from the scheduler's API."""

from pathlib import Path

from fastapi import FastAPI
from fastapi.staticfiles import StaticFiles

STATIC_DIR = Path(__file__).parent / "static"


def create_app(stats):
    app = FastAPI(title="Control room")

    @app.get("/stats")
    def read_stats():  # not async, so FastAPI runs its blocking queries in a thread
        return stats.read()

    # Last, because it matches every path that is left.
    app.mount("/", StaticFiles(directory=STATIC_DIR, html=True))

    return app
