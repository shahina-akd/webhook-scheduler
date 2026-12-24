"""The control room's own HTTP routes. Separate from the scheduler's API."""

from fastapi import FastAPI


def create_app(stats):
    app = FastAPI(title="Control room")

    @app.get("/stats")
    def read_stats():  # not async, so FastAPI runs its blocking queries in a thread
        return stats.read()

    return app
