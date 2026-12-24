"""The control room's own HTTP routes. Separate from the scheduler's API.

Any website open in the same browser can send requests to a local port. Two checks keep
them out:

- The Host header must be ours. This stops a site that points its own domain name at
  127.0.0.1 to look like the same origin.
- Every control needs a custom header. A browser only lets another site send one if we
  allow it through CORS, and we never do.
"""

from pathlib import Path
from typing import Annotated

from fastapi import APIRouter, Depends, FastAPI, Header, HTTPException
from fastapi.staticfiles import StaticFiles
from starlette.middleware.trustedhost import TrustedHostMiddleware

STATIC_DIR = Path(__file__).parent / "static"


def require_header(x_control_room: Annotated[str | None, Header()] = None):
    if x_control_room != "1":
        raise HTTPException(403, "missing header X-Control-Room: 1")


def create_app(stats, supervisor):
    app = FastAPI(title="Control room")
    app.add_middleware(TrustedHostMiddleware, allowed_hosts=["127.0.0.1", "localhost"])
    # Every route that changes something belongs here, so none can miss the check.
    controls = APIRouter(prefix="/control", dependencies=[Depends(require_header)])

    @app.get("/stats")
    def read_stats():  # not async, so FastAPI runs its blocking queries in a thread
        return stats.read()

    @controls.post("/workers/{n}/kill", status_code=204)
    def kill_worker(n: int):
        if not 1 <= n <= len(supervisor.workers):
            raise HTTPException(404, "no such worker")
        if not supervisor.kill(n):
            raise HTTPException(409, "this worker is already dead")

    app.include_router(controls)
    # Last, because it matches every path that is left.
    app.mount("/", StaticFiles(directory=STATIC_DIR, html=True))
    return app
