"""The control room's own HTTP routes. Separate from the scheduler's API.

Any website open in the same browser can send requests to a local port. Two checks keep
them out:

- The Host header must be ours. This stops a site that points its own domain name at
  127.0.0.1 to look like the same origin.
- Every control needs a custom header. A browser only lets another site send one if we
  allow it through CORS, and we never do.
"""

from pathlib import Path
from typing import Annotated, Literal
from uuid import UUID

from fastapi import APIRouter, Depends, FastAPI, Header, HTTPException
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field
from starlette.middleware.trustedhost import TrustedHostMiddleware

from tools.control_room.room import BEHAVIORS, WrongDatabase

STATIC_DIR = Path(__file__).parent / "static"


def require_header(x_control_room: Annotated[str | None, Header()] = None):
    if x_control_room != "1":
        raise HTTPException(403, "missing header X-Control-Room: 1")


class NewBehavior(BaseModel):
    behavior: Literal[*BEHAVIORS]


class NewLoad(BaseModel):
    jobs_per_second: int = Field(ge=0, le=10)


class Burst(BaseModel):
    endpoint_id: int
    count: int = Field(ge=1, le=200)


def create_app(room):
    app = FastAPI(title="Control room")
    app.add_middleware(TrustedHostMiddleware, allowed_hosts=["127.0.0.1", "localhost"])
    # Every route that changes something belongs here, so none can miss the check.
    controls = APIRouter(prefix="/control", dependencies=[Depends(require_header)])

    @app.get("/stats")
    def read_stats():  # not async, so FastAPI runs its blocking queries in a thread
        return room.stats.read()

    @app.get("/jobs/{job_id}")
    def read_job(job_id: UUID):
        job = room.job(job_id)
        if job is None:
            raise HTTPException(404, "job not found")
        return job

    def check_worker(n):
        if not 1 <= n <= len(room.supervisor.workers):
            raise HTTPException(404, "no such worker")

    @controls.post("/workers/{n}/kill", status_code=204)
    def kill_worker(n: int):
        check_worker(n)
        if not room.supervisor.kill(n):
            raise HTTPException(409, "this worker is already dead")

    @controls.post("/workers/{n}/freeze", status_code=204)
    def freeze_worker(n: int):
        check_worker(n)
        if not room.supervisor.freeze(n):
            raise HTTPException(409, "this worker is dead or already frozen")

    def check_endpoint(endpoint_id):
        if endpoint_id not in room.urls:
            raise HTTPException(404, "no such endpoint")

    @controls.post("/endpoints/{endpoint_id}/behavior", status_code=204)
    def set_behavior(endpoint_id: int, new: NewBehavior):
        check_endpoint(endpoint_id)
        room.set_behavior(endpoint_id, new.behavior)

    @controls.post("/load", status_code=204)
    def set_load(new: NewLoad):
        room.load.jobs_per_second = new.jobs_per_second

    @controls.post("/burst")
    def send_burst(burst: Burst):
        check_endpoint(burst.endpoint_id)
        return {"accepted": room.burst(burst.endpoint_id, burst.count)}

    @controls.post("/reset", status_code=204)
    def reset():
        try:
            room.reset()
        except WrongDatabase as exc:
            raise HTTPException(409, str(exc)) from exc

    app.include_router(controls)
    # Last, because it matches every path that is left.
    app.mount("/", StaticFiles(directory=STATIC_DIR, html=True))
    return app
