# Webhook Scheduler

A reliable webhook delivery service. Clients submit jobs over HTTP, and a pool of
workers delivers them, surviving worker crashes, slow endpoints, and dead endpoints.

**Core promise:** once a job is accepted, it is never silently lost. Every accepted
job ends in a visible final state: `succeeded`, `dead`, or `unknown`.

This is a portfolio project for backend roles. The owner must be able to explain
every part of it in an interview, so clarity beats cleverness.

## Read before working

| File | Read it when |
|---|---|
| `docs/ROADMAP.md` | Always, first. It says which stage is current and what is in scope. |
| `docs/DESIGN.md` | Before touching the schema, claiming, delivery, or recovery. |
| `docs/DECISIONS.md` | Before proposing a different approach. |
| `docs/TESTING.md` | Before writing tests or claiming that something works. |

`DESIGN.md` describes the **finished** system. `ROADMAP.md` says how much of it exists
now. Never build ahead of the current stage.

## Stack

- Python 3.12+, `asyncio`
- FastAPI and Pydantic for the API
- Postgres 16+ through `psycopg` 3 (async), with handwritten SQL, and `psycopg_pool` in
  the API
- `httpx` for sending webhooks
- pytest, Docker Compose

Do not add an ORM, Celery, RQ, Redis, or a message broker. They would hide or replace
the parts this project exists to demonstrate. Ask before adding any other dependency.

## Layout

Stage 1 creates this. Add modules only when a stage needs them.

```
scheduler/
  api.py         HTTP endpoints
  worker.py      claim -> deliver -> record loop
  delivery.py    sends the HTTP request and classifies the result
  queries.py     all SQL lives here
  metrics.py     writes the Prometheus text format
  config.py      timeouts, limits, intervals
  migrate.py     applies migrations/*.sql in order
migrations/      001_....sql, 002_....sql
tools/           receiver.py (test receiver), chaos.py (kills and freezes workers),
                 fairness.py (measures a slow customer's effect on a fast one),
                 benchmark.py (throughput, queue delay, recovery time),
                 harness.py (starts the whole system for the tests and the other tools),
                 control_room/ (a local demo, planned in docs/UI_PLAN.md)
tests/
docs/
```

## Commands

Update this section if they change.

```
python3.12 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
docker compose up -d --wait postgres
python -m scheduler.migrate
uvicorn scheduler.api:app --reload
python -m scheduler.worker
python -m tools.receiver
pytest
python -m tools.chaos            # about a minute, uses its own database
python -m tools.benchmark        # several minutes, needs a quiet machine
python -m tools.fairness
python -m tools.control_room     # runs until Ctrl-C, uses its own database
```

## Rules that must not be broken

Each applies from the stage that introduces it.

1. **Never hold a database transaction open during an HTTP request.** Claim, commit,
   send, then record in a new transaction. (Stage 1)
2. **All times come from Postgres** (`now()`), never from a worker's clock. (Stage 1)
3. **Claim with `SKIP LOCKED`.** Never select a job and update it later without a
   lock. (Stage 2)
4. **An unknown outcome is not a failure.** Timeouts and crashes follow the job's
   `on_unknown` policy. (Stage 3)
5. **Only the owner can record a result.** The update must match `state = 'running'`,
   `worker_id`, and `attempt`. If it matches zero rows, change nothing else on the job
   or its endpoint. (Stage 4)
6. **Whoever moves a job out of `running` subtracts from `in_flight`,** exactly once,
   in the same transaction. (Stage 5)
7. **Never describe delivery as "exactly once"** in code, docs, or the README.

## How to work here

- Work on one stage at a time. At the start, restate its goal and list the files you
  will change.
- Prefer the simplest code that meets the stage's "done when" list. No abstractions
  for later stages.
- Test against a real Postgres. Do not mock the database, because locking behavior is
  the thing being tested.
- Never edit an applied migration. Add a new one.
- A stage is finished only when its checks pass and you have shown the output. Then
  tick its boxes and update "Current stage" in `docs/ROADMAP.md`.
- Stop at the end of each stage. Explain the key logic in plain words, then ask the
  owner two or three questions an interviewer might ask about it. Wait for the go-ahead
  before starting the next stage.
- If the design turns out to be wrong, say so. Update `DESIGN.md` and add an entry to
  `DECISIONS.md` in the same change.
- Never invent benchmark numbers. Report only what was measured, and how.