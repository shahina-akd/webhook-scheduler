# Webhook Scheduler

A reliable webhook delivery service, built on Postgres and nothing else. Clients submit
jobs over HTTP, and a pool of workers delivers them, surviving worker crashes, slow
receivers, and receivers that are down for days.

**The promise:** once a job is accepted, it is never silently lost. Every job ends in a
visible final state: `succeeded`, `dead`, or `unknown`.

```mermaid
%%{init: {"theme": "base", "themeVariables": {
  "darkMode": true, "background": "#101010",
  "primaryColor": "#191919", "primaryTextColor": "#efefef", "primaryBorderColor": "#9c9c9c",
  "textColor": "#efefef", "lineColor": "#9c9c9c", "edgeLabelBackground": "#101010",
  "clusterBkg": "#101010", "clusterBorder": "#383838"
}}}%%
flowchart LR
  subgraph panel[" "]
    direction LR
    client[Client] -->|POST /jobs| api[API]
    api --> pg[(Postgres)]
    pg <-->|claim, record| w1[Worker 1]
    pg <-->|claim, record| wn[Worker N]
    w1 -->|signed POST| e1[Customer endpoint A]
    wn -->|signed POST| e2[Customer endpoint B]
  end
```

The API only stores jobs. Workers claim them, send them, and record the result. They
coordinate through Postgres and never talk to each other. Every worker also runs a
reaper, which recovers jobs from workers that disappeared.

## What it handles

| Problem | Answer |
|---|---|
| Two workers want the same job | Row locks with `FOR UPDATE SKIP LOCKED` |
| The client submits twice | A required `Idempotency-Key`, enforced by a unique constraint |
| The receiver fails | Retries with exponential backoff and jitter |
| The request times out, so nobody knows whether it arrived | The client's choice per job: `retry` or `stop` |
| A worker crashes | A 30-second lease, after which another worker takes over |
| A frozen worker wakes up and reports late | An ownership check rejects its result |
| One slow customer has thousands of jobs | A cap per endpoint, and endpoints take turns |
| A receiver is down for days | A circuit breaker pauses it, keeps its jobs, and tests it now and then |

## Watch it recover

![The control room. A worker is killed in the middle of a delivery. Its lease runs out, and
another worker delivers the job.](docs/control-room-dark.gif)

Killing a worker mid-delivery. Its job is recovered by another worker after the lease
expires. The leases are shortened to 8 seconds for the demo.

The control room is a local page where you break the system and watch it recover. You need
Python 3.12 or newer and Docker, with ports 5432 and 8100 free.

```
python3.12 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
docker compose up -d --wait postgres
python -m tools.control_room
```

Open `http://127.0.0.1:8100`. The command starts everything itself, in its own database, and
`Ctrl+C` stops it all. Some things to try:

- **Kill** a worker that has a job. Another worker takes the job over when its lease ends.
- **Freeze** one instead. It wakes up after losing its job, and its late result is rejected.
- Set an endpoint to **500s**. It is paused after 5 failures. Set it back to **OK**, and
  its waiting jobs go out.
- Set an endpoint to **Slow** and send it 200 jobs. The others keep moving.

Nothing on the page is simulated. The workers are real processes, and "Lost" compares the
accepted jobs with Postgres and with the receiver's own log.

## Try the API

This runs the parts by hand, with the normal settings. Ports 5432, 8000, and 9000 must be
free.

```
python3.12 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
docker compose up -d --wait postgres
python -m scheduler.migrate
```

Start these in three terminals, each with the virtual environment active:

```
uvicorn scheduler.api:app
python -m scheduler.worker
python -m tools.receiver
```

Register an endpoint. On a new database its `id` is 1.

```
curl localhost:8000/endpoints -H 'Content-Type: application/json' \
  -d '{"url": "http://127.0.0.1:9000/webhook", "secret": "my secret"}'
```

Submit a job:

```
curl localhost:8000/jobs -H 'Content-Type: application/json' -H 'Idempotency-Key: order-42' \
  -d '{"endpoint_id": 1, "payload": {"order": 42}, "on_unknown": "retry"}'
```

The receiver prints what arrived. To see the job and its attempts, use the `id` from the
response:

```
curl localhost:8000/jobs/<id>
```

To see retries, register `http://127.0.0.1:9000/webhook?status=500&times=2`, which fails
twice for each event and then succeeds. The top of `tools/receiver.py` lists more ways to
cause trouble. Metrics for Prometheus are at `localhost:8000/metrics`, and interactive API
docs are at `localhost:8000/docs`.

## Results

Measured on an Apple M2 laptop with 8 GB of memory, with everything on the same machine.
[docs/BENCHMARKS.md](docs/BENCHMARKS.md) has every run, the method, and the settings.

| | Result |
|---|---|
| Chaos test: 10,000 jobs, over 350 worker kills and freezes per run | Every invariant held, three runs in a row |
| Throughput: 4 workers, receiver answers in 50 ms | 570 jobs/s |
| Queue delay at 50 jobs/s | p50 7 ms, p99 52 ms |
| From `SIGKILL` to the job's next attempt | 30.7 s |
| A fast customer's median wait behind a slow one with 5,000 jobs | 0.04 s. Before fairness was added, none of its jobs started while we watched |

## Tradeoffs

- **Delivery can repeat.** If a worker dies after sending, nobody can tell whether the
  webhook arrived. With `on_unknown: retry` it is sent again, so receivers must ignore
  event IDs they have already seen. With `stop` it is not, and the job ends as `unknown`.
- **Postgres instead of a message broker.** Job state and queue state change in one
  transaction, so they cannot disagree, and there is one system to run. The price is a
  lower throughput ceiling and a single point of failure.
- **Polling instead of notifications.** It adds a short delay when idle, but a retry that
  becomes due triggers no notification, so polling is needed anyway.
- **Recovery takes about 30 seconds.** A frozen worker looks the same as a dead one, so
  the only safe signal is a lease running out.
- **No ordering.** Strict order would let one failing event block everything behind it.
- **Not ready for the public internet.** There is no authentication, and endpoint URLs can
  point at internal addresses.

## A bug that testing caught

The API used to open a new database connection for every request, and every test passed.
Then the fairness measurement submitted 15,000 jobs in a short time. The API began to
return 500s, and connections to Postgres were refused, although Postgres was healthy.

Closed connections keep their local port reserved for a while. Over 8,000 of them had
piled up, and the machine ran out of ports. The fix was a connection pool of 10. The same
15,000 submissions then all succeeded.

## Tests

```
pytest                    # about a minute
python -m tools.chaos     # about a minute
```

Tests run the real API, workers, and receiver as separate processes against a real
Postgres. They use their own databases. Where it matters, they compare our database with
the receiver's own log, because a system should not grade itself.

The chaos test kills workers with `SIGKILL` and freezes them with `SIGSTOP` for longer
than their lease, while the receiver stalls, fails, and drops connections. Then it checks
eight invariants, listed in [docs/TESTING.md](docs/TESTING.md).

## Read more

- [docs/DESIGN.md](docs/DESIGN.md): the schema, every query, and how recovery works
- [docs/DECISIONS.md](docs/DECISIONS.md): why it is built this way, and what each choice costs
- [docs/BENCHMARKS.md](docs/BENCHMARKS.md): all measurements and how to repeat them
