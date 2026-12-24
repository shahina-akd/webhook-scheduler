# Roadmap

**Current stage: none.** All seven stages are finished.

Each stage ends with a working system. Finish and verify one before starting the next.
`DESIGN.md` describes the end state, so take only what the current stage lists.

| Stage | Adds | The system can now |
|---|---|---|
| 1 | Skeleton | Deliver one webhook, end to end |
| 2 | Many workers, idempotency | Run jobs in parallel without double claims |
| 3 | Retries, attempt history | Survive a flaky receiver |
| 4 | Leases, reaper | Survive worker crashes (**resume-ready**) |
| 5 | Endpoints, fairness | Stop one slow customer from starving others |
| 6 | Circuit breaker | Handle an endpoint that is down for days |
| 7 | Chaos test, benchmark | Prove it, with numbers |

---

## Stage 1: Skeleton

**Goal:** the smallest version that really delivers a webhook.

**Schema:** one table.

```sql
CREATE TABLE jobs (
  id          uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  url         text NOT NULL,
  payload     jsonb NOT NULL,
  state       text NOT NULL DEFAULT 'queued'
              CHECK (state IN ('queued','running','succeeded','dead')),
  status_code int,
  error       text,
  created_at  timestamptz NOT NULL DEFAULT now(),
  finished_at timestamptz
);
```

**Build:**
- [x] `docker-compose.yml` with Postgres, and a small migration runner
- [x] `POST /jobs` with `{url, payload}` returns `202` and the job
- [x] `GET /jobs/{id}` returns the job, or `404`
- [x] One worker that handles one job at a time and polls every second when idle
- [x] 2xx becomes `succeeded`. Anything else becomes `dead`, with the error saved
- [x] 10-second limit on the whole request
- [x] `tools/receiver.py` logs every event ID it receives

**Leave out:** retries, multiple workers, idempotency keys, leases, endpoints.

**Known gap:** if the worker dies mid-job, that job stays `running` forever. Stage 4
fixes this. Do not patch it early.

**Done when:**
- [x] A submitted job reaches the receiver and shows `succeeded`
- [x] A job sent to a closed port shows `dead` with a useful error
- [x] The worker keeps running after a failed job

---

## Stage 2: Many workers and safe submission

**Goal:** run many workers with no job claimed twice.

**Schema:** add `idempotency_key` (unique) and `request_hash`.

**Build:**
- [x] Claim with `FOR UPDATE SKIP LOCKED`
- [x] Each worker process runs several slots (default 10) as `asyncio` tasks
- [x] `Idempotency-Key` header with the rules in DESIGN.md section 4
- [x] Graceful shutdown: on `SIGTERM`, stop claiming, finish current jobs, exit

**Done when:**
- [x] 4 worker processes finish 1,000 jobs and the receiver sees each event ID once
- [x] 20 simultaneous submissions with the same key create one job
- [x] The same key with a different body returns `409`
- [x] `SIGTERM` during a delivery loses nothing

---

## Stage 3: Retries and attempt history

**Goal:** handle failure based on what is actually known about the outcome.

**Schema:** add `run_at`, `attempt`, `failure_count`, `max_failures`, `on_unknown`, and
`worker_id` to `jobs`. Add the `unknown` state. Create `attempts`, and move
`status_code` and `error` there.

**Build:**
- [x] Classify results using the table in DESIGN.md section 6
- [x] Exponential backoff with jitter, respecting `Retry-After` on 429
- [x] `on_unknown` policy for timeouts
- [x] `GET /jobs/{id}` includes the attempt history
- [x] The receiver can be told to fail, stall, or refuse connections

**Done when:**
- [x] A receiver that returns 500 twice, then 200, ends in `succeeded` with 3 attempts
- [x] A job that always fails becomes `dead` after `max_failures`
- [x] A timeout with `stop` becomes `unknown` and is not sent again
- [x] A timeout with `retry` is sent again with the same event ID

---

## Stage 4: Crash recovery

**Goal:** killing a worker never loses a job. This is the heart of the project.

**Schema:** add `lease_expires_at` to `jobs` and `late_status_code` to `attempts`.

**Build:**
- [x] A 30-second lease, set on claim
- [x] The ownership check on every result (DESIGN.md section 7)
- [x] A reaper loop in every worker process (DESIGN.md section 8)
- [x] Late results are logged but never change the job
- [x] A first version of `tools/chaos.py` that kills and restarts workers

**Done when:**
- [x] `SIGKILL` during a delivery: the job recovers within about 35 seconds
- [x] `SIGSTOP` for 40 seconds, then `SIGCONT`: the old worker's result is rejected
- [x] 1,000 jobs with random kills all reach a final state
- [x] Removing the ownership check makes a test fail

**Put the project on your resume now.** Everything after this makes it stronger.

---

## Stage 5: Endpoints and fairness

**Goal:** one slow customer cannot starve the others.

**Schema:** create `endpoints` with the fairness columns. Replace `jobs.url` with
`jobs.endpoint_id`.

**Build:**
- [x] `POST /endpoints`, and jobs that refer to an endpoint
- [x] The two-step claim: pick an endpoint, then its oldest due job
- [x] The `in_flight` cap and least-recently-served order
- [x] HMAC signature on each request

**Done when:**
- [x] With 5,000 jobs queued for a 10-second endpoint, a fast endpoint's new jobs still
      start promptly. Record the before and after numbers.
      (Recorded in `BENCHMARKS.md`.)
- [x] `in_flight` never exceeds its cap and ends at 0, including after crashes

---

## Stage 6: Circuit breaker

**Goal:** stop hammering an endpoint that is down, and keep its jobs.

**Schema:** add `health`, `failure_streak`, and `next_test_at` to `endpoints`, and
`is_test` to `attempts`.

**Build:**
- [x] The healthy, paused, and testing states (DESIGN.md section 9)
- [x] Test sends do not count toward a job's retry limit
- [x] Queued jobs older than 3 days become `dead`

**Done when:**
- [x] A dead endpoint gets paused, and then receives only occasional test sends
- [x] When it comes back, its preserved jobs are delivered without going over the cap
- [x] A worker killed during a test send does not leave the endpoint stuck in `testing`

---

## Stage 7: Proof

**Goal:** evidence that a stranger can check.

**Build:**
- [x] The full chaos test and every invariant in TESTING.md
- [x] A benchmark: throughput, p50 and p99 queue delay, recovery time
- [x] Prometheus metrics
- [x] A README with a diagram, tradeoffs, results, and one bug the tests caught

**Done when:**
- [x] A 10,000-job chaos run passes every invariant, three times in a row
- [x] Someone else can clone the repo and reproduce the results from the README

---

## Later, pick at most one

- `LISTEN/NOTIFY` to cut pickup delay, with polling kept as the fallback
- Recurring cron jobs that fire once even with several schedulers
- Cancelling queued jobs, and manually replaying `dead` or `unknown` ones
- Heartbeats that extend leases, for jobs longer than 30 seconds