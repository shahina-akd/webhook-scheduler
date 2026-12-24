# Design

This describes the **finished** system. See `ROADMAP.md` for what exists today.

## 1. Architecture

```
client --> API --> Postgres <--> worker 1..N --> customer endpoints
                                 (each also runs a reaper loop)
```

- **API:** accepts jobs and reports on them. It never sends webhooks.
- **Postgres:** the only source of truth. Processes coordinate through it and never
  talk to each other.
- **Workers:** each process runs several slots. A slot claims a job, sends it, and
  records the result.
- **Reaper:** a loop inside every worker that recovers jobs whose worker disappeared.
  Several can run safely at once.

## 2. Job states

```
queued --claim--> running --2xx--------------------------> succeeded
  ^                  |
  +---retry----------+--rejected, or out of retries------> dead
                     +--outcome unknown, policy "stop"---> unknown
```

`succeeded`, `dead`, and `unknown` are final. A queued job also becomes `dead` after 3
days.

Two counters look similar but do different jobs:

- **`attempt`** goes up on every claim. With `worker_id`, it identifies the owner.
- **`failure_count`** goes up only on failures that count toward the retry limit.

## 3. Schema

```sql
-- name: schema
CREATE TABLE endpoints (
  id              bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  url             text NOT NULL,
  secret          text NOT NULL,
  health          text NOT NULL DEFAULT 'healthy'
                  CHECK (health IN ('healthy','paused','testing')),
  failure_streak  int NOT NULL DEFAULT 0,
  next_test_at    timestamptz,
  in_flight       int NOT NULL DEFAULT 0 CHECK (in_flight >= 0),
  max_in_flight   int NOT NULL DEFAULT 5 CHECK (max_in_flight > 0),
  last_claimed_at timestamptz
);

CREATE TABLE jobs (
  id               uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  endpoint_id      bigint NOT NULL REFERENCES endpoints,
  payload          jsonb NOT NULL,
  state            text NOT NULL DEFAULT 'queued'
                   CHECK (state IN ('queued','running','succeeded','dead','unknown')),
  on_unknown       text NOT NULL CHECK (on_unknown IN ('retry','stop')),
  idempotency_key  text NOT NULL UNIQUE,
  request_hash     text NOT NULL,
  run_at           timestamptz NOT NULL DEFAULT now(),
  attempt          int NOT NULL DEFAULT 0,
  failure_count    int NOT NULL DEFAULT 0,
  max_failures     int NOT NULL DEFAULT 8,
  worker_id        text,
  lease_expires_at timestamptz,
  created_at       timestamptz NOT NULL DEFAULT now(),
  finished_at      timestamptz
);

CREATE TABLE attempts (
  job_id           uuid NOT NULL REFERENCES jobs,
  attempt          int NOT NULL,
  worker_id        text NOT NULL,
  is_test          boolean NOT NULL DEFAULT false,
  started_at       timestamptz NOT NULL DEFAULT now(),
  finished_at      timestamptz,
  outcome          text CHECK (outcome IN ('succeeded','failed','unknown')),
  status_code      int,
  error            text,
  late_status_code int,
  PRIMARY KEY (job_id, attempt)
);

CREATE INDEX jobs_due ON jobs (endpoint_id, run_at) WHERE state = 'queued';
CREATE INDEX jobs_leases ON jobs (lease_expires_at) WHERE state = 'running';
```

`worker_id` must be unique per process start (`WORKER_LABEL`, by default the hostname, plus
a random suffix), so a restarted worker is never mistaken for its old self.

## 4. API

| Endpoint | Behavior |
|---|---|
| `POST /endpoints` | Register a URL and secret |
| `POST /jobs` | `{endpoint_id, payload, on_unknown}` plus an `Idempotency-Key` header |
| `GET /jobs/{id}` | The job and its attempt history |
| `GET /metrics` | Numbers for Prometheus, read from Postgres |

`on_unknown` is required, so the client makes the choice on purpose.

**Idempotency rules:**

| Request | Response |
|---|---|
| New key | `202`, create the job |
| Same key, same request | `200`, return the original job |
| Same key, different request | `409` |

`request_hash` is a SHA-256 of the endpoint, payload, and `on_unknown`, serialized as
JSON with sorted keys. Insert first, then compare. Checking before inserting would let
two simultaneous requests both pass.

```sql
-- name: submit_job
INSERT INTO jobs (endpoint_id, payload, on_unknown, idempotency_key, request_hash)
VALUES (%(endpoint_id)s, %(payload)s, %(on_unknown)s, %(key)s, %(hash)s)
ON CONFLICT (idempotency_key) DO NOTHING
RETURNING *;
```

No row back means the key exists: fetch that job in a second statement and compare
hashes. An `endpoint_id` that does not exist gets `422`.

## 5. Claiming a job

Everything here runs in **one short transaction** at the default isolation level
(`READ COMMITTED`).

**Step 1: pick an endpoint** that is under its cap and has work due, least recently
served first. A paused endpoint qualifies only when its test is due.

```sql
-- name: pick_endpoint
SELECT e.id, e.url, e.secret, (e.health = 'paused') AS is_test
FROM endpoints e
WHERE e.in_flight < e.max_in_flight
  AND (e.health = 'healthy'
       OR (e.health = 'paused' AND e.next_test_at <= now()))
  AND EXISTS (SELECT 1 FROM jobs j
              WHERE j.endpoint_id = e.id
                AND j.state = 'queued' AND j.run_at <= now())
ORDER BY e.last_claimed_at NULLS FIRST
LIMIT 1
FOR NO KEY UPDATE OF e SKIP LOCKED;
```

`FOR NO KEY UPDATE` rather than `FOR UPDATE`: inserting a job takes a foreign-key lock
on its endpoint, which `FOR UPDATE` conflicts with. Using it would make submissions and
claims get in each other's way.

**Step 2: take its oldest due job.** For a test send, prefer a job whose policy is
`retry`, so tests don't use up `stop` jobs.

```sql
-- name: take_job
UPDATE jobs
SET state = 'running',
    attempt = attempt + 1,
    worker_id = %(worker_id)s,
    lease_expires_at = now() + make_interval(secs => %(lease_seconds)s)
WHERE id = (
  SELECT id FROM jobs
  WHERE endpoint_id = %(endpoint_id)s
    AND state = 'queued' AND run_at <= now()
  ORDER BY (%(is_test)s::boolean AND on_unknown = 'stop'), run_at
  LIMIT 1
  FOR UPDATE SKIP LOCKED
)
RETURNING *;
```

If this returns nothing, another worker took the last one. Roll back and start again.

**Step 3: update the endpoint and record the attempt.**

```sql
-- name: mark_claimed
UPDATE endpoints
SET in_flight = in_flight + 1,
    last_claimed_at = now(),
    health = CASE WHEN %(is_test)s::boolean THEN 'testing' ELSE health END
WHERE id = %(endpoint_id)s;
```

```sql
-- name: start_attempt
INSERT INTO attempts (job_id, attempt, worker_id, is_test)
VALUES (%(job_id)s, %(attempt)s, %(worker_id)s, %(is_test)s);
```

Commit before sending anything.

**Stages 2 to 4** have no `endpoints` table. There, claiming is only step 2, without the
`endpoint_id` filter and the test ordering.

## 6. Sending and classifying

Wrap the entire request in `asyncio.timeout(10)`. `httpx` timeouts apply to each phase
separately, so they don't limit the total. Do not follow redirects.

Connecting has its own shorter limit of 4 seconds. Without it, the 10-second limit would
always fire first, and an unreachable host would look `unknown` instead of `failed`.

**Headers:** `X-Event-Id` (the job ID, the same on every attempt), `X-Event-Created`,
`X-Attempt`, and `X-Signature`. The signature is the hex HMAC-SHA256, keyed with the
endpoint's secret, of the `X-Event-Created` value, a `.`, and the exact body bytes sent.

The question is always: **do we know whether the receiver got it?**

| Result | Attempt outcome | Job becomes | Endpoint looks |
|---|---|---|---|
| 2xx | `succeeded` | `succeeded` | up |
| 408 or 429 | `failed` | retry | up |
| Other 3xx or 4xx | `failed` | `dead` | up |
| 5xx | `failed` | retry | down |
| Could not connect | `failed` | retry | down |
| Timeout, or connection lost after connecting | `unknown` | follow `on_unknown` | down |
| Worker crashed (lease expired) | `unknown` | follow `on_unknown` | no evidence |

In `httpx`, `ConnectError` and `ConnectTimeout` mean it could not connect. Treat every
other network error, and the outer `asyncio.timeout`, as unknown. When unsure, choose
unknown.

A retry adds 1 to `failure_count`. If that reaches `max_failures`, the job becomes
`dead` instead. Test sends are the exception: they don't add to it.

**Backoff:** `min(3600, 5 * 2^(failure_count - 1))` seconds, multiplied by a random
number between 0.5 and 1, where `failure_count` includes this failure. On a 429, wait at
least as long as `Retry-After` says, up to 3 days, when the job would expire anyway.
After a failed test send, wait one test interval.

## 7. Recording the result

One transaction. The first statement decides whether this worker still owns the job.

```sql
-- name: finish_job
UPDATE jobs
SET state = %(new_state)s,
    failure_count = failure_count + %(failure_increment)s,
    run_at = CASE WHEN %(new_state)s = 'queued'
             THEN now() + make_interval(secs => %(delay_seconds)s) ELSE run_at END,
    worker_id = NULL,
    lease_expires_at = NULL,
    finished_at = CASE WHEN %(new_state)s = 'queued' THEN NULL ELSE now() END
WHERE id = %(job_id)s
  AND state = 'running'
  AND worker_id = %(worker_id)s
  AND attempt = %(attempt)s
RETURNING endpoint_id;
```

**If it returns a row,** this worker is the owner. Complete the attempt, release the
endpoint, and commit.

```sql
-- name: finish_attempt
UPDATE attempts
SET finished_at = now(), outcome = %(outcome)s,
    status_code = %(status_code)s, error = %(error)s
WHERE job_id = %(job_id)s AND attempt = %(attempt)s;
```

**If it returns nothing,** the lease was lost. Save the late status for debugging, and
do not touch the job or the endpoint. The late status is often empty: a worker that was
frozen past its own request limit times out as soon as it wakes.

```sql
-- name: log_late_result
UPDATE attempts SET late_status_code = %(status_code)s
WHERE job_id = %(job_id)s AND attempt = %(attempt)s;
```

**Releasing the endpoint** depends on what the attempt showed about it.

```sql
-- name: release_up
UPDATE endpoints
SET in_flight = in_flight - 1,
    health = 'healthy', failure_streak = 0, next_test_at = NULL
WHERE id = %(endpoint_id)s;
```

```sql
-- name: release_down
UPDATE endpoints
SET in_flight = in_flight - 1,
    failure_streak = failure_streak + 1,
    next_test_at = CASE
      WHEN health = 'testing'
        OR (health = 'healthy' AND failure_streak + 1 >= %(threshold)s)
      THEN now() + make_interval(secs => %(test_interval_seconds)s)
      ELSE next_test_at END,
    health = CASE
      WHEN health = 'testing' OR failure_streak + 1 >= %(threshold)s
      THEN 'paused' ELSE health END
WHERE id = %(endpoint_id)s;
```

```sql
-- name: release_no_evidence
UPDATE endpoints
SET in_flight = in_flight - 1,
    next_test_at = CASE WHEN health = 'testing' THEN now() ELSE next_test_at END,
    health = CASE WHEN health = 'testing' THEN 'paused' ELSE health END
WHERE id = %(endpoint_id)s;
```

If the database is unreachable at this point, do nothing. The lease will expire and the
reaper will treat the outcome as unknown, which is accurate.

**Deadlocks:** claiming locks the endpoint and then the job, while finishing locks the
job and then the endpoint. This is safe only because claiming uses `SKIP LOCKED` and
never waits for a job. Keep it that way.

**Frozen transactions:** a worker that freezes inside a transaction keeps its locks, and
`SKIP LOCKED` makes everyone else pass over that endpoint. Postgres ends any transaction
idle for 10 seconds (`idle_in_transaction_session_timeout`), which releases them. If that
worker wakes, it finds its connection gone and exits.

## 8. Recovering from crashes

Every worker process runs this loop about every 5 seconds. It handles **one job per
transaction**, because locking several endpoints at once could deadlock two reapers.

```sql
-- name: pick_expired
SELECT j.id, j.worker_id, j.attempt, j.on_unknown,
       j.failure_count, j.max_failures, a.is_test
FROM jobs j
JOIN attempts a ON a.job_id = j.id AND a.attempt = j.attempt
WHERE j.state = 'running' AND j.lease_expires_at < now()
ORDER BY j.lease_expires_at
LIMIT 1
FOR UPDATE OF j SKIP LOCKED;
```

Then, in the same transaction:

1. Choose the new state: `unknown` for policy `stop`. For `retry`, use `queued` with no
   delay, or `dead` if out of retries.
2. Run `finish_job` with the `worker_id` and `attempt` just read.
3. Run `finish_attempt` with outcome `unknown`, then `release_no_evidence`.

Crashes count toward `failure_count`, so a job that keeps crashing workers eventually
stops.

The same loop expires old jobs:

```sql
-- name: expire_old
UPDATE jobs SET state = 'dead', finished_at = now()
WHERE id IN (
  SELECT id FROM jobs
  WHERE state = 'queued' AND created_at < now() - interval '3 days'
  LIMIT 500
  FOR UPDATE SKIP LOCKED
);
```

**The limit of this protection:** a frozen worker can wake up and still send its webhook
after losing the job. The ownership check protects our data, not the receiver. That is
why every attempt carries the same event ID.

## 9. Circuit breaker

```
healthy --5 "down" results in a row--> paused --test due--> testing
   ^                                     ^                     |
   +------------- "up" ------------------|---------------------+
                                         +---"down" or crash---+
```

- **Paused:** nothing is claimed until `next_test_at`. Jobs stay `queued`.
- **Testing:** exactly one new job is sent. Its result decides what happens next.
- The test interval must be longer than the lease. Then every request from before the pause
  is settled before the first test, and a crash can only be the test's own.
- An endpoint that never recovers never uses up its jobs' retries. They become `dead` when
  they expire.
- Requests already running when an endpoint is paused finish normally. A late "up" from
  one of them also makes the endpoint healthy, which is correct.

## 10. Default settings

| Setting | Value | Why |
|---|---|---|
| Request limit | 10 s | Bounds how long a slot is held |
| Connect limit | 4 s | Tells "could not connect" apart from "no answer" |
| Lease | 30 s | Comfortably longer than the request limit |
| Idle transaction limit | 10 s | Frees locks held by a frozen worker |
| Reaper interval | 5 s | Recovery within about 35 s |
| Idle polling | 1 s, with jitter | Simple, with acceptable delay |
| Slots per worker | 10 | |
| Cap per endpoint | 5 | |
| Pause after | 5 "down" results | |
| Test interval | 120 s | Must be longer than the lease |
| Job expiry | 3 days | |

Keep these in `config.py`, so tests can shorten them.

## 11. What this does not do

- **Exactly-once delivery.** Receivers must ignore repeated event IDs.
- **Ordering.** Events for one endpoint can arrive out of order.
- **Survive losing Postgres.** It is a single point of failure, on purpose.
- **Safe public hosting.** Customer URLs could point at internal addresses (SSRF), and
  the API has no authentication. Run it locally only until both are handled.