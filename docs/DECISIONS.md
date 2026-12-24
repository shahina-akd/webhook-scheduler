# Decisions

Why the project is built this way. Read this before proposing an alternative. When a
decision changes, add a new entry instead of rewriting the old one.

## 1. Webhook delivery as the workload
**Why:** webhooks fail in realistic ways (timeouts, 500s, rate limits), so retries and
recovery have a clear purpose.
**Instead of:** a generic job runner, which is harder to explain and to test.

## 2. Python, not Go
**Why:** the owner knows Python and is applying soon. The hard parts live in Postgres
and the design, and the work is mostly waiting on the network.
**Cost:** lower throughput per process. We run several processes.

## 3. Postgres as the queue
**Why:** job state and queue state change in one transaction, so they cannot disagree.
There is also only one system to run.
**Instead of:** Redis or a broker, which would need extra work to stay in sync with the
database.
**Cost:** a lower throughput ceiling, and Postgres is a single point of failure.

## 4. No Celery or RQ
**Why:** they would do the parts this project exists to demonstrate.

## 5. Each job chooses what happens when the outcome is unknown
**Why:** if a worker crashes after sending, nobody can tell whether the webhook arrived.
Resending risks a duplicate, and stopping risks a loss. Only the client knows which is
worse.
**How:** `on_unknown` is `retry` or `stop`. `stop` leads to a visible `unknown` state.

## 6. Leases and an ownership check
**Why:** a frozen worker looks the same as a dead one. Leases let us move on, and the
ownership check stops the old worker from overwriting newer results.
**Cost:** recovery waits for the lease to expire, up to about 35 seconds.

## 7. No heartbeats in the first version
**Why:** requests are limited to 10 seconds and leases last 30, so there is nothing to
extend.
**Revisit when:** jobs can run longer than the lease.

## 8. Fairness through a cap and taking turns
**Why:** oldest-first lets one customer with 5,000 queued jobs block everyone. Taking
turns alone still lets slow jobs pile up in the slots.
**How:** a counter on the endpoint row, changed under a lock.
**Instead of:** counting running jobs before each claim, which is unsafe because two
workers can read the same count.
**Cost:** claims for the same endpoint happen one at a time. Many slow endpoints
together can still fill every slot.

## 9. No ordering guarantee
**Why:** strict order would let one failing event block everything behind it, and would
limit each endpoint to one request at a time.
**How:** each event includes its ID and creation time, so receivers can spot stale ones.

## 10. Polling first, notifications later
**Why:** Postgres does not store notifications for disconnected listeners, and a retry
becoming due does not trigger one. Polling is what makes it correct. `LISTEN/NOTIFY`
would only reduce delay.

## 11. Circuit breaker for dead endpoints
**Why:** retrying every job against a server that is down wastes slots and uses up the
jobs' retries.
**How:** pause the endpoint, keep its jobs, and test with one real job at a time.
**Consequence:** test sends must not use up retries, which is why `attempt` and
`failure_count` are separate.

## 12. Reused idempotency keys
**Why:** the same key with the same request is a client retrying after a lost response,
so return the original job. The same key with a different request is a client bug, so
reject it with `409` rather than hide it.

## 13. The reaper runs inside every worker
**Why:** there is no extra process to deploy, and no single reaper whose death stops
recovery. `SKIP LOCKED` makes running several safe.

## 14. A separate, shorter limit on connecting
**Why:** the design treats "could not connect" as a known failure, which is safe to
retry. With only the 10-second limit on the whole request, an unreachable host used up
all of it and became `unknown`, so a `stop` job ended without ever being sent.
**How:** 4 seconds to connect. `httpx` applies it to the TCP connection and the TLS
handshake separately, so together they still fit within 10 seconds.
**Cost:** a receiver that needs longer than 4 seconds to accept a connection counts as
down.

## 15. Postgres ends idle transactions
**Why:** leases only cover jobs that were claimed and committed. A worker that froze in
the middle of claiming would keep the endpoint's row locked, and nothing would be sent to
that customer until it woke up.
**How:** `idle_in_transaction_session_timeout` of 10 seconds on every connection. Our
transactions take milliseconds.
**Cost:** a worker that wakes up after this has lost its connection. It exits and must be
restarted, and its jobs recover through their leases.

## 16. A connection pool in the API, not in the workers
**Why:** the API opened a new database connection for every request. Under 15,000 quick
submissions, the closed connections used up the machine's local ports, and the API
returned 500s.
**How:** `psycopg_pool` with up to 10 connections. Requests beyond that wait their turn.
**Not in the workers:** each slot is busy with one job at a time for its whole life, so it
simply keeps one connection.

## 17. Metrics come from Postgres, written by hand
**Why:** the useful numbers (jobs by state, waiting time, paused endpoints) are already in
the database. Reading them there gives one correct answer however many workers run, and
nothing is lost when a worker crashes.
**Instead of:** `prometheus_client` in every worker, which would mean one more dependency,
a port per process, and counters that restart at zero.
**Cost:** each scrape counts rows, which gets slower as the tables grow. There are no
histograms, so percentiles come from the benchmark instead.
