# Testing

## Principles

- **Use a real Postgres.** Locking is what we are testing, so mocking it proves nothing.
- **Don't let the system grade itself.** Our database can say `succeeded` for a webhook
  that was never sent. Compare it with the receiver's own log.
- **Check that tests can fail.** Break a safety rule on purpose and confirm that a test
  catches it.
- **Avoid sleeps.** Shorten the intervals in `config.py`, and wait for a condition with a
  deadline.

## The test receiver

`tools/receiver.py` runs as a separate process and keeps its own append-only log. For
each request, it records the time, event ID, attempt number, and the status it returned.

From stage 3, it can be told to return a given status, stall, close the connection, or
fail N times and then succeed. Pick random behavior from a seed, so runs can be repeated.

## Tests by stage

Each stage's "done when" list in `ROADMAP.md` is its minimum test list. The most
valuable are:

| Stage | Test |
|---|---|
| 2 | Many workers, 1,000 jobs, each event ID received once |
| 3 | Every row of the classification table in DESIGN.md section 6 |
| 4 | A late result from an old owner changes nothing |
| 5 | A slow endpoint does not delay a fast one |
| 6 | A worker killed during a test send does not leave the endpoint stuck |

## Chaos test

`tools/chaos.py`:

1. Starts the API, the receiver, and several workers.
2. Submits jobs with a mix of endpoints and policies, saving every ID the API accepted.
3. Repeatedly picks a random worker and either:
   - sends `SIGKILL` and starts a replacement (a crash), or
   - sends `SIGSTOP`, waits longer than the lease, then sends `SIGCONT` (a freeze).
4. Stops the chaos and waits for every job to reach a final state, with a deadline.
5. Checks the invariants below, and prints the random seed and a summary.

A freeze matters as much as a crash. It is the only way to exercise the ownership check.

## Invariants

After a run, all of these must hold. Each applies from the stage in brackets.

1. **Nothing lost.** Every job the API accepted exists and is in a final state. [4]
2. **No false success.** Every `succeeded` job has a 2xx in the receiver's log. [4]
3. **At most one recorded success.** No job has two attempts with outcome `succeeded`. [4]
4. **Duplicates are explained.** Each 2xx in the receiver's log beyond a job's recorded
   success belongs to an attempt whose outcome is `unknown`. [4]
5. **No repeated sends.** The receiver never sees the same event ID and attempt number
   twice. [4]
6. **`stop` is respected.** For a `stop` job, no attempt follows one with outcome
   `unknown`. [4]
7. **Counters are correct.** Every `in_flight` equals that endpoint's number of
   `running` jobs during the run (read both in one query), never exceeds the cap, and
   ends at 0. [5]
8. **Nothing is stuck.** No endpoint stays in `testing` once no job is running. [6]

Always report how many duplicates occurred. Zero duplicates in a chaos run suggests the
test isn't harsh enough.

## Prove the tests work

Make each change on a scratch branch and confirm that something fails:

| Break this | Expect |
|---|---|
| Remove `worker_id` and `attempt` from `finish_job` | The late-result test fails |
| Remove the lock from the claim query | The stage 2 test fails |
| Release the endpoint even when `finish_job` matches nothing | Invariant 7, or the `in_flight >= 0` check, fails |
| Turn off the reaper | Invariant 1 fails |

## Benchmark

Record the machine, Postgres version, number of workers and slots, and receiver delay
next to every number. Measure:

- **Throughput:** jobs per second at a steady state
- **Queue delay:** p50 and p99 of the first attempt's `started_at` minus the job's
  `created_at`
- **Recovery time:** from `SIGKILL` to the job's next attempt
- **Fairness:** a fast endpoint's queue delay, with and without a slow neighbor

Report the median of at least three runs. These are the only numbers that belong on a
resume.