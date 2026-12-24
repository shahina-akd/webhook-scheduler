# Benchmarks

Only measured numbers, with how they were measured. Anything calculated says so.

## Fairness (stage 5, 2026-12-24)

**Question:** how long does a fast customer's job wait when a slow customer has 5,000 jobs
queued?

| | Fast jobs started | Queue delay (median) | Queue delay (max) |
|---|---|---|---|
| Before (stage 4, commit `5531116`) | 0 of 20 | none started | none started |
| After (stage 5) | 20 of 20 | 0.04 s | 0.19 s |

"After" is the median of three runs. Medians were 0.05, 0.04, and 0.04 s, and maximums
were 0.24, 0.19, and 0.16 s.

"Before" gave the same result in all three runs. Measuring stopped 30 seconds after the
last fast job was submitted. Calculated, not measured: 5,000 jobs of 10 seconds each on
20 slots would have kept them waiting for about 42 minutes.

**Method:** `python -m tools.fairness`. Two workers with 10 slots each and the default
settings. (Since stage 6 the script turns the circuit breaker off, because it would pause
the slow endpoint.) The slow endpoint takes at least the full 10-second request limit. After 5
seconds, 20 fast jobs are submitted, one every 0.5 seconds. Queue delay is the first
attempt's `started_at` minus the job's `created_at`, both from Postgres. For "before",
the same script ran against the stage 4 code, with only the column name changed.

**Machine:** Apple M2, 8 cores, 8 GB, macOS 26.6.2. Postgres 17.12 in Docker (8 CPUs,
4 GB). The three runs of each version ran at the same time on this machine.

## Throughput, queue delay, and recovery (stage 7, 2026-12-24)

| | Median | Runs |
|---|---|---|
| Throughput, receiver answers at once | 741 jobs/s | 569, 741, 775 |
| Throughput, receiver takes 50 ms | 570 jobs/s | 570, 529, 573 |
| Queue delay p50, at 50 jobs/s | 7.0 ms | 7.0, 6.7, 7.6 |
| Queue delay p99, at 50 jobs/s | 52 ms | 52, 77, 42 |
| Recovery after `SIGKILL` | 30.7 s | 30.9, 30.7, 30.4 |

**Method:** `python -m tools.benchmark`, with nothing else running. Four workers with 10
slots each, 20 endpoints with the default cap of 5, and the default settings.

- **Throughput:** works through a backlog of 10,000 jobs. Counts only the middle 80%, to
  leave out starting up and running dry. With a 50 ms receiver, 40 slots could do at most
  800 jobs/s (calculated).
- **Queue delay:** 750 jobs submitted through the API at 50 per second, with a 50 ms
  receiver. The time from the job's `created_at` to its first attempt's `started_at`.
- **Recovery:** a worker is killed while the receiver holds its request. The time from the
  kill to the start of the job's next attempt. The 30-second lease is most of it.

**Machine:** as above. The workers, API, receiver, and Postgres share it, so these numbers
include the cost of the test receiver.

## Chaos test (stage 7, 2026-12-24)

`python -m tools.chaos --jobs 10000 --workers 6 --seconds 180 --seed N`, three runs in a
row. Every invariant in `TESTING.md` held in all three.

| Seed | Kills | Freezes | Recovered attempts | Late results ignored | Duplicate deliveries |
|---|---|---|---|---|---|
| 1 | 212 | 174 | 2,051 | 488 | 1,586 |
| 2 | 204 | 170 | 1,840 | 379 | 1,493 |
| 3 | 217 | 158 | 1,872 | 395 | 1,439 |

Every duplicate belongs to an attempt recorded as `unknown`. The rates say nothing about
normal use: a worker was killed or frozen about twice a second, and most jobs asked the
receiver to stall or fail. The run uses shorter settings than the defaults, such as a
3-second lease. The seed repeats the choices, but not the exact timing.
