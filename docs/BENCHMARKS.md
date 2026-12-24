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
