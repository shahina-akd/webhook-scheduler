# Control room: UI plan

A local demo page where you break the system and watch it recover.

**The one thing it must show:** kill a worker in the middle of a delivery, watch another
worker pick up its job, and see "Lost" stay at 0.

**Audience:** someone who gives the repo 30 seconds, and an interviewer who wants to push
buttons.

## 1. Before starting: check these assumptions

Checked against the code before step 1. This file has been corrected where they differed.

- [x] Stages 1 to 7 are complete and their tests pass
- [x] Table and column names match `DESIGN.md` section 3
- [x] Lease, request limit, reaper interval, test interval, and slots can be set with
      environment variables. **The cap cannot.** It is only the column
      `endpoints.max_in_flight`, so the control room sets it in its own database at startup.
- [x] `tools/receiver.py` **cannot** change its behavior while running. The URL's query
      string or the job's payload decides it. Step 4 added this: a `PUT` to a webhook URL
      changes how that URL behaves.
- [x] The code that starts workers is in `tools/harness.py`, and `tools/chaos.py` uses it.
      The control room reuses the harness too.
- [x] `worker_id` was the hostname plus 8 random hex characters. Step 1 added
      `WORKER_LABEL`, which replaces the hostname (section 8).

## 2. Ground rules

1. **Everything shown is real.** Numbers come from Postgres, the receiver's own log, or
   the state of real processes. The page never simulates anything.
2. **Kill means `SIGKILL`** sent to a real worker process.
3. **It stays out of the product.** All of it lives in `tools/control_room/`. The
   scheduler never imports it, and the main API gets no kill or reset endpoints.
4. **It is local only.** See section 8.
5. **Small scope:** one page, no login, no build step, no charts library.

## 3. How it fits together

```
browser --1s polling--> control room server (FastAPI, 127.0.0.1:8100)
                          |- starts, kills, freezes --> 3 worker processes
                          |- changes behavior of -----> test receiver
                          |- submits jobs through ----> scheduler API
                          |- reads (read-only) -------> Postgres
```

One command starts everything: `python -m tools.control_room`.

```
tools/control_room/
  __main__.py     starts and stops everything
  room.py         holds the parts together: behavior, burst, reset
  events.py       what happened in the control room, with Postgres time
  supervisor.py   worker processes: start, kill, freeze, restart
  load.py         submits jobs and remembers every accepted ID
  stats.py        builds the /stats response
  server.py       routes
  static/         index.html, app.js, style.css
```

**Plain JavaScript, not React.** It is one page with one data source. React is already on
the resume, and skipping it means no build step for anyone cloning the repo.

**Polling, not WebSockets.** One request per second is enough, and it recovers by itself
after a disconnect.

## 4. Demo settings

With normal settings nothing would be visible: deliveries take milliseconds, and recovery
takes 35 seconds. The control room starts everything with these instead:

| Setting | Normal | Demo | Why |
|---|---|---|---|
| Receiver delay | none | 1 to 2 s, random | Makes it possible to catch a job mid-delivery. Set in each job's payload |
| Request limit | 10 s | 4 s | Must stay below the lease |
| Connect limit | 4 s | 1 s | Must stay below the request limit |
| Idle transaction limit | 10 s | 4 s | A worker frozen in a transaction must not hold its locks for longer than a lease |
| Lease | 30 s | 8 s | Recovery fits in a short GIF |
| Reaper interval | 5 s | 1 s | |
| Test interval | 120 s | 10 s | Must be longer than the lease |
| Workers and slots | 10 slots each | 3 workers, 2 slots each | Few enough to follow |
| Cap per endpoint | 5 | 3 | One endpoint can't fill all 6 slots |
| Restart delay after a kill | none | 5 s | Gives time to see that the worker is gone |

Show "Demo settings: 8 s lease" on the page, so nobody mistakes these for real numbers.

Use a **separate database**, `scheduler_demo`, created again on every start. Reset truncates tables, so it must refuse
to run against any other database name.

## 5. The page

```
+----------------------------------------------------------------+
| Webhook scheduler control room     Demo settings: 8 s lease    |
+----------+-----------+---------+--------------+--------+-------+
| Accepted | Delivered | Waiting | Needs review |  Dead  | Lost  |
|   1,204  |   1,180   |   18    |      2       |   0    |   0   |
+----------+-----------+---------+--------------+--------+-------+
| WORKERS                                                        |
| [worker 1  Running  ] [worker 2  Crashed  ] [worker 3 Running ]|
| [#a31f orders  1.2s ] [#b77c billing      ] [#c09e orders 0.4s]|
| [#d412 billing 0.3s ] [  lease ends 4.1s  ] [ idle            ]|
| [Kill] [Freeze]       [ Restarting in 3s  ] [Kill] [Freeze]    |
+----------------------------------------------------------------+
| ENDPOINTS                                                      |
| [orders   Healthy   ] [billing  Paused    ] [shipping Healthy ]|
| [3/3 sending, 6 wait] [test in 5s, 11 wait] [1/3, 1 waiting   ]|
| [Behavior: OK     v ] [Behavior: 500s   v ] [Behavior: OK   v ]|
+----------------------------------------------------------------+
| LOAD  [2 jobs/s ---o---]  [Send 50 to: orders v]   [Reset]     |
+----------------------------------------------------------------+
| EVENTS                                                         |
| 0:42  job b77c recovered: delivered on attempt 2               |
| 0:40  worker 2 lost job b77c: outcome unknown (policy: retry)  |
| 0:32  you killed worker 2                                      |
+----------------------------------------------------------------+
```

In a window at least 1240 px wide, Events sits in a column on the right. Below everything
else, it was off the screen on a laptop, so you could click Kill and miss the recovery.

**Style:** calm and readable, not a neon "hacker" dashboard. System font, monospace for
IDs and times, and color only for status. Status always has a word as well as a color.
Buttons work from the keyboard.

### Top numbers

| Label | Meaning |
|---|---|
| Accepted | Job IDs the scheduler API returned to the load generator |
| Delivered | Jobs in `succeeded` |
| Waiting | `queued` plus `running` |
| Needs review | `unknown` |
| Dead | `dead` |
| **Lost** | See below |

**Lost** must be able to go above zero, or it means nothing. A job counts as lost if:

- the API accepted it, but it is missing from `jobs`, or
- it is `succeeded`, but the receiver never logged a 2xx for it.

Take the readings in this order: copy the accepted IDs, read Postgres, then read the
receiver's log. Any other order can show a false loss for a moment.

Below the numbers, show in smaller text: "Duplicates received: 3. Expected after a crash or
a timeout, because delivery is at-least-once." Being open about this is more convincing
than hiding it.

### Worker cards

| State | How we know | Shows |
|---|---|---|
| Running | Process is alive | Its jobs, with time elapsed |
| Frozen | We sent `SIGSTOP` | Its jobs, with lease countdown |
| Crashed | Process exited | Its jobs, with lease countdown, and time to restart |

Process state comes from the supervisor, because Postgres only knows about workers that
hold jobs. After a restart, jobs still leased to the old process stay on the card, marked
"from previous process", until they are recovered.

### Endpoint cards

Show health, `in_flight` out of the cap, waiting jobs, and time to the next test when
paused. The behavior menu has four choices:

| Choice | Receiver does | Demonstrates |
|---|---|---|
| OK | Returns 200 | Normal delivery |
| 500s | Returns 500 | Retries, then the circuit breaker |
| Stalls | Never answers in time | Unknown outcomes: `retry` or `stop` |
| Slow | Waits 3.5 s, then returns 200 | The cap protecting other endpoints |

### Events

Newest first, at most 30. Skip ordinary successes, or they drown out everything else.
Show kills, freezes, lost leases, recoveries, rejected late results, and endpoints being
paused or resumed.

### Job details

Clicking a job ID opens a panel with its policy, its state, and a timeline:

```
attempt 1   worker 2   unknown     worker crashed
attempt 2   worker 3   succeeded   200 in 1.4 s
```

### Other states

- **Starting:** "Starting workers", not a wall of zeros
- **Disconnected:** a banner reading "Lost contact with the control room", with the old
  numbers dimmed. Never let stale numbers look live.

## 6. Control room API

| Route | Does |
|---|---|
| `GET /stats` | Everything the page needs, in one response |
| `GET /jobs/{id}` | One job with its attempts, read through the scheduler API |
| `POST /control/workers/{n}/kill` | `SIGKILL`, then restart after 5 s. `409` if it is already dead |
| `POST /control/workers/{n}/freeze` | `SIGSTOP`, then `SIGCONT` after the lease plus 3 s. `409` if it is dead or already frozen |
| `POST /control/endpoints/{id}/behavior` | Changes the receiver's behavior |
| `POST /control/load` | Sets jobs per second, from 0 to 10 |
| `POST /control/burst` | Submits up to 200 jobs to one endpoint |
| `POST /control/reset` | Stops the workers, clears the demo data, starts again |

Example `/stats` response, shortened:

```json
{
  "now": "2026-01-01T12:00:42Z",
  "lease_seconds": 8,
  "jobs_per_second": 2,
  "totals": {"accepted": 1204, "delivered": 1180, "waiting": 18,
             "needs_review": 2, "dead": 0, "lost": 0, "duplicates": 3},
  "workers": [
    {"n": 2, "state": "crashed", "restarts_in": 3.1, "wakes_in": null,
     "jobs": [{"id": "b77c...", "endpoint": "billing", "attempt": 1,
               "started_at": "...", "lease_expires_at": "...",
               "from_previous_process": false}]}
  ],
  "endpoints": [
    {"id": 2, "name": "billing", "health": "paused", "in_flight": 0, "cap": 3,
     "waiting": 11, "next_test_at": "...", "behavior": "500s"}
  ],
  "events": [{"at": "...", "kind": "recovered", "text": "...", "job_id": "b77c..."}]
}
```

`now` is Postgres time. The browser works out countdowns from it, and moves them smoothly
between polls. It never compares with its own clock.

`endpoints` has no name column, so the control room keeps its own map of ID to name.

## 7. Queries

Run all of these in **one** `REPEATABLE READ, READ ONLY` transaction, so the numbers agree
with each other.

```sql
-- name: job_states (used for the totals, and to find lost jobs)
SELECT id, state FROM jobs;
```

```sql
-- name: running_jobs
SELECT j.id, j.worker_id, j.endpoint_id, j.attempt, j.lease_expires_at, a.started_at
FROM jobs j
JOIN attempts a ON a.job_id = j.id AND a.attempt = j.attempt
WHERE j.state = 'running'
ORDER BY a.started_at;
```

```sql
-- name: endpoint_cards
SELECT e.id, e.health, e.in_flight, e.max_in_flight, e.next_test_at,
       (SELECT count(*) FROM jobs j
        WHERE j.endpoint_id = e.id AND j.state = 'queued') AS waiting
FROM endpoints e
ORDER BY e.id;
```

```sql
-- name: attempt_events
SELECT a.job_id, a.attempt, a.worker_id, a.finished_at AS at, a.outcome, a.error,
       j.on_unknown,
       CASE WHEN a.outcome = 'succeeded' THEN 'recovered'
            WHEN a.outcome = 'unknown' THEN 'outcome_unknown'
            ELSE 'failed' END AS kind
FROM attempts a
JOIN jobs j ON j.id = a.job_id
LEFT JOIN attempts prev ON prev.job_id = a.job_id AND prev.attempt = a.attempt - 1
WHERE a.finished_at IS NOT NULL
  AND (a.outcome <> 'succeeded' OR prev.outcome = 'unknown')
ORDER BY a.finished_at DESC
LIMIT 30;
```

These events are merged with two other sources before sorting: actions taken in the control
room (stamped with Postgres time), and changes in endpoint health noticed between polls.

These queries scan whole tables. That is fine for a demo with a few thousand jobs, and
another reason to keep them out of the product.

## 8. Things that will go wrong if ignored

- **Killing the wrong process.** Start workers with `sys.executable -m scheduler.worker`.
  If a wrapper such as `uv run` or a shell starts them, `SIGKILL` hits the wrapper and the
  worker lives on.
- **Matching processes to `worker_id`.** Give each worker a label through an environment
  variable, and make it the prefix of `worker_id`. The label is `w2-3` for worker 2's third
  process, so a job left by an earlier process can be told apart. Keep the random suffix,
  because the ownership check depends on it. This is the one small change to the scheduler
  itself.
- **Full pipes.** If the supervisor captures worker output, it must keep reading it.
  Otherwise the worker blocks when the pipe fills, which looks like a scheduler bug.
- **Rejected late results may have no status code.** After a freeze, the request limit has
  usually passed too, so the worker sees a timeout and not the 200. Do not detect
  rejections through `late_status_code`. The worker logs one structured line,
  `result_rejected`, and the supervisor reads it. `tools/chaos.py` counts the same line.
- **Orphaned workers.** On exit, the harness sends `SIGKILL` to every child, which also
  works on a frozen one. The control room turns `SIGTERM` and `SIGHUP` into a normal exit,
  so this cleanup runs then too. Only a `SIGKILL` of the control room itself leaves orphans.
- **Killing every worker.** Nothing recovers until one restarts, because the reaper runs
  inside the workers. That is correct. Show "No workers running" instead of blocking it.
- **Web pages reaching localhost.** Any site open in the browser can send requests to a
  local port. Bind to `127.0.0.1`, reject unexpected `Host` headers, and require a custom
  header such as `X-Control-Room: 1` on every `POST`. Do not enable CORS.
- **Untrusted text.** Use `textContent`, never `innerHTML`, for errors and payloads.

## 9. Build order

Each step ends with something that works. Stop after each one, show the result, and wait
for the go-ahead, as `CLAUDE.md` describes.

### Step 1: Supervisor and stats, no page
- [x] One command starts the API, receiver, 3 workers, and load
- [x] `GET /stats` returns every field in section 6
- [x] `Ctrl+C` leaves no processes behind

**Done when:** `/stats` is correct while jobs flow, and a worker killed by hand from a
terminal shows as crashed, then restarts.

### Step 2: Read-only page
- [x] Top numbers, worker cards, endpoint cards, and events
- [x] Smooth countdowns, plus the starting and disconnected states

**Done when:** you can kill a worker from a terminal and follow the whole recovery on the
page without reading any logs.

### Step 3: Kill button
- [x] Kill and restart, with the `Host` and header checks

**Done when:** killing a worker mid-delivery recovers its jobs within about 10 seconds, and
an automated test proves it through the control room API.

**This is enough to showcase.** Record the GIF now.

### Step 4: Endpoints and load
- [x] Behavior menu, load slider, burst, and reset

**Done when:** you can pause an endpoint by breaking it, fix it, and watch its jobs go out.
A burst of 200 to a slow endpoint does not hold up the others.

### Step 5: Freeze and job details
- [x] Freeze button and the "late result rejected" event
- [x] Job details panel

**Done when:** freezing a worker mid-delivery shows its late result being rejected.

### Step 6: Polish
- [x] Works at laptop width, by keyboard, and in light and dark mode
- [x] README section with the GIF and the start command

**Done when:** someone else can clone the repo and run the demo from the README alone.

**If time is short,** stop after step 3. Cut in this order: job details, freeze, load
controls. Never cut the "Lost" check.

## 10. Tests

- `/stats` matches direct queries once the system is idle
- "Lost" becomes 1 when a test deletes an accepted job, and 1 when a `succeeded` job has
  no entry in the receiver's log. This proves the number can move.
- Kill, freeze, and reset each work through the API
- `POST` without the custom header, or with a foreign `Host`, is rejected
- Reset refuses to run on a database not named `scheduler_demo`

The chaos test is still the proof that the system works. The control room only makes it
visible.

## 11. The README GIF

About 25 seconds, no sound, readable at half size:

1. **0 to 4 s:** jobs flowing, "Lost: 0"
2. **4 to 6 s:** click Kill on a worker that is mid-delivery
3. **6 to 16 s:** the lease counts down, then another worker takes the job
4. **16 to 20 s:** the event "recovered: delivered on attempt 2"
5. **20 to 25 s:** hold on "Lost: 0"

Suggested caption: "Killing a worker mid-delivery. Its job is recovered by another worker
after the lease expires."

## 12. Out of scope

- Hosting it publicly. The scheduler has no authentication and accepts any URL.
- Login, saved history, charts, and mobile layout
- Using it to operate the real system. Prometheus covers that.