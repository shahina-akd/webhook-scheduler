// Asks the control room for /stats once a second and shows the answer.
//
// All text goes in through textContent, because errors come from outside.

const POLL_MS = 1000;
const TIMEOUT_MS = 3000;

// The server's time when the last answer arrived, and how long this page had been open
// then. Together they give the server's time at any moment, without using the browser's
// own clock, which may be wrong.
let serverTime = 0;
let answeredAt = 0;

const byId = (id) => document.getElementById(id);
const serverNow = () => serverTime + (performance.now() - answeredAt);

function element(tag, text, className = "") {
  const node = document.createElement(tag);
  node.textContent = text;
  node.className = className;
  return node;
}

// --- Polling ---

async function poll() {
  const askedAt = performance.now();
  try {
    const response = await fetch("/stats", {
      cache: "no-store",
      signal: AbortSignal.timeout(TIMEOUT_MS),
    });
    if (!response.ok) throw new Error(`/stats returned ${response.status}`);
    const stats = await response.json();
    serverTime = Date.parse(stats.now);
    answeredAt = performance.now();
    render(stats, askedAt);
    setConnected(true);
  } catch (error) {
    console.error(error);
    setConnected(false);
  }
  if (openJob) loadJob();
  setTimeout(poll, POLL_MS);
}

function setConnected(connected) {
  // The class dims the old numbers and stops the countdowns, so they never look live.
  document.body.classList.toggle("disconnected", !connected);
  byId("banner").hidden = connected;
  // Set only on a change, or a screen reader would announce it every second.
  const text = connected ? "" : "Lost contact with the control room. These numbers are old.";
  if (byId("banner").textContent !== text) byId("banner").textContent = text;
}

// --- Controls ---

async function control(path, body) {
  // The server insists on this header. Another website cannot send it to us, because the
  // browser would first ask our permission, which we never give.
  const response = await fetch(`/control/${path}`, {
    method: "POST",
    headers: { "X-Control-Room": "1", "Content-Type": "application/json" },
    body: JSON.stringify(body),
  });
  if (!response.ok) throw new Error(`the control room answered ${response.status}`);
}

async function act(path, body) {
  try {
    await control(path, body);
    byId("control-error").textContent = "";
  } catch (error) {
    byId("control-error").textContent = `That did not work: ${error.message}`;
  }
}

// A menu or slider follows the server, except from the moment someone changes it until an
// answer that was asked for after that change. Otherwise it would jump back for a second.
async function change(input, path, body) {
  hold(input);
  await act(path, body);
  input.dataset.changedAt = performance.now();
}

function hold(input) {
  input.dataset.changedAt = Infinity;
}

function follow(input, value, askedAt) {
  if (askedAt < Number(input.dataset.changedAt ?? 0)) return false;
  input.value = value;
  return true;
}

function showRate(value) {
  byId("rate-text").textContent = Number(value) === 0 ? "Paused" : `${value} jobs/s`;
}

const rate = byId("rate");
rate.addEventListener("input", () => {
  hold(rate);
  showRate(rate.value);
});
rate.addEventListener("change", () => {
  change(rate, "load", { jobs_per_second: Number(rate.value) });
});

byId("burst").addEventListener("submit", (event) => {
  event.preventDefault();
  act("burst", {
    endpoint_id: Number(byId("burst-endpoint").value),
    count: Number(byId("burst-count").value),
  });
});

byId("reset").addEventListener("click", () => act("reset"));

const BEHAVIORS = ["OK", "500s", "Stalls", "Slow"];

function behaviorMenu(endpoint) {
  const label = element("label", "Behavior");
  const menu = element("select", "");
  menu.setAttribute("aria-label", `Behavior of ${endpoint.name}`);
  menu.append(...BEHAVIORS.map((name) => new Option(name)));
  menu.addEventListener("change", () => {
    change(menu, `endpoints/${endpoint.id}/behavior`, { behavior: menu.value });
  });
  label.append(menu);
  return label;
}

function workerButton(n, word) {
  const button = element("button", word);
  button.type = "button";
  button.setAttribute("aria-label", `${word} worker ${n}`);
  button.addEventListener("click", () => {
    if (button.getAttribute("aria-disabled") === "true") return;
    // Shows at once that the click worked. The next poll sets it from the real state.
    button.setAttribute("aria-disabled", "true");
    act(`workers/${n}/${word.toLowerCase()}`);
  });
  return button;
}

// --- Job details ---

const jobPanel = byId("job");
let openJob = null; // the ID of the job in the panel

function jobButton(jobId) {
  const button = element("button", jobId.slice(0, 4), "job-id");
  button.type = "button";
  button.setAttribute("aria-label", `Details of job ${jobId.slice(0, 4)}`);
  button.addEventListener("click", () => {
    openJob = jobId;
    byId("job-title").textContent = `Job ${jobId.slice(0, 4)}`;
    byId("job-message").textContent = "Loading";
    byId("job-details").hidden = true;
    jobPanel.showModal();
    loadJob();
  });
  return button;
}

byId("job-close").addEventListener("click", () => jobPanel.close());
jobPanel.addEventListener("close", () => { openJob = null; });

async function loadJob() {
  const jobId = openJob;
  let job = null;
  let message = "";
  try {
    const response = await fetch(`/jobs/${jobId}`, { signal: AbortSignal.timeout(TIMEOUT_MS) });
    if (response.status === 404) message = "This job no longer exists.";
    else if (!response.ok) throw new Error(`/jobs returned ${response.status}`);
    else job = await response.json();
  } catch (error) {
    console.error(error);
    message = "Could not load this job. Trying again.";
  }
  if (openJob !== jobId) return; // closed, or another job was opened meanwhile
  if (byId("job-message").textContent !== message) byId("job-message").textContent = message;
  if (job) renderJob(job);
}

const POLICIES = {
  retry: "send again if the outcome is unknown",
  stop: "never send again if the outcome is unknown",
};

function renderJob(job) {
  byId("job-details").hidden = false;
  byId("job-summary").replaceChildren(
    element("code", job.id),
    document.createElement("br"),
    `To ${job.endpoint}. State: ${job.state}.`,
    document.createElement("br"),
    `Policy: ${job.on_unknown} (${POLICIES[job.on_unknown]}).`,
  );
  byId("job-attempts").replaceChildren(...job.attempts.map(attemptRow));
  byId("job-no-attempts").hidden = job.attempts.length > 0;
}

function attemptRow(attempt) {
  const row = element("tr", "");
  const what = element("td", "");
  const started = Date.parse(attempt.started_at);
  if (!attempt.outcome) {
    what.append(timer("since", started, "started ", "", " ago"));
  } else if (attempt.outcome === "succeeded") {
    const seconds = (Date.parse(attempt.finished_at) - started) / 1000;
    what.append(`${attempt.status_code} in ${seconds.toFixed(1)} s`);
  } else {
    what.append(attempt.error);
  }
  if (attempt.late_status_code) {
    what.append(`. Its late ${attempt.late_status_code} was rejected`);
  }
  if (attempt.is_test) what.append(" (test of a paused endpoint)");
  row.append(
    element("td", attempt.attempt),
    element("td", `worker ${attempt.worker}`),
    element("td", attempt.outcome ?? "running"),
    what,
  );
  return row;
}

// --- Countdowns ---

// A timer is an element with the server time it counts to or from. The text is updated
// between polls, so it moves smoothly.
// "until" timers show `done` once the time has passed.
function timer(kind, time, before = "", done = "", after = "") {
  const node = element("span", "", "timer");
  Object.assign(node.dataset, { kind, time, before, done, after });
  updateTimer(node);
  return node;
}

function updateTimer(node) {
  const { kind, time, before, done, after } = node.dataset;
  const ms = kind === "until" ? time - serverNow() : serverNow() - time;
  node.textContent = kind === "until" && ms <= 0
    ? done
    : `${before}${(Math.max(0, ms) / 1000).toFixed(1)} s${after}`;
}

setInterval(() => {
  if (document.body.classList.contains("disconnected")) return;
  document.querySelectorAll(".timer").forEach(updateTimer);
}, 100);

// --- Rendering ---

function render(stats, askedAt) {
  // Until the first job is accepted there is nothing to show but zeros. With the load
  // paused there may never be one, and the controls must stay reachable.
  const started = stats.totals.accepted > 0 || stats.jobs_per_second === 0;
  byId("starting").hidden = started;
  byId("content").hidden = !started;
  byId("settings").textContent = `Demo settings: ${stats.lease_seconds} s lease`;

  for (const [name, value] of Object.entries(stats.totals)) {
    byId(name).textContent = value.toLocaleString("en");
  }
  const lost = stats.totals.lost > 0;
  setStatus(byId("lost-status"), lost ? "bad" : "good", lost ? "Jobs are missing" : "All accounted for");

  byId("no-workers").hidden = stats.workers.some((w) => w.state === "running");
  stats.workers.forEach(renderWorker);
  stats.endpoints.forEach((endpoint) => renderEndpoint(endpoint, askedAt));
  if (follow(rate, stats.jobs_per_second, askedAt)) showRate(stats.jobs_per_second);
  updateRows(byId("events"), stats.events, (e) => `${e.at} ${e.text}`, eventRow);
  byId("no-events").hidden = stats.events.length > 0;
}

const ICONS = { good: "●", warning: "▲", bad: "✕", neutral: "○" };

function setStatus(node, tone, word) {
  const icon = element("span", ICONS[tone], `icon ${tone}`);
  icon.setAttribute("aria-hidden", "true");
  node.replaceChildren(icon, word);
}

// Cards are created once and then updated, so they stay the same elements.
function findCard(list, key, title) {
  const id = `${list}-${key}`;
  if (!byId(id)) {
    const card = byId("card").content.firstElementChild.cloneNode(true);
    card.id = id;
    card.querySelector("h3").textContent = title;
    byId(list).append(card);
  }
  return byId(id);
}

// Rows with buttons must stay the same elements too, or a click or the keyboard focus would
// be lost when the page updates. Rows with the same key are kept and never moved.
function updateRows(list, items, keyOf, create) {
  const old = new Map([...list.children].map((row) => [row.dataset.key, row]));
  const rows = items.map((item) => {
    const key = keyOf(item);
    const row = old.get(key) ?? create(item);
    old.delete(key);
    row.dataset.key = key;
    return row;
  });
  old.forEach((row) => row.remove());
  rows.forEach((row, i) => {
    if (list.children[i] !== row) list.insertBefore(row, list.children[i] ?? null);
  });
}

const WORKER_STATES = {
  running: ["good", "Running"],
  frozen: ["warning", "Frozen"],
  crashed: ["bad", "Crashed"],
};
const NO_JOBS = { running: "Idle", frozen: "No jobs", crashed: "No jobs left behind" };

function renderWorker(worker) {
  const card = findCard("workers", worker.n, `Worker ${worker.n}`);
  setStatus(card.querySelector(".status"), ...WORKER_STATES[worker.state]);

  if (!card.querySelector("footer button")) {
    const buttons = element("span", "");
    buttons.append(workerButton(worker.n, "Freeze"), workerButton(worker.n, "Kill"));
    card.querySelector("footer").append(buttons);
  }
  // Not `disabled`, which would drop the keyboard focus.
  const [freeze, kill] = card.querySelectorAll("footer button");
  freeze.setAttribute("aria-disabled", worker.state !== "running");
  kill.setAttribute("aria-disabled", worker.state === "crashed");

  const jobs = worker.jobs.map((job) => ({
    ...job,
    abandoned: worker.state !== "running" || job.from_previous_process,
  }));
  updateRows(
    card.querySelector("ul"),
    jobs.length ? jobs : [NO_JOBS[worker.state]],
    (item) => (item.id ? [item.id, item.attempt, item.abandoned, item.from_previous_process].join() : item),
    (item) => (item.id ? jobRow(item) : element("li", item, "quiet")),
  );

  const note = card.querySelector(".note");
  const after = (seconds) => serverTime + seconds * 1000;
  if (worker.state === "crashed") {
    note.replaceChildren(timer("until", after(worker.restarts_in), "Restarting in ", "Restarting"));
  } else if (worker.state === "frozen") {
    note.replaceChildren(timer("until", after(worker.wakes_in), "Wakes up in ", "Waking up"));
  } else {
    note.replaceChildren();
  }
}

// An abandoned job's process is gone or frozen. The job waits for its lease to end.
function jobRow(job) {
  const row = element("li", "");
  row.append(jobButton(job.id), element("span", job.endpoint));
  if (job.attempt > 1) row.append(element("span", `attempt ${job.attempt}`, "quiet"));
  row.append(
    job.abandoned
      ? timer("until", Date.parse(job.lease_expires_at), "lease ends in ", "lease ended")
      : timer("since", Date.parse(job.started_at)),
  );
  if (job.from_previous_process) row.append(element("small", "from previous process", "quiet"));
  return row;
}

const HEALTH = {
  healthy: ["good", "Healthy"],
  paused: ["bad", "Paused"],
  testing: ["warning", "Testing"],
};

function renderEndpoint(endpoint, askedAt) {
  const card = findCard("endpoints", endpoint.id, endpoint.name);
  if (!card.querySelector("select")) {
    card.querySelector("footer").append(behaviorMenu(endpoint));
    byId("burst-endpoint").append(new Option(endpoint.name, endpoint.id));
  }
  follow(card.querySelector("select"), endpoint.behavior, askedAt);
  setStatus(card.querySelector(".status"), ...HEALTH[endpoint.health]);
  card.querySelector("ul").replaceChildren(
    element("li", `${endpoint.in_flight} of ${endpoint.cap} sending`),
    element("li", `${endpoint.waiting} waiting`),
  );
  card.querySelector(".note").replaceChildren(
    ...(endpoint.health === "paused"
      ? [timer("until", Date.parse(endpoint.next_test_at), "Next test in ", "Test due")]
      : []),
  );
}

const EVENT_TONES = {
  killed: "bad",
  frozen: "warning",
  result_rejected: "good",
  crashed: "bad",
  paused: "bad",
  failed: "warning",
  outcome_unknown: "warning",
  recovered: "good",
  resumed: "good",
  restarted: "neutral",
};

function eventRow(event) {
  const row = element("li", "");
  const text = element("span", "");
  setStatus(text, EVENT_TONES[event.kind] ?? "neutral", event.text);
  if (event.job_id) {
    // Turn the short ID inside the text into a button.
    const id = event.job_id.slice(0, 4);
    const [before, ...rest] = event.text.split(id);
    text.lastChild.replaceWith(before, jobButton(event.job_id), rest.join(id));
  }
  row.append(element("time", new Date(event.at).toLocaleTimeString("en-GB")), text);
  return row;
}

poll();
