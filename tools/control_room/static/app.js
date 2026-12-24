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

function killButton(n) {
  const button = element("button", "Kill");
  button.type = "button";
  button.setAttribute("aria-label", `Kill worker ${n}`);
  button.addEventListener("click", () => {
    if (button.getAttribute("aria-disabled") === "true") return;
    // Shows at once that the click worked. The next poll sets it from the real state.
    button.setAttribute("aria-disabled", "true");
    act(`workers/${n}/kill`);
  });
  return button;
}

// --- Countdowns ---

// A timer is an element with the server time it counts to or from. The text is updated
// between polls, so it moves smoothly.
function timer(kind, time, before = "", after = "") {
  const node = element("span", "", "timer");
  Object.assign(node.dataset, { kind, time, before, after });
  updateTimer(node);
  return node;
}

function updateTimer(node) {
  const { kind, time, before, after } = node.dataset;
  const ms = kind === "until" ? time - serverNow() : serverNow() - time;
  node.textContent = kind === "until" && ms <= 0
    ? after
    : `${before}${(Math.max(0, ms) / 1000).toFixed(1)} s`;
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
  byId("events").replaceChildren(...stats.events.map(eventRow));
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

const WORKER_STATES = { running: ["good", "Running"], crashed: ["bad", "Crashed"] };

function renderWorker(worker) {
  const card = findCard("workers", worker.n, `Worker ${worker.n}`);
  setStatus(card.querySelector(".status"), ...WORKER_STATES[worker.state]);

  const crashed = worker.state === "crashed";
  if (!card.querySelector("button")) card.querySelector("footer").append(killButton(worker.n));
  // Not `disabled`, which would drop the keyboard focus.
  card.querySelector("button").setAttribute("aria-disabled", crashed);

  const rows = worker.jobs.map((job) => jobRow(job, crashed || job.from_previous_process));
  if (!rows.length) rows.push(element("li", crashed ? "No jobs left behind" : "Idle", "quiet"));
  card.querySelector("ul").replaceChildren(...rows);

  card.querySelector(".note").replaceChildren(
    ...(crashed
      ? [timer("until", serverTime + worker.restarts_in * 1000, "Restarting in ", "Restarting")]
      : []),
  );
}

// An abandoned job's process is gone. The job waits for its lease to end.
function jobRow(job, abandoned) {
  const row = element("li", "");
  row.append(element("code", job.id.slice(0, 4)), element("span", job.endpoint));
  if (job.attempt > 1) row.append(element("span", `attempt ${job.attempt}`, "quiet"));
  row.append(
    abandoned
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
  row.append(element("time", new Date(event.at).toLocaleTimeString("en-GB")), text);
  return row;
}

poll();
