"use strict";

const get = id => document.getElementById(id);
const form = get("run-form");
const submit = get("submit");
const scenario = get("scenario");
const score = get("score");
const status = get("status");
const steps = {};
let mode = "mock";
let task;
let gate;

async function request(url, options) {
  const response = await fetch(url, options);
  const data = await response.json();
  if (!response.ok) throw new Error(data.error || `HTTP ${response.status}`);
  return data;
}

function announce(text, error = false) {
  if (status.textContent !== text) status.textContent = text;
  status.classList.toggle("error", error);
}

function element(tag, text, className) {
  const el = document.createElement(tag);
  el.textContent = text;
  if (className) el.className = className;
  return el;
}

function step(key, kind, title) {
  const card = element("li", "", "step");
  const state = element("div", "Waiting", "state");
  card.append(element("div", kind, "kind"), element("strong", title), state);
  get("graph").append(card);
  steps[key] = {card, state};
}

function state(key, type, text) {
  const entry = steps[key];
  entry.card.dataset.state = type;
  entry.state.textContent = text;
}

function reset() {
  for (const key of Object.keys(steps)) state(key, "waiting", "Waiting");
  get("timeline").replaceChildren();
  get("stored").hidden = true;
  get("stored").open = false;
  get("empty").hidden = false;
}

function timeline(events) {
  const list = get("timeline");
  const rendered = new Map([...list.children].map(node => [node.dataset.topic, node]));
  events.forEach(({topic, message}, i) => {
    if (rendered.has(topic)) return;
    const li = element("li", "");
    li.dataset.topic = topic;
    const details = element("details", "");
    const summary = element("summary", "");
    const stamp = element("time", new Date(message.occurred_at).toLocaleTimeString());
    stamp.dateTime = message.occurred_at;
    summary.append(stamp, element("strong", message.type), element("span", topic, "code"));
    details.append(summary, element("pre", JSON.stringify(message, null, 2)));
    li.append(details);
    list.insertBefore(li, list.children[i] || null);
  });
  get("empty").hidden = events.length > 0;
}

function render(run) {
  const messages = Object.fromEntries(run.events.map(({message}) => [message.type, message]));
  const result = messages["service.result"]?.data;
  const finish = messages["domain.finish"]?.data;
  if (messages["domain.enlist"]) state("enlist", "done", run.domain);
  if (messages["service.dispatch"]) state("task", "active", "Dispatched");
  if (result?.outcome === "success") state("task", "done", `Score ${result.facts.lex_score}`);
  else if (result?.outcome === "skip") state("task", "warn", "Skipped · no result");
  else if (result?.error?.code === "timeout") state("task", "warn", "Timeout issued by engine");
  else if (result) state("task", "warn", `Error · ${result.error?.code || "unknown"}`);
  if (finish) {
    const gateStatus = finish.verdict_gate === gate.id ? "Halted here" :
      run.store?.[gate.on_pass] === true ? "Passed" : "No recorded decision";
    state("gate", "done", gateStatus);
    state("finish", "done", finish.state);
    get("stored").hidden = !run.store;
    get("stored").querySelector("pre").textContent = JSON.stringify(run.store, null, 2);
  }
  timeline(run.events);
  if (run.error) announce(run.error, true);
  else if (run.finished) announce(`Finished: ${finish.state} · ${run.domain}`);
  else announce(`Running ${run.domain}…`);
}

scenario.addEventListener("change", () => { score.disabled = scenario.value !== "success"; });
form.addEventListener("submit", async event => {
  event.preventDefault();
  submit.disabled = true;
  reset();
  announce("Enlisting synthetic domain…");
  try {
    const {id} = await request("/api/runs", {
      method: "POST",
      headers: {"Content-Type": "application/json"},
      body: JSON.stringify({domain: get("domain").value, scenario: scenario.value, score: Number(score.value || 0)}),
    });
    for (;;) {
      const run = await request(`/api/runs/${id}`);
      render(run);
      if (run.finished || run.error) break;
      await new Promise(resolve => setTimeout(resolve, 220));
    }
  } catch (error) {
    announce(error.message, true);
  } finally {
    submit.disabled = false;
  }
});

(async () => {
  try {
    const config = await request("/api/flow");
    mode = config.mock ? "MOCK ADAPTER" : "EXTERNAL ADAPTER";
    task = config.flow.nodes.find(node => node.kind === "task");
    gate = config.flow.nodes.find(node => node.kind === "gate");
    get("adapter").textContent = mode;
    get("flow-version").textContent = `FLOW ${config.flow.version.slice(0, 10)}`;
    get("scenario-control").hidden = !config.mock;
    get("score-control").hidden = !config.mock;
    if (!config.mock) score.disabled = true;
    step("enlist", "01 · INPUT", "Enlist domain");
    step("task", `02 · ${mode}`, task.service);
    step("gate", "03 · ENGINE", "Score > 0.9?");
    step("finish", "04 · STORED", "Finish domain");
    announce("Ready. Every click starts a fresh run on the isolated stack.");
    submit.disabled = false;
  } catch (error) {
    announce(error.message, true);
  }
})();
