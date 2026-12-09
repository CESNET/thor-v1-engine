"use strict";

const get = id => document.getElementById(id);
const source = get("source");
const compile = get("compile");
const restore = get("restore");
const submit = get("submit");
const service = get("service");
const scenario = get("scenario");
const score = get("score");
const statusLine = get("status");
const graph = get("graph");
const svgNs = "http://www.w3.org/2000/svg";
const cards = new Map();
const timelineRows = new Map();
let config;
let busy;
let connections = [];
let edgeLayer;
let edgeFrame;

function element(tag, text, className) {
  const item = document.createElement(tag);
  item.textContent = text;
  if (className) item.className = className;
  return item;
}

async function request(url, options) {
  const response = await fetch(url, options);
  const data = await response.json();
  if (!response.ok) throw new Error(data.error || `HTTP ${response.status}`);
  return data;
}

function post(url, data) {
  return request(url, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(data),
  });
}

function announce(text, error = false) {
  if (statusLine.textContent !== text) statusLine.textContent = text;
  statusLine.classList.toggle("error", error);
}

function compileStatus(text, tone = "") {
  const line = get("compile-status");
  if (line.textContent !== text) line.textContent = text;
  line.dataset.tone = tone;
}

function dirty() {
  return config && source.value !== config.source;
}

function mockControls() {
  const mock = config?.mock;
  const target = config?.catalog.find(entry => entry.name === service.value);
  const isClassifier = target?.kind === "classifier";
  get("service-control").hidden = !mock;
  get("scenario-control").hidden = !mock;
  get("score-control").hidden = !mock || !isClassifier || scenario.value !== "success";
  service.disabled = Boolean(busy) || !mock;
  scenario.disabled = Boolean(busy) || !mock;
  score.disabled = Boolean(busy) || get("score-control").hidden;
  get("input-hint").textContent = mock ?
    "Other mocks use their defaults." :
    "External adapter mode: mock controls are off.";
}

function syncControls() {
  source.disabled = !config || Boolean(busy);
  compile.disabled = !dirty() || Boolean(busy);
  restore.disabled = !config || Boolean(busy) || source.value === config.defaultSource;
  submit.disabled = !config || Boolean(busy) || Boolean(dirty());
  get("domain").disabled = Boolean(busy);
  mockControls();
}

function markDraft() {
  if (dirty()) compileStatus("Uncompiled edits. Compile this draft before running.", "draft");
  else compileStatus("Current source is compiled and ready.", "ok");
  syncControls();
}

function catalogField(term, values) {
  const section = element("div", "", "catalog-field");
  section.append(element("dt", term));
  const content = element("dd", "");
  content.append(...values);
  section.append(content);
  return section;
}

function knownFactOrigin(path, serviceName) {
  if (path === "dn") return "run input";
  const producers = config.catalog.filter(item => item.name !== serviceName &&
    (item.produces || []).some(produced => related(path, produced)));
  return producers.length === 1 ? producers[0].name : "";
}

function requiredFact(path, serviceName) {
  const item = element("span", "", "catalog-item");
  item.append(element("code", path));
  const origin = knownFactOrigin(path, serviceName);
  if (origin) item.append(element("span", `from ${origin}`, "fact-origin"));
  return item;
}

function showCatalog() {
  const list = get("catalog");
  list.replaceChildren();
  get("catalog-count").textContent = `${config.catalog.length} ENTRIES`;
  for (const entry of config.catalog) {
    const row = element("li", "");
    const name = element("div", "", "catalog-name");
    const kind = element("span", entry.kind, "kind");
    kind.dataset.kind = entry.kind;
    name.append(element("strong", entry.name), kind);
    row.append(name, element("p", entry.description));
    const fields = element("dl", "", "catalog-contract");
    if (entry.requires?.length) {
      fields.append(catalogField("Needs", entry.requires.map(path => requiredFact(path, entry.name))));
    }
    if (entry.produces?.length) {
      fields.append(catalogField("Writes", entry.produces.map(path => element("code", path, "catalog-item"))));
    }
    const args = Object.entries(entry.arguments || {});
    if (args.length) {
      fields.append(catalogField("Args", args.map(([name, type]) => element("code", `${name}: ${type}`, "catalog-item arg-type"))));
    }
    if (fields.childElementCount) row.append(fields);
    list.append(row);
  }

  const previous = service.value;
  const active = new Set(config.flow.nodes.filter(node => node.kind === "task").map(node => node.service));
  const controls = config.catalog.filter(entry => active.has(entry.name));
  service.replaceChildren();
  for (const entry of controls) {
    const option = element("option", entry.name);
    option.value = entry.name;
    service.append(option);
  }
  service.value = active.has(previous) ? previous : config.defaultService;
}

function outputs(node) {
  if (node.kind === "gate") return node.on_pass ? [node.on_pass] : [];
  return (node.produces || []).map(fact => node.scope ? `${node.scope}.${fact}` : fact);
}

function related(a, b) {
  return a === b || a.startsWith(`${b}.`) || b.startsWith(`${a}.`);
}

function dependencies(nodes) {
  const edges = new Map(nodes.map(node => [node.id, []]));
  for (const node of nodes) {
    for (const other of nodes) {
      if (node.id === other.id) continue;
      const settled = (node.wait_for_settled || []).includes(other.id);
      const fact = (node.wait_for_facts || []).some(need => outputs(other).some(output => related(need, output)));
      if (settled || fact) {
        edges.get(node.id).push({ from: other.id, to: node.id, gate: fact && other.kind === "gate" });
      }
    }
  }
  return edges;
}

function conditionLabel(rule) {
  if (!rule) return "";
  if (rule.op === "not") return `not (${conditionLabel(rule.operand)})`;
  if (rule.op === "any" || rule.op === "all") {
    const children = rule.operands.map(conditionLabel);
    if (children.length === 1 && !rule.key) return children[0];
    const joiner = rule.op === "any" ? " or " : " and ";
    return `${rule.key ? `${rule.op} ${rule.key}: ` : ""}(${children.join(joiner)})`;
  }
  if (rule.op !== "eval") return rule.op;
  const signs = {gt: ">", gte: "≥", lt: "<", lte: "≤", eq: "=", ne: "≠", in: "in"};
  const predicates = Object.entries(rule).flatMap(([op, value]) => {
    if (op === "exists") return [`${rule.key} ${value ? "exists" : "is absent"}`];
    return op in signs ? [`${rule.key} ${signs[op]} ${JSON.stringify(value)}`] : [];
  });
  return predicates.join(" and ") || rule.key;
}

function scheduleEdges() {
  if (edgeFrame) cancelAnimationFrame(edgeFrame);
  edgeFrame = requestAnimationFrame(drawEdges);
}

const railPitch = 9;

function routeConnections() {
  const rails = { top: [], bottom: [] };
  const gaps = new Map();
  const inputs = new Map();
  const outputs = new Map();
  const append = (map, key, item) => {
    if (!map.has(key)) map.set(key, []);
    map.get(key).push(item);
  };

  for (const edge of connections) {
    const from = cards.get(edge.from);
    const to = cards.get(edge.to);
    edge.span = to.column - from.column;
    // The compiler verifies acyclic flows; never draw a misleading backward wire.
    if (edge.span < 1) continue;

    edge.side = "direct";
    const start = { edge, direction: "out" };
    append(gaps, from.column, start);
    if (edge.span > 1) {
      // Prefer the nearest open outer band. Reuse a rail when column intervals don't overlap.
      const preference = from.row + to.row < 1 ? "top" : "bottom";
      const other = preference === "top" ? "bottom" : "top";
      const available = side => {
        const index = rails[side].findIndex(rail =>
          rail.every(([left, right]) => right < from.column || left > to.column));
        return index === -1 ? rails[side].length : index;
      };
      const preferLane = available(preference);
      const otherLane = available(other);
      edge.side = preferLane <= otherLane + 1 ? preference : other;
      edge.rail = edge.side === preference ? preferLane : otherLane;
      (rails[edge.side][edge.rail] ||= []).push([from.column, to.column]);
      append(gaps, to.column - 1, { edge, direction: "in" });
    }
    append(outputs, edge.from, edge);
    append(inputs, edge.to, edge);
  }

  const sideOrder = { top: 0, direct: 1, bottom: 2 };
  const bySide = (a, b) => sideOrder[a.side] - sideOrder[b.side];
  for (const [groups, endpoint, opposite] of [[outputs, "outPort", "to"], [inputs, "inPort", "from"]]) {
    for (const edges of groups.values()) {
      edges.sort((a, b) => bySide(a, b) || cards.get(a[opposite]).row - cards.get(b[opposite]).row);
      edges.forEach((edge, index) => { edge[endpoint] = (index + 1) / (edges.length + 1); });
    }
  }
  for (const wires of gaps.values()) {
    wires.sort((a, b) => bySide(a.edge, b.edge) ||
      (a.edge.outPort + a.edge.inPort) - (b.edge.outPort + b.edge.inPort));
    wires.forEach(({edge, direction}, index) => {
      edge[direction === "out" ? "outLane" : "inLane"] = (index + 1) / (wires.length + 1);
    });
  }

  for (const side of ["top", "bottom"]) {
    graph.style.setProperty(`--rail-${side}`, `${rails[side].length ? 5 + railPitch * rails[side].length : 0}px`);
  }
}

function orthogonalPath(points) {
  function approach([x, y], [toX, toY]) {
    const distance = Math.abs(toX - x) + Math.abs(toY - y);
    const ratio = distance ? Math.min(5 / distance, 0.45) : 0;
    return [x + (toX - x) * ratio, y + (toY - y) * ratio];
  }
  let path = `M ${points[0].join(" ")}`;
  for (let i = 1; i + 1 < points.length; i++) {
    const here = points[i];
    path += ` L ${approach(here, points[i - 1]).join(" ")} Q ${here.join(" ")} ${approach(here, points[i + 1]).join(" ")}`;
  }
  const [x, y] = points.at(-1);
  // A bevel at the destination makes the dependency direction visible even on crossing wires.
  return `${path} L ${x} ${y} M ${x - 6} ${y - 3.5} L ${x} ${y} L ${x - 6} ${y + 3.5}`;
}

function drawEdges() {
  edgeFrame = undefined;
  if (!edgeLayer || !cards.size) return;
  const origin = graph.getBoundingClientRect();
  if (!origin.width) return;
  edgeLayer.setAttribute("viewBox", `0 0 ${origin.width} ${origin.height}`);
  edgeLayer.replaceChildren();

  // Layout reads are batched before replacing the SVG paths.
  const rects = new Map([...cards].map(([id, item]) => [id, item.card.getBoundingClientRect()]));
  const columns = [...graph.querySelectorAll(".graph-column")].map(column => column.getBoundingClientRect());
  const top = Math.min(...columns.map(rect => rect.top)) - origin.top;
  const bottom = Math.max(...[...rects.values()].map(rect => rect.bottom)) - origin.top;
  const port = (rect, slot) => rect.top - origin.top + rect.height / 2 + (slot - .5) * Math.max(0, rect.height - 20);
  const gap = (index, fraction) => {
    const offset = columns[index].right - origin.left;
    return offset + (columns[index + 1].left - columns[index].right) * fraction;
  };

  for (const edge of connections) {
    if (edge.span < 1) continue;
    const from = cards.get(edge.from);
    const to = cards.get(edge.to);
    const a = rects.get(edge.from);
    const b = rects.get(edge.to);
    const x1 = a.right - origin.left;
    const x2 = b.left - origin.left - 2;
    const y1 = port(a, edge.outPort);
    const y2 = port(b, edge.inPort);
    const exit = gap(from.column, edge.outLane);
    let points;
    if (edge.side === "direct") points = [[x1, y1], [exit, y1], [exit, y2], [x2, y2]];
    else {
      const railY = edge.side === "top" ? top - 7 - edge.rail * railPitch : bottom + 7 + edge.rail * railPitch;
      const enter = gap(to.column - 1, edge.inLane);
      points = [[x1, y1], [exit, y1], [exit, railY], [enter, railY], [enter, y2], [x2, y2]];
    }
    const line = document.createElementNS(svgNs, "path");
    line.setAttribute("class", "edge-path");
    line.setAttribute("d", orthogonalPath(points));
    line.dataset.kind = edge.gate ? "gate" : "dependency";
    line.dataset.span = edge.side === "direct" ? "adjacent" : "long";
    line.dataset.from = edge.from;
    line.dataset.to = edge.to;
    const fromState = from.card.dataset.state;
    const toState = to.card.dataset.state;
    line.dataset.state = fromState === "halt" || toState === "inactive" ? "blocked" :
      fromState === "done" && ["active", "done", "halt", "warn"].includes(toState) ? "live" : "idle";
    edgeLayer.append(line);
  }
}

function showGraph() {
  graph.replaceChildren();
  cards.clear();
  const nodes = config.flow.nodes;
  const incoming = dependencies(nodes);
  connections = [...incoming.values()].flat();
  const coordinates = new Map();

  function locate(id, visiting = new Set()) {
    if (coordinates.has(id)) return coordinates.get(id);
    if (visiting.has(id)) return { depth: 0, phase: 1 };
    const seen = new Set(visiting).add(id);
    const spot = { depth: 0, phase: 1 };
    for (const edge of incoming.get(id)) {
      const parent = locate(edge.from, seen);
      spot.depth = Math.max(spot.depth, parent.depth + 1);
      spot.phase = Math.max(spot.phase, parent.phase + Number(edge.gate));
    }
    coordinates.set(id, spot);
    return spot;
  }

  const columns = new Map();
  for (const node of nodes) {
    const {depth, phase} = locate(node.id);
    if (!columns.has(depth)) columns.set(depth, []);
    columns.get(depth).push({node, phase});
  }
  edgeLayer = document.createElementNS(svgNs, "svg");
  edgeLayer.setAttribute("class", "edges");
  edgeLayer.setAttribute("aria-hidden", "true");
  graph.append(edgeLayer);
  let columnIndex = 0;
  let previousPhase = "";
  for (const [, entries] of [...columns].sort(([a], [b]) => a - b)) {
    const phaseNumbers = [...new Set(entries.map(entry => entry.phase))].sort((a, b) => a - b);
    const allGates = entries.every(entry => entry.node.kind === "gate");
    const column = element("div", "", "graph-column");
    const label = allGates ? "Decision gate" : `Phase ${phaseNumbers.join(" / ")}`;
    const stack = element("div", "", "column-nodes");
    const heading = element("div", !allGates && label === previousPhase ? "" : label, "column-label");
    column.append(heading, stack);
    if (!allGates) previousPhase = label;

    for (const [entryIndex, {node}] of entries.entries()) {
      const definition = config.catalog.find(entry => entry.name === node.service);
      const kind = node.kind === "gate" ? "gate" : definition?.kind || "task";
      const card = element("article", "", "step");
      const badge = element("div", kind, "kind");
      badge.dataset.kind = kind;
      const title = node.kind === "gate" ? (node.case || node.id.split(":").at(-1)).replaceAll("-", " ") :
        node.service.replace(/^demo_/, "").replaceAll("_", " ");
      card.append(badge, element("strong", title));
      if (node.kind === "gate") card.append(element("div", conditionLabel(node.condition), "condition"));
      else {
        const args = Object.entries(node.args || {});
        if (args.length) {
          const values = element("div", "", "task-args");
          values.setAttribute("aria-label", "Compiled arguments");
          values.append(...args.map(([name, value]) => element("code", `${name} = ${JSON.stringify(value)}`)));
          card.append(values);
        }
        if (node.timeout_ms) card.append(element("div", `${node.timeout_ms / 1000}s deadline`, "condition"));
      }
      const waits = incoming.get(node.id).map(edge => edge.from).join(", ");
      card.title = waits ? `${node.id} · dependencies: ${waits}` : node.id;
      const report = element("div", "Waiting", "state");
      card.append(report);
      stack.append(card);
      cards.set(node.id, {card, report, column: columnIndex, row: (entryIndex + .5) / entries.length});
    }
    graph.append(column);
    columnIndex++;
  }
  routeConnections();

  get("flow-version").textContent = `FLOW ${config.flow.version.slice(0, 10)}`;
  get("artifact").hidden = false;
  get("artifact").querySelector("pre").textContent = JSON.stringify(config.flow, null, 2);
  scheduleEdges();
}

function graphState(id, state, text) {
  const item = cards.get(id);
  if (!item) return;
  item.card.dataset.state = state;
  if (item.report.textContent !== text) item.report.textContent = text;
}

function clearRun() {
  for (const id of cards.keys()) graphState(id, "idle", "Waiting");
  get("timeline").replaceChildren();
  timelineRows.clear();
  get("stored").hidden = true;
  get("stored").open = false;
  get("empty").hidden = false;
  get("trace-count").textContent = "";
  scheduleEdges();
}

function timeline(events) {
  const list = get("timeline");
  events.forEach(({topic, message, key}, index) => {
    const record = key || `${topic}:${message.id}`;
    let row = timelineRows.get(record);
    if (!row) {
      row = element("li", "");
      const detail = element("details", "", "payload");
      const summary = element("summary", "");
      const stamp = element("time", new Date(message.occurred_at).toLocaleTimeString());
      stamp.dateTime = message.occurred_at;
      summary.append(stamp, element("strong", message.type));
      if (message.data.node_id) summary.append(element("span", message.data.node_id, "trace-node code"));
      summary.append(element("span", topic, "code"));
      detail.append(summary, element("pre", JSON.stringify(message, null, 2)));
      row.append(detail);
      timelineRows.set(record, row);
    }
    if (list.children[index] !== row) list.insertBefore(row, list.children[index] || null);
  });
  get("empty").hidden = events.length > 0;
  get("trace-count").textContent = events.length ? `${events.length} RECORDS` : "";
}

function formatFacts(facts) {
  const entries = Object.entries(facts || {});
  if (!entries.length) return "Returned";
  const scoreEntry = entries.find(([key, value]) => key.endsWith("score") && typeof value === "number");
  if (scoreEntry) return `Score ${scoreEntry[1]}`;
  return `${entries.length} ${entries.length === 1 ? "fact" : "facts"} returned`;
}

function render(run) {
  const dispatches = new Map();
  const results = new Map();
  let finish;
  for (const {message} of run.events) {
    const {type, data} = message;
    if (type === "domain.finish") finish = data;
    if (type === "service.dispatch") dispatches.set(data.node_id, data);
    if (type === "service.result") results.set(data.node_id, data);
  }

  for (const node of config.flow.nodes) {
    const settled = run.store?.settled?.[node.id];
    const result = results.get(node.id);
    if (node.kind === "gate" && finish?.verdict_gate === node.id) graphState(node.id, "halt", "Halted here");
    else if (node.kind === "gate" && run.store?.[node.on_pass] === true) graphState(node.id, "done", "Passed");
    else if (!finish && node.kind === "gate" &&
      connections.some(edge => edge.gate && edge.from === node.id && dispatches.has(edge.to))) {
      // A dispatch that required the gate's pass fact is evidence of a pass. The terminal store confirms it.
      graphState(node.id, "done", "Passed · downstream dispatched");
    }
    else if (result?.error?.code === "timeout") graphState(node.id, "warn", "Timed out by engine");
    else if (result?.outcome === "skip") graphState(node.id, "warn", "Skipped · no result");
    else if (settled?.status === "skipped") graphState(node.id, "warn", "Skipped · unmet dependency");
    else if (settled?.status === "failed" || (result && result.outcome !== "success")) {
      graphState(node.id, "warn", `Failed${result?.error?.code ? ` · ${result.error.code}` : ""}`);
    } else if (result?.outcome === "success") graphState(node.id, "done", formatFacts(result.facts));
    else if (settled?.status === "done") graphState(node.id, "done", "Settled");
    else if (dispatches.has(node.id) && finish?.state === "halted") graphState(node.id, "inactive", "Unsettled at halt");
    else if (dispatches.has(node.id)) graphState(node.id, "active", "Dispatched");
    else if (finish?.state === "halted") graphState(node.id, "inactive", "Not run · halted upstream");
    else if (run.finished) graphState(node.id, "inactive", "Not run");
  }

  timeline(run.events);
  if (run.store) {
    get("stored").hidden = false;
    get("stored").querySelector("pre").textContent = JSON.stringify(run.store, null, 2);
  }
  if (run.error) announce(run.error, true);
  else if (run.finished && finish) {
    const state = finish.state === "halted" ? `Halted${finish.verdict ? ` · ${finish.verdict}` : ""}` : "Finished · exhausted";
    announce(`${state} · ${run.domain}`);
  } else announce(`Running ${run.domain}…`);
  scheduleEdges();
}

function selectConfig(next) {
  config = next;
  source.value = config.source;
  get("adapter").textContent = config.mock ? "SYNTHETIC MOCKS" : "EXTERNAL ADAPTER";
  showCatalog();
  showGraph();
  clearRun();
  announce("Ready to run the compiled flow.");
  markDraft();
}

source.addEventListener("input", markDraft);
restore.addEventListener("click", () => {
  source.value = config.defaultSource;
  markDraft();
  source.focus();
});
service.addEventListener("change", mockControls);
scenario.addEventListener("change", mockControls);
new ResizeObserver(scheduleEdges).observe(graph);

get("compile-form").addEventListener("submit", async event => {
  event.preventDefault();
  if (busy || !dirty()) return;
  busy = "compile";
  syncControls();
  compileStatus("Compiling KFC…");
  try {
    selectConfig(await post("/api/compile", {source: source.value}));
  } catch (error) {
    compileStatus(`Compile failed. Previous graph is unchanged.\n${error.message}`, "error");
  } finally {
    busy = undefined;
    syncControls();
  }
});

get("run-form").addEventListener("submit", async event => {
  event.preventDefault();
  if (busy || !config || dirty()) return;
  const payload = {
    domain: get("domain").value,
    service: config.mock ? service.value : config.defaultService,
    scenario: config.mock ? scenario.value : "success",
    score: score.disabled ? 0 : Number(score.value),
  };
  busy = "run";
  syncControls();
  clearRun();
  announce("Enlisting synthetic domain…");
  const version = config.flow.version;
  try {
    const {id} = await post("/api/runs", payload);
    for (;;) {
      const run = await request(`/api/runs/${id}`);
      if (run.flowVersion && run.flowVersion !== version) {
        throw new Error("The compiled flow changed in another window. Reload to see the active graph.");
      }
      render(run);
      if (run.finished || run.error) break;
      await new Promise(resolve => setTimeout(resolve, 220));
    }
  } catch (error) {
    announce(error.message, true);
  } finally {
    busy = undefined;
    syncControls();
  }
});

(async () => {
  try {
    selectConfig(await request("/api/flow"));
  } catch (error) {
    announce(error.message, true);
    compileStatus(error.message, "error");
  }
})();
