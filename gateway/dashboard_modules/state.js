// The dashboard's shared foundation.
//
// It owns ONE thing: the state every panel reads and writes, plus the
// stateless primitives (DOM lookup, formatters, badges, panel status) that
// every panel uses. It holds no limit, no policy and no fetch logic.
//
// The `app` object is the late-bound hook registry: the entry module
// (gateway/dashboard.js) assigns the real `refresh` and `changeView`
// implementations at start-up, so a panel can trigger a refresh or a view
// change without importing the composition root that imports the panel.

export const $ = (id) => document.getElementById(id);

export const state = {
  view: "overview", window: "15m", overview: null, generation: null,
  settings: {}, dirty: new Set(), requestCursor: null, requestMore: false,
  seriesByView: {},
  provider: "", model: "", outcome: "", sourceIp: "", caller: "",
  busy: false, latest: null,
  panelLoadedAt: {}, gatewayStatusConnected: null, resourceSucceeded: false,
  dashboardEverSucceeded: false,
  refreshAgain: false,
  refreshSuccesses: 0,
  evidenceNotices: {},
  authenticated: false, policyGeneration: null, policyDirty: false,
  clientKeyEnvDirty: false,
  liveSource: null, liveSnapshot: null, liveLastReceived: 0,
  liveEventLastReceived: 0, liveFeedConnected: false,
  batchCursor: null, batchMore: false, batchPolicyGeneration: null,
};

export const settingFields = [
  "max_concurrent_per_client", "max_concurrent_per_credential",
  "max_concurrent_per_model", "model_max_concurrent",
  "max_queue_wait_seconds", "circuit_breaker_threshold",
  "max_retries_small", "max_retries_medium", "max_retries_large",
  "max_retries_very_large",
];

export const pageCopy = {
  overview: ["Overview", "A current view of traffic, capacity, provider health, and evidence."],
  traffic: ["Traffic", "Request timelines, retries, queueing, failures, and downstream delivery."],
  providers: ["Providers", "Compare provider, route, account, model, and credential evidence."],
  capacity: ["Capacity", "The limit in force for each provider target, and why it differs from the configured ceiling."],
  cache: ["Cache", "Provider-reported reuse and write evidence with honest coverage."],
  diagnostics: ["Diagnostics", "Understand denials, retries, uncertainty, and telemetry gaps."],
  settings: ["Settings", "Review active policy and explicitly apply supported changes."],
  policies: ["Policies", "Manage route availability, client access, quotas, and routing rules."],
  credentials: ["Credentials", "Rotate managed provider keys and inspect safe credential status."],
  batches: ["Batches", "Inspect asynchronous batch inference jobs and their usage provenance."],
};

export const outcomeSeries = [
  ["verified_success", "Verified success", "#55bca9"],
  ["upstream_failure", "Upstream failure", "#ef8585"],
  ["client_disconnect", "Client disconnect", "#e0b866"],
  ["uncertain_outcome", "Uncertain", "#d28bd8"],
  ["precommit_failure", "Precommit failure", "#f09b62"],
  ["delivery_failure", "Delivery failure", "#f27777"],
  ["admission_denial", "Admission denial", "#8f9db0"],
  ["other_failure", "Other failure", "#718096"],
  ["unknown", "Unknown", "#4e5d70"],
];

export const numberFmt = new Intl.NumberFormat(undefined, { maximumFractionDigits: 1 });

export const integerFmt = new Intl.NumberFormat();

export const dateFmt = new Intl.DateTimeFormat(undefined, { month: "short", day: "numeric", hour: "2-digit", minute: "2-digit" });

export function text(value, fallback = "—") {
  if (value === null || value === undefined || value === "") return fallback;
  return String(value);
}

export function count(value) {
  return Number.isFinite(Number(value)) ? integerFmt.format(Number(value)) : "—";
}

export function duration(value) {
  if (value === null || value === undefined || value === "") return "—";
  const n = Number(value);
  if (!Number.isFinite(n) || n < 0) return "—";
  return n < 1000 ? `${numberFmt.format(n)} ms` : `${numberFmt.format(n / 1000)} s`;
}

export function durationBetween(start, end) {
  if (start == null || end == null) return "—";
  const first = Number(start);
  const last = Number(end);
  return Number.isFinite(first) && Number.isFinite(last) && last >= first
    ? duration(last - first) : "—";
}

export function tokenRate(value) {
  if (value == null || value === "") return "—";
  const n = Number(value);
  return Number.isFinite(n) && n >= 0 ? `${numberFmt.format(n)} tok/s` : "—";
}

export function percent(value) {
  const n = Number(value);
  return Number.isFinite(n) && n >= 0 ? `${numberFmt.format(n * 100)}%` : "—";
}

export function time(value) {
  if (!value) return "—";
  const d = new Date(typeof value === "number" ? value * 1000 : value);
  return Number.isNaN(d.valueOf()) ? "—" : dateFmt.format(d);
}
// Usage figures carry explicit provenance (known/estimated/unknown). An
// unknown or estimated value is never rendered as a bare known number:
// unknown prints "unknown", an estimate is visibly prefixed with "~".

export function cell(row, value, className = "") {
  const td = document.createElement("td");
  td.textContent = text(value);
  if (className) td.className = className;
  row.append(td);
  return td;
}

export function emptyRow(tbody, columns, message) {
  const row = document.createElement("tr");
  const td = cell(row, message, "empty-cell");
  td.colSpan = columns;
  tbody.replaceChildren(row);
}

export function badge(label, tone = "neutral") {
  const node = document.createElement("span");
  node.className = `pill ${tone}`;
  node.textContent = text(label);
  return node;
}

export function toneFor(value) {
  const s = String(value || "").toLowerCase();
  if (["healthy", "ready", "up", "success", "complete", "hit", "miss"].includes(s)) return "good";
  if (["degraded", "unverified", "unknown", "partial", "stale", "conflict", "uncertain"].some((x) => s.includes(x))) return "warn";
  if (["unready", "down", "error", "failed", "incomplete", "denied"].some((x) => s.includes(x))) return "bad";
  return "muted";
}


export function setSignal(valueId, detailId, value, detail, tone = "muted") {
  const valueNode = $(valueId);
  valueNode.textContent = text(value);
  valueNode.className = `signal-value tone-${tone}`;
  $(detailId).textContent = text(detail, "");
}

export function setNotice(message, warning = false) {
  const node = $(warning ? "evidence-notice" : "notice");
  node.textContent = message || "";
  node.hidden = !message;
}

export function setPanelStatus(id, message, isError = false) {
  const node = $(id);
  if (!node) return;
  node.textContent = message || "";
  node.hidden = !message;
  node.classList.toggle("is-error", Boolean(message && isError));
}

export async function loadPanel(id, label, work) {
  try {
    await work();
    state.panelLoadedAt[id] = Date.now();
    state.resourceSucceeded = true;
    state.dashboardEverSucceeded = true;
    state.refreshSuccesses += 1;
    setPanelStatus(id, "");
    return true;
  } catch (error) {
    setPanelStatus(id, `${label} unavailable: ${error.message}`, true);
    return false;
  }
}

export function panelStale(id) {
  return !state.panelLoadedAt[id] || Date.now() - state.panelLoadedAt[id] >= 30000;
}

export function applyRows(rows, tbody, columns, makeRow) {
  tbody.replaceChildren();
  if (!Array.isArray(rows) || !rows.length) {
    emptyRow(tbody, columns, "No records match this window and filter."); return;
  }
  rows.forEach((entry) => tbody.append(makeRow(entry)));
}

// The composition root binds the real implementations once it has loaded.
// Until then the hooks are inert, so a panel can never call into an
// unbound function.
export const app = {
  refresh: () => Promise.resolve(),
  changeView: () => {},
};
