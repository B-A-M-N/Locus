// The batch inference surface.
//
// It owns the batch composer and the batch job views: the asynchronous
// inference jobs the gateway accepted and what became of them.

import {
  $, badge, cell, count, duration, emptyRow, integerFmt, numberFmt, setNotice,
  state, text, time, toneFor,
} from "./state.js";
import { api, query } from "./api.js";

// Usage figures carry explicit provenance (known/estimated/unknown). An
// unknown or estimated value is never rendered as a bare known number:
// unknown prints "unknown", an estimate is visibly prefixed with "~".
export function batchUsageText(figure) {
  if (!figure || typeof figure !== "object") return "unknown";
  const prov = figure.provenance;
  const val = figure.value;
  if (prov === "unknown" || val === null || val === undefined) return "unknown";
  if (prov === "estimated") return "~" + integerFmt.format(Number(val));
  if (prov === "known") return integerFmt.format(Number(val));
  return "unknown";
}

export function batchCostText(figure) {
  const value = batchUsageText(figure);
  if (value === "unknown") return "unknown";
  return "$" + value;
}

export function batchStateLabel(state) {
  const labels = {
    pending: "PENDING — WAITING FOR EXECUTOR",
    queued: "QUEUED",
    running: "RUNNING",
    completed: "COMPLETED",
    failed: "FAILED",
    cancelled: "CANCELLED",
    uncertain: "UNCERTAIN — NEEDS RECONCILIATION",
  };
  return labels[String(state || "").toLowerCase()] || String(state || "unknown").split("_").join(" ").toUpperCase();
}

// ---- Batch composer (preview, validate, submit) -----------------------
let batchComposerRequests = null;

export function batchComposerError(message) {
  const el = $("batch-composer-message");
  el.className = "form-message error"; el.textContent = message;
  $("batch-submit").disabled = true;
  $("batch-preview-output").textContent = "";
  batchComposerRequests = null;
}

export async function batchComposerParse() {
  const form = $("batch-composer-form");
  const formData = new FormData(form);
  const provider = String(formData.get("provider") || "").trim();
  const environment = String(formData.get("environment") || "").trim();
  const account = String(formData.get("account") || "").trim();
  const model = String(formData.get("model") || "").trim();
  const mode = String(formData.get("mode") || "gateway_managed");
  const idempotencyKey = String(formData.get("idempotency_key") || "").trim();
  if (!provider || !environment || !account || !model) {
    batchComposerError("Provider, route/environment, account, and model are required.");
    return null;
  }
  let requests = null;
  const fileInput = form.elements.namedItem("jsonl");
  const file = fileInput && fileInput.files && fileInput.files[0];
  if (file) {
    const text = await file.text();
    const lines = text.split(/\r?\n/).map((l) => l.trim()).filter(Boolean);
    try {
      requests = lines.map((l) => JSON.parse(l));
    } catch (error) {
      batchComposerError(`JSONL import failed: ${error.message}`);
      return null;
    }
  } else {
    const raw = String(formData.get("requests") || "").trim();
    if (!raw) { batchComposerError("Paste a JSON array of requests or import a JSONL file."); return null; }
    try {
      requests = JSON.parse(raw);
    } catch (error) {
      batchComposerError(`Requests JSON is invalid: ${error.message}`);
      return null;
    }
  }
  if (!Array.isArray(requests) || !requests.length) {
    batchComposerError("Requests must be a non-empty JSON array.");
    return null;
  }
  if (requests.some((r) => !r || typeof r !== "object" || Array.isArray(r))) {
    batchComposerError("Every request must be a JSON object.");
    return null;
  }
  // Inject the selected model into requests that do not name one, so a
  // single targeted job always executes the intended model.
  requests = requests.map((r) => (r.model ? r : { ...r, model }));
  const totalBytes = new TextEncoder().encode(JSON.stringify(requests)).length;
  if (totalBytes > 16 * 1024 * 1024) {
    batchComposerError("Requests exceed the 16MB submission bound.");
    return null;
  }
  for (const r of requests) {
    const size = new TextEncoder().encode(JSON.stringify(r)).length;
    if (size > 1_000_000) {
      batchComposerError("Each request must be at most 1MB serialized.");
      return null;
    }
  }
  batchComposerRequests = { provider, environment, account, model, mode, idempotencyKey, requests };
  $("batch-composer-message").className = "form-message";
  $("batch-composer-message").textContent = "";
  $("batch-preview-output").textContent =
    `Preview: ${requests.length} request(s) · provider ${provider} · route ${environment} · account ${account} · model ${model} · mode ${mode} · ${totalBytes} bytes total. Contents are not shown or stored.`;
  $("batch-submit").disabled = false;
  return batchComposerRequests;
}

export async function submitBatchComposer(event) {
  event.preventDefault();
  const parsed = batchComposerRequests || await batchComposerParse();
  if (!parsed) return;
  if (!window.confirm(`Submit batch job: ${parsed.requests.length} request(s) to ${parsed.provider}/${parsed.account} (${parsed.model}) via ${parsed.environment}?`)) return;
  const body = {
    provider: parsed.provider,
    environment: parsed.environment,
    account: parsed.account,
    mode: parsed.mode,
    requests: parsed.requests,
  };
  if (parsed.idempotencyKey) body.idempotency_key = parsed.idempotencyKey;
  const msg = $("batch-composer-message");
  msg.className = "form-message"; msg.textContent = "Submitting…";
  try {
    const result = await api("/api/batches", {
      method: "POST", headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
    });
    msg.className = "form-message success";
    msg.textContent = `Submitted job ${String(result.job_id || "").slice(0, 12)} — state ${text(result.status, "pending")}. It is pending until the executor starts it.`;
    $("batch-submit").disabled = true;
    await loadBatches(true);
  } catch (error) { msg.className = "form-message error"; msg.textContent = error.message; }
}
// ---- Batch inference job views -----------------------------------------
// Jobs come from the gateway's batch control endpoint (observational read)
// under the same authenticated session as every other operator view.

// ---- Batch inference job views -----------------------------------------
// Jobs come from the gateway's batch control endpoint (observational read)
// under the same authenticated session as every other operator view.
export async function loadBatches(reset) {
  if (reset) { state.batchCursor = null; state.batchMore = false; }
  const q = query({ limit: 50, cursor: state.batchCursor || "" });
  const result = await api(`/api/batches?${q}`);
  const tbody = $("batch-rows");
  if (reset) tbody.replaceChildren();
  (result.jobs || []).forEach((job) => tbody.append(renderBatchRow(job)));
  if (!tbody.children.length) emptyRow(tbody, 11, "No batch jobs.");
  state.batchMore = Boolean(result.has_more);
  state.batchCursor = result.next_cursor || null;
  $("batch-more").disabled = !state.batchMore;
  const total = Number(result.count) || 0;
  $("batch-pagination-note").textContent = state.batchMore
    ? `${total} listed · more available`
    : `${total} job${total === 1 ? "" : "s"}`;
  $("batches-status").textContent = result.enabled ? "Enabled" : "Disabled by policy";
  $("batches-meta").textContent = result.enabled
    ? `Batch inference enabled · default mode ${text(result.mode)}`
    : `Batch inference is disabled by policy`;
}

export function renderBatchRow(job) {
  const row = document.createElement("tr");
  row.dataset.job = job.job_id;
  cell(row, text(job.job_id, "—").slice(0, 12));
  cell(row, text(job.client, "—"));
  cell(row, [job.provider, job.account].filter(Boolean).join("/") || "—");
  cell(row, text(job.mode, "—"));
  const st = document.createElement("td");
  st.append(badge(batchStateLabel(job.state), toneFor(job.state)));
  row.append(st);
  cell(row, count(job.request_count));
  const results = job.results || {};
  cell(row, `${count(results.completed)} / ${count(results.total)} done`);
  cell(row, batchUsageText(job.usage && job.usage.input_tokens), "mono");
  cell(row, batchCostText(job.usage && job.usage.cost_usd), "mono");
  cell(row, time(job.created_at));
  const act = document.createElement("td");
  const view = document.createElement("button");
  view.type = "button"; view.className = "button secondary"; view.textContent = "View";
  view.addEventListener("click", () => loadBatchDetail(job.job_id));
  act.append(view);
  row.append(act);
  return row;
}

export async function loadBatchDetail(id) {
  $("batch-detail-meta").textContent = `Loading ${id.slice(0, 12)}…`;
  try {
    const result = await api(`/api/batches/${encodeURIComponent(id)}`);
    renderBatchDetail(result.job || result);
  } catch (error) {
    $("batch-detail-meta").textContent = "Could not load job detail.";
    $("batch-detail").replaceChildren(); const node = document.createElement("div");
    node.className = "empty-state"; node.textContent = error.message; $("batch-detail").append(node);
  }
}

export function renderBatchDetail(job) {
  const host = $("batch-detail"); host.replaceChildren();
  const summary = document.createElement("p");
  summary.className = "coverage-strip";
  const results = job.result_summary || job.results || {};
  summary.textContent = [
    `State ${batchStateLabel(job.state)}`,
    `Mode ${text(job.mode, "—")}`,
    `${count(results.total)} request${results.total === 1 ? "" : "s"}`,
    `completed ${count(results.completed)} failed ${count(results.failed)} uncertain ${count(results.uncertain)} cancelled ${count(results.cancelled)}`,
    job.cancel_requested ? "cancellation requested" : null,
  ].filter(Boolean).join(" · ");
  host.append(summary);
  const usage = job.usage || {};
  const usageTable = document.createElement("table"); usageTable.className = "usage-table";
  const head = document.createElement("thead"); const hr = document.createElement("tr");
  ["Input tokens", "Output tokens", "Cost"].forEach((h) => { const th = document.createElement("th"); th.textContent = h; hr.append(th); });
  head.append(hr); usageTable.append(head);
  const body = document.createElement("tbody"); const tr = document.createElement("tr");
  [usage.input_tokens, usage.output_tokens, usage.cost_usd].forEach((fig) => {
    const td = document.createElement("td");
    const v = document.createElement("div"); v.textContent = fig && fig.provenance === "known" ? count(fig.value) : batchUsageText(fig);
    const p = document.createElement("div"); p.className = "footnote"; p.textContent = `provenance ${text(fig && fig.provenance, "unknown")}`;
    td.append(v, p); tr.append(td);
  });
  body.append(tr); usageTable.append(body); host.append(usageTable);
  const actions = document.createElement("div"); actions.className = "form-actions";
  const cancel = document.createElement("button"); cancel.type = "button"; cancel.className = "button secondary";
  cancel.textContent = ["pending", "queued", "running", "uncertain"].includes(job.state) ? "Cancel job" : "Job is terminal";
  if (!["pending", "queued", "running", "uncertain"].includes(job.state)) cancel.disabled = true;
  cancel.addEventListener("click", () => cancelBatch(job.job_id));
  actions.append(cancel);
  const exportBtn = document.createElement("button"); exportBtn.type = "button"; exportBtn.className = "button secondary";
  exportBtn.textContent = "Export results (JSON)"; exportBtn.addEventListener("click", () => exportBatch(job));
  actions.append(exportBtn);
  host.append(actions);
  if (results.total > 0) {
    const outcomes = document.createElement("div"); outcomes.className = "table-scroll";
    const table = document.createElement("table");
    const thead = document.createElement("thead"); const thr = document.createElement("tr");
    ["#", "Outcome", "Status", "Provider", "Model", "Duration", "Usage"].forEach((h) => { const th = document.createElement("th"); th.textContent = h; thr.append(th); });
    thead.append(thr); table.append(thead);
    const tb = document.createElement("tbody");
    (job.results || []).forEach((r) => {
      const trw = document.createElement("tr");
      const d = document.createElement("td"); d.textContent = r.index; trw.append(d);
      const os = document.createElement("td"); os.append(badge(batchStateLabel(r.outcome), toneFor(r.outcome))); trw.append(os);
      const s = document.createElement("td"); s.textContent = r.status; trw.append(s);
      const p = document.createElement("td"); p.textContent = text(r.provider, "—"); trw.append(p);
      const m = document.createElement("td"); m.textContent = text(r.model, "—"); trw.append(m);
      const du = document.createElement("td"); du.textContent = duration(r.duration_ms); trw.append(du);
      const u = document.createElement("td"); u.textContent = batchUsageText(r.usage && r.usage.input_tokens); trw.append(u);
      tb.append(trw);
    });
    table.append(tb); outcomes.append(table); host.append(outcomes);
    if (job.results_truncated) { const n = document.createElement("p"); n.className = "footnote"; n.textContent = "Only the newest per-request results are shown."; host.append(n); }
  }
  const frag = document.createElement("p"); frag.className = "footnote";
  frag.textContent = `Job ${text(job.job_id)}${job.cancel_requested ? " · cancellation requested — will reconcile at the next execution boundary" : ""}`;
  host.append(frag);
}

export async function cancelBatch(id) {
  if (!window.confirm(`Cancel batch job ${id.slice(0, 12)}? A running or uncertain job is flagged for cancellation and reconciled; it is never assumed silently cancelled.`)) return;
  try {
    const result = await api(`/api/batches/${encodeURIComponent(id)}/cancel`, { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify({}) });
    setNotice(result.action === "cancelled"
      ? `Batch job ${id.slice(0, 12)} cancelled.`
      : result.action === "cancellation_requested"
        ? `Cancellation requested for ${id.slice(0, 12)}; it will reconcile before completing.`
        : `Batch job ${id.slice(0, 12)} is ${text(result.state, result.action)}.`, result.action !== "cancelled");
    await loadBatches(true); await loadBatchDetail(id);
  } catch (error) { setNotice(error.message, true); }
}

export function exportBatch(job) {
  const payload = JSON.stringify({ schema_version: 1, job }, null, 2);
  const blob = new Blob([payload], { type: "application/json" });
  const url = URL.createObjectURL(blob);
  const a = document.createElement("a"); a.href = url; a.download = `batch-${job.job_id || "job"}.json`;
  document.body.append(a); a.click(); a.remove(); setTimeout(() => URL.revokeObjectURL(url), 1000);
}
