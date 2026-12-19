// The request surfaces.
//
// It owns the traffic page: the measured time series, the request list, the
// request detail evidence, the caller attribution and the client-asserted
// activity correlation.

import {
  $, applyRows, badge, cell, count, duration, durationBetween, emptyRow,
  loadPanel, numberFmt, outcomeSeries, panelStale, percent, state, text,
  time, tokenRate, toneFor,
} from "./state.js";
import { api, commonFilters, freshness, query } from "./api.js";
import { renderReadiness } from "./live.js";
import { renderLiveActivity } from "./capacity.js";

export function requestRow(item, full = false) {
  const row = document.createElement("tr");
  row.dataset.requestId = text(item.request_id || item.logical_request_id, "");
  cell(row, time(item.timestamp ?? item.timestamp_completed));
  if (full) cell(row, `${text(item.caller_identity, "unknown")} · ${text(item.caller_identity_mode, "unknown")}`);
  if (full) {
    const ip = item.source_ip
      ? `${item.source_ip} · ${text(item.source_ip_evidence, "unknown")}`
      : `unknown · ${text(item.source_ip_evidence, "unknown")}`;
    const host = item.client_machine_label
      ? `${item.client_machine_label} · ${text(item.client_machine_evidence, "unknown")}`
      : "original machine unknown";
    cell(row, `${ip}; ${host}`);
  }
  cell(row, item.provider);
  cell(row, item.model);
  const outcome = item.outcome || item.final_gateway_outcome;
  if (full) {
    const input = item.input_tokens == null
      ? `est ${item.estimated_input_tokens == null ? "unknown" : count(item.estimated_input_tokens)}`
      : `reported ${count(item.input_tokens)} · est ${item.estimated_input_tokens == null ? "unknown" : count(item.estimated_input_tokens)} · uncached ${item.uncached_input_tokens == null ? "unknown" : count(item.uncached_input_tokens)}`;
    cell(row, input);
    cell(row, item.cached_input_tokens == null
      ? `unknown · ${text(item.cache_read_provenance, "absent")}`
      : `${count(item.cached_input_tokens)} · ${text(item.cache_read_provenance, "unknown")}`);
  }
  const outcomeCell = document.createElement("td"); outcomeCell.append(badge(outcome, toneFor(outcome))); row.append(outcomeCell);
  cell(row, duration(item.duration_ms));
  if (full) {
    cell(row, duration(item.admission_wait_ms));
    cell(row, duration(item.upstream_service_ms));
    cell(row, text(item.delivery_outcome || item.downstream_outcome || item.downstream_status));
  }
  cell(row, item.latency_classification || "UNKNOWN");
  cell(row, item.attempt_count ?? item.physical_attempt_count);
  row.addEventListener("click", () => showRequest(row.dataset.requestId));
  return row;
}

export async function loadSeries(canvasId, metaId) {
  const params = query({ ...commonFilters() });
  const result = await api(`/api/timeseries?${params}`);
  const buckets = result.buckets || [];
  state.seriesByView[canvasId] = buckets;
  drawSeries($(canvasId), buckets, $(canvasId + "-tooltip"));
  renderOutcomeTable(canvasId + "-data", buckets);
  if (canvasId === "traffic-chart") {
    drawQueueSeries($("traffic-latency-chart"), buckets, $("traffic-latency-tooltip"));
    renderLatencyTable("traffic-latency-data", buckets);
  }
  const win = result.measurement_window || {};
  $(metaId).textContent = `${result.bucket_seconds ? `${count(result.bucket_seconds)} sec buckets` : "Aligned buckets"} · ${time(win.start)} – ${time(win.end)}`;
  freshness(result.completeness);
}

export function drawSeries(canvas, buckets, tooltip) {
  const rect = canvas.getBoundingClientRect();
  const ratio = window.devicePixelRatio || 1;
  canvas.width = Math.max(1, Math.floor(rect.width * ratio));
  canvas.height = Math.max(1, Math.floor(rect.height * ratio));
  const ctx = canvas.getContext("2d");
  ctx.setTransform(ratio, 0, 0, ratio, 0, 0);
  const w = rect.width, h = rect.height, pad = { l: 42, r: 8, t: 12, b: 28 };
  ctx.clearRect(0, 0, w, h);
  ctx.font = "10px system-ui"; ctx.lineWidth = 1;
  const max = Math.max(1, ...buckets.map((b) => outcomeSeries.reduce(
    (sum, [key]) => sum + Number((b.outcomes || {})[key] || 0), 0)));
  const tickStep = max <= 4 ? 1 : Math.ceil(max / 4);
  const tickMax = Math.ceil(max / tickStep) * tickStep;
  for (let value = 0; value <= tickMax; value += tickStep) {
    const y = pad.t + (h - pad.t - pad.b) * (1 - value / tickMax);
    ctx.strokeStyle = "#344154";
    ctx.beginPath(); ctx.moveTo(pad.l, y); ctx.lineTo(w - pad.r, y); ctx.stroke();
    ctx.fillStyle = "#a8b2c2"; ctx.textAlign = "right";
    ctx.fillText(String(value), pad.l - 7, y + 3);
  }
  if (!buckets.length) {
    ctx.textAlign = "center"; ctx.fillStyle = "#829286"; ctx.fillText("No indexed measurements in this window", w / 2, h / 2); return;
  }
  const usableW = w - pad.l - pad.r, usableH = h - pad.t - pad.b;
  const slot = usableW / buckets.length, bw = Math.max(2, Math.min(16, slot * .56));
  buckets.forEach((bucket, i) => {
    const x0 = pad.l + slot * i + (slot - bw) / 2;
    let yBottom = pad.t + usableH;
    outcomeSeries.forEach(([field, _label, color]) => {
      const value = Math.max(0, Number((bucket.outcomes || {})[field] || 0));
      const barH = usableH * value / tickMax;
      if (barH > 0) {
        ctx.fillStyle = color; ctx.globalAlpha = .94;
        ctx.fillRect(x0, yBottom - barH, Math.max(1, bw - 1), barH);
        yBottom -= barH;
      }
    });
  });
  ctx.globalAlpha = 1; ctx.textAlign = "left";
  const first = time(buckets[0].timestamp); const last = time(buckets[buckets.length - 1].timestamp);
  ctx.fillStyle = "#a8b2c2"; ctx.fillText(first, pad.l, h - 5); ctx.textAlign = "right"; ctx.fillText(last, w - pad.r, h - 5);
  canvas.onpointermove = (event) => {
    if (!tooltip || !buckets.length) return;
    const bounds = canvas.getBoundingClientRect();
    const x = event.clientX - bounds.left - pad.l;
    const index = Math.max(0, Math.min(buckets.length - 1,
      Math.floor(x / Math.max(1, usableW) * buckets.length)));
    const bucket = buckets[index];
    const breakdown = outcomeSeries.map(([key, label]) => `${label} ${count((bucket.outcomes || {})[key])}`).join(" · ");
    tooltip.textContent = `${time(bucket.timestamp)} · ${breakdown} · ${count(bucket.unknown_queue_requests)} queue status unknown`;
  };
  canvas.onpointerleave = () => {
    if (tooltip) tooltip.textContent = "Hover over a time bucket to inspect its measured values.";
  };
}

export function drawQueueSeries(canvas, buckets, tooltip) {
  if (!canvas) return;
  const rect = canvas.getBoundingClientRect();
  const ratio = window.devicePixelRatio || 1;
  canvas.width = Math.max(1, Math.floor(rect.width * ratio));
  canvas.height = Math.max(1, Math.floor(rect.height * ratio));
  const ctx = canvas.getContext("2d");
  ctx.setTransform(ratio, 0, 0, ratio, 0, 0);
  const w = rect.width, h = rect.height, pad = { l: 48, r: 10, t: 12, b: 28 };
  ctx.clearRect(0, 0, w, h);
  ctx.font = "10px system-ui";
  const maximum = Math.max(1, ...buckets.flatMap((bucket) => [
    Number(bucket.avg_queue_wait_ms || 0), Number(bucket.avg_provider_ms || 0),
  ]));
  for (let step = 0; step <= 4; step += 1) {
    const y = pad.t + (h - pad.t - pad.b) * (1 - step / 4);
    ctx.strokeStyle = "#344154"; ctx.beginPath(); ctx.moveTo(pad.l, y); ctx.lineTo(w - pad.r, y); ctx.stroke();
    ctx.fillStyle = "#a8b2c2"; ctx.textAlign = "right";
    ctx.fillText(duration(maximum * step / 4), pad.l - 6, y + 3);
  }
  const usableW = w - pad.l - pad.r, usableH = h - pad.t - pad.b;
  const slot = usableW / Math.max(1, buckets.length);
  [["avg_queue_wait_ms", "#33c3f0"], ["avg_provider_ms", "#55bca9"]].forEach(([field, color]) => {
    ctx.strokeStyle = color; ctx.lineWidth = 1.7; ctx.beginPath();
    let started = false;
    buckets.forEach((bucket, index) => {
      const value = bucket[field] == null ? null : Number(bucket[field]);
      if (value == null || !Number.isFinite(value)) { started = false; return; }
      const x = pad.l + slot * (index + .5);
      const y = pad.t + usableH * (1 - value / maximum);
      if (!started) ctx.moveTo(x, y); else ctx.lineTo(x, y);
      started = true;
    });
    ctx.stroke();
  });
  canvas.onpointermove = (event) => {
    if (!tooltip || !buckets.length) return;
    const bounds = canvas.getBoundingClientRect();
    const x = event.clientX - bounds.left - pad.l;
    const index = Math.max(0, Math.min(buckets.length - 1,
      Math.floor(x / Math.max(1, usableW) * buckets.length)));
    const bucket = buckets[index];
    tooltip.textContent = `${time(bucket.timestamp)} · queue wait ${duration(bucket.avg_queue_wait_ms)} · admission acquisition ${duration(bucket.avg_admission_wait_ms)} · upstream service ${duration(bucket.avg_provider_ms)}`;
  };
  canvas.onpointerleave = () => {
    if (tooltip) tooltip.textContent = "Hover over a time bucket to inspect measured durations.";
  };
}

export function renderOutcomeTable(targetId, buckets) {
  const target = $(targetId);
  if (!target) return;
  const wrap = document.createElement("div"); wrap.className = "table-scroll chart-table-scroll";
  const table = document.createElement("table");
  table.setAttribute("aria-label", "Request outcome counts and queue exposure by time interval");
  const head = document.createElement("tr");
  ["Interval", ...outcomeSeries.map(([, label]) => label), "Queued", "Queue status unknown", "Denied"].forEach((label) => {
    const th = document.createElement("th"); th.scope = "col"; th.textContent = label; head.append(th);
  });
  const thead = document.createElement("thead"); thead.append(head); table.append(thead);
  const body = document.createElement("tbody");
  buckets.forEach((bucket) => {
    const row = document.createElement("tr");
    cell(row, time(bucket.timestamp));
    outcomeSeries.forEach(([key]) => cell(row, count((bucket.outcomes || {})[key]), "numeric"));
    cell(row, count(bucket.queued_requests), "numeric");
    cell(row, count(bucket.unknown_queue_requests), "numeric");
    cell(row, count(bucket.admission_denials), "numeric");
    body.append(row);
  });
  if (!buckets.length) emptyRow(body, outcomeSeries.length + 4, "No measured intervals.");
  table.append(body); wrap.append(table); target.replaceChildren(wrap);
}

export function renderLatencyTable(targetId, buckets) {
  const target = $(targetId);
  if (!target) return;
  const wrap = document.createElement("div"); wrap.className = "table-scroll chart-table-scroll";
  const table = document.createElement("table");
  table.setAttribute("aria-label", "Average queue and provider duration by time interval");
  const head = document.createElement("tr");
  ["Interval", "Average queue wait · queued", "Average admission acquisition", "Average upstream service"].forEach((label) => {
    const th = document.createElement("th"); th.scope = "col"; th.textContent = label; head.append(th);
  });
  const thead = document.createElement("thead"); thead.append(head); table.append(thead);
  const body = document.createElement("tbody");
  buckets.forEach((bucket) => {
    const row = document.createElement("tr");
    cell(row, time(bucket.timestamp));
    cell(row, duration(bucket.avg_queue_wait_ms), "numeric");
    cell(row, duration(bucket.avg_admission_wait_ms), "numeric");
    cell(row, duration(bucket.avg_provider_ms), "numeric");
    body.append(row);
  });
  if (!buckets.length) emptyRow(body, 4, "No measured intervals.");
  table.append(body); wrap.append(table); target.replaceChildren(wrap);
}

export async function loadTraffic(reset = false, poll = false) {
  const tasks = [];
  if (!poll || panelStale("traffic-live-status")) {
    tasks.push(loadPanel("traffic-live-status", "Live gateway status", async () => {
      const live = await api(`/api/overview?${query({ window: state.window })}`);
      renderReadiness(live.gateway || {});
      renderLiveActivity(live.runtime || {}, live.generated_at);
      freshness(live.completeness);
    }));
  }
  if (!poll || panelStale("traffic-chart-status")) {
    tasks.push(loadPanel("traffic-chart-status", "Traffic chart", () => loadSeries("traffic-chart", "traffic-series-meta")));
  }
  if (!poll || panelStale("traffic-muse-status")) {
    tasks.push(loadPanel("traffic-muse-status", "Muse attribution", () => loadMuseActivity()));
  }
  if (!poll || panelStale("traffic-caller-status")) {
    tasks.push(loadPanel("traffic-caller-status", "Traffic by caller", () => loadCallers()));
  }
  if (reset || !poll || panelStale("traffic-history-status")) {
    tasks.push(loadPanel("traffic-history-status", "Request history", () => loadRequests(true, false)));
  }
  await Promise.all(tasks);
}

export async function loadCallers() {
  const result = await api(`/api/overview?${query({ window: state.window })}`);
  renderCallers(result.caller_attribution || {});
  renderSourceIps(result.source_ip_attribution || {});
}

export function renderCallers(attribution) {
  const tbody = $("caller-rows");
  const rows = (attribution && attribution.callers) || [];
  if (!rows.length) {
    emptyRow(tbody, 8, "No attributed requests in this window.");
  } else {
    tbody.replaceChildren();
    rows.forEach((item) => {
      const row = document.createElement("tr");
      cell(row, text(item.caller_identity, "unattributed"));
      cell(row, text(item.caller_identity_mode, "unknown"));
      cell(row, count(item.requests), "numeric");
      cell(row, count(item.verified_success), "numeric");
      cell(row, count(item.upstream_failures), "numeric");
      cell(row, count(item.downstream_disconnects), "numeric");
      cell(row, count(item.closed_after_delivery), "numeric");
      cell(row, count(item.uncertain_outcomes), "numeric");
      tbody.append(row);
    });
  }
  const meta = $("caller-meta");
  if (meta) meta.textContent = `${count(rows.length)} calling clients${attribution.truncated ? " · list capped" : ""}`;
}

export function renderSourceIps(attribution) {
  const tbody = $("source-ip-rows");
  const rows = (attribution && attribution.sources) || [];
  if (!rows.length) {
    emptyRow(tbody, 7, "No source attribution in this window.");
    return;
  }
  tbody.replaceChildren();
  rows.forEach((item) => {
    const row = document.createElement("tr");
    cell(row, item.source_ip || "unknown");
    cell(row, item.source_ip_evidence || "unknown");
    cell(row, count(item.requests), "numeric");
    cell(row, count(item.caller_identities), "numeric");
    cell(row, count(item.authenticated_callers), "numeric");
    cell(row, count(item.physical_attempts), "numeric");
    cell(row, count(item.retries), "numeric");
    tbody.append(row);
  });
}

export async function loadMuseActivity() {
  const result = await api(`/api/muse-activity?${query({ window: state.window })}`);
  const tbody = $("muse-activity-rows");
  const rows = result.activity || [];
  if (!rows.length) {
    emptyRow(tbody, 9, "No completed requests in this window.");
  } else {
    tbody.replaceChildren();
    rows.forEach((item) => {
      const row = document.createElement("tr");
      const identity = [item.instance_id, item.session_id, item.thread_id]
        .filter(Boolean).join(" / ") || "Unattributed";
      cell(row, identity);
      cell(row, item.client_credential_reference || "—");
      cell(row, item.request_count);
      cell(row, `${count(item.reported_input_tokens)} (${count(item.reported_input_token_requests)} reported)`);
      cell(row, `${count(item.estimated_input_tokens)} (${count(item.estimated_input_token_requests)} estimated)`);
      cell(row, `${count(item.reported_output_tokens)} (${count(item.reported_output_token_requests)} reported)`);
      cell(row, `${count(item.cache_read_tokens)} (${count(item.cache_read_token_requests)} observed)`);
      cell(row, item.last_outcome);
      cell(row, item.last_delivery_evidence);
      tbody.append(row);
    });
  }
  const meta = $("muse-activity-meta");
  if (meta) meta.textContent = `${count(result.sampled_requests)} sampled requests${result.truncated ? " · sample capped" : ""}`;
  const note = $("muse-activity-note");
  if (note) note.textContent = `${text(result.active_state_note)} Correlation labels are client asserted; authentication remains the separate caller reference.`;
  const investigation = $("token-investigation-rows");
  if (investigation) {
    if (!rows.length) emptyRow(investigation, 10, "No token evidence in this window.");
    else {
      investigation.replaceChildren();
      rows.forEach((item) => {
        const row = document.createElement("tr");
        cell(row, `${text(item.caller_identity, "unknown")} · ${text(item.caller_identity_mode, "unknown")}`);
        cell(row, [item.instance_id, item.session_id].filter(Boolean).join(" / ") || "unattributed");
        cell(row, item.observed_input_min == null ? "unknown" : `${count(item.observed_input_min)} → ${count(item.observed_input_max)} tokens`);
        cell(row, item.consecutive_growth_events == null ? "unknown" : count(item.consecutive_growth_events));
        cell(row, item.repeated_fingerprint_requests == null ? "unknown" : count(item.repeated_fingerprint_requests));
        cell(row, `${count(item.max_input_tokens)} · ${item.large_input_small_output_signal ? "small-output signal" : ""}`);
        cell(row, item.max_input_cache_reuse == null ? "unknown" : `${percent(item.max_input_cache_reuse)} · ${item.max_input_cache_provenance}`);
        cell(row, `${count(item.input_limit_exceedances)} input limits · ${count(item.request_cost_warnings)} cost warnings`);
        cell(row, `${count(item.max_input_attempts)} max-request attempts · ${count(item.request_attempt_replays)} retries in group · body ${item.max_input_body_finished == null ? "unknown" : (item.max_input_body_finished ? "finished" : "incomplete")} · terminal ${item.max_input_terminal_event_present == null ? "unknown" : (item.max_input_terminal_event_present ? "seen" : "missing")}`);
        const action = document.createElement("button"); action.type = "button"; action.className = "text-button"; action.textContent = item.max_input_request_id ? "Open largest request" : "unavailable"; action.disabled = !item.max_input_request_id;
        action.addEventListener("click", () => showRequest(item.max_input_request_id));
        const actionCell = document.createElement("td"); actionCell.append(action); row.append(actionCell);
        investigation.append(row);
      });
    }
  }
  const tokenMeta = $("token-investigation-meta");
  if (tokenMeta) tokenMeta.textContent = `${count(result.sampled_requests)} settled requests sampled${result.truncated ? " · sample capped" : ""}`;
  const tokenSummary = $("token-investigation-summary");
  if (tokenSummary) tokenSummary.textContent = "Context growth is counted in timestamp order within client-asserted Muse instance/session groups. It signals investigation only; it does not suppress dispatch. Cache reuse is shown only when the provider reported a valid cache counter.";
}

export async function loadRequests(reset, compact) {
  if (reset) { state.requestCursor = null; state.requestMore = false; }
  const filters = { ...commonFilters(), limit: compact ? 5 : 50, cursor: reset ? "" : state.requestCursor, outcome: compact ? "" : state.outcome, source_ip: compact ? "" : state.sourceIp, caller: compact ? "" : state.caller };
  const result = await api(`/api/requests?${query(filters)}`);
  const tbody = $(compact ? "overview-requests" : "request-rows");
  if (compact) applyRows(result.requests, tbody, 7, (x) => requestRow(x, false));
  else {
    const rows = result.requests || [];
    if (reset) tbody.replaceChildren();
    if (!rows.length && reset) emptyRow(tbody, 14, "No records match this window and filter.");
    else rows.forEach((item) => tbody.append(requestRow(item, true)));
    state.requestCursor = result.next_cursor || null;
    state.requestMore = Boolean(state.requestCursor);
    $("load-more").disabled = !state.requestMore;
    $("pagination-note").textContent = result.next_cursor ? "More indexed requests are available." : `End of indexed results · ${text(result.completeness?.partial ? "history partial" : "window complete")}`;
    $("request-result-meta").textContent = `${count(result.total_in_window)} in window · ${count(rows.length)} shown · identity-preserving records`;
  }
  freshness(result.completeness);
}

export async function showRequest(id) {
  if (!id) return;
  $("request-detail").replaceChildren();
  const loading = document.createElement("div"); loading.className = "empty-state"; loading.textContent = "Loading request evidence…"; $("request-detail").append(loading);
  $("request-dialog").showModal();
  try {
    const result = await api(`/api/requests/${encodeURIComponent(id)}`);
    const request = result.request || {};
    $("request-dialog-title").textContent = `${text(request.provider)} · ${text(request.model)}`;
    const grid = document.createElement("div"); grid.className = "detail-grid";
    const requestAttempts = request.attempts || [];
    const lastAttempt = requestAttempts[requestAttempts.length - 1] || {};
    const latencyAttempt = requestAttempts.find(
      (item) => item.attempt === request.dominant_latency_attempt) || lastAttempt;
    const uncachedInput = request.input_tokens != null
      && request.cache_read_tokens != null
      && request.cache_read_provenance === "reported"
      ? Math.max(0, Number(request.input_tokens) - Number(request.cache_read_tokens))
      : null;
    const fields = [
      ["Logical request", request.logical_request_id], ["Started", time(request.timestamp_started)], ["Completed", time(request.timestamp_completed)],
      ["Provider request ID", request.upstream_request_id],
      ["Environment", request.environment], ["Route", request.route], ["Provider", request.provider], ["Account", request.account],
      ["Model", request.model], ["Outcome", request.final_gateway_outcome],
      ["Input tokens reported / estimated", `${tokenValue({ value: request.input_tokens, provenance: request.input_tokens == null ? "absent" : "reported" })} / ${tokenValue({ value: request.estimated_input_tokens, provenance: request.estimated_input_tokens == null ? "absent" : "estimated" })}`],
      ["Uncached input tokens", tokenValue({ value: uncachedInput, provenance: uncachedInput == null ? "unknown" : "derived from reported usage" })],
      ["Admission token weight", tokenValue({ value: request.admission_token_weight, provenance: "conservative estimate" })],
      ["Cached input / provenance", `${tokenValue({ value: request.cache_read_tokens, provenance: request.cache_read_provenance })} / ${request.cache_read_provenance || "absent"}`],
      ["Input policy", `${request.input_policy_mode || "observe"} · ${request.input_policy_state || "not evaluated"} · limit ${request.input_policy_limit == null ? "unset" : count(request.input_policy_limit)} (${request.input_policy_limit_source || "unset"})`],
      ["Context capacity", request.context_capacity || "unknown"],
      ["Context requirement · prompt estimate / upper bound / reserved output", `${tokenValue(request.context_prompt_estimate)} / ${tokenValue(request.context_prompt_upper_bound)} / ${tokenValue(request.context_reserved_output_tokens)}`],
      ["Context estimate basis", request.context_estimation_basis || "unknown"],
      ["Request fingerprint", request.request_fingerprint || "unavailable"],
      ["Cost provenance", request.request_cost_provenance || request.cost_provenance || "unavailable"],
      ["Estimated request cost", request.estimated_request_cost_usd == null ? "unknown" : `$${Number(request.estimated_request_cost_usd).toFixed(6)} · ${request.request_cost_provenance || "estimated"}`],
      ["Configured cost warning", request.request_cost_warning ? "threshold exceeded" : "no warning observed"],
      ["Client authentication ref", request.client_credential_reference],
      ["Caller identity", `${request.caller_identity || "unknown"} · ${request.caller_identity_mode || "unknown"}`],
      ["Application key version", request.client_key_id || "not an application-key request"],
      ["Client source IP", `${request.source_ip || "unknown"} · ${request.source_ip_evidence || "unknown"}`],
      ["Accepted TCP peer", `${request.peer_address || "unknown"}${request.peer_port ? `:${request.peer_port}` : ""}`],
      ["Client machine", request.client_machine_label || "unknown · IP does not identify a physical machine"],
      ["Configured provider destination host", request.provider_destination_host || "unknown"],
      ["Observed upstream peer / local outbound IP", `${request.upstream_peer_address || "not observed"} / ${request.outbound_local_address || "not observed"}`],
      ["Public egress IP", `${request.public_egress_address || "not observed"} · ${request.outbound_address_evidence || "unknown"}`],
      ["Upstream credential mode", request.upstream_credential_mode],
      ["Upstream credential ref", request.upstream_credential_reference],
      ["Upstream credential version ref", request.upstream_credential_version_reference],
      ["Upstream key fingerprint", request.upstream_credential_fingerprint],
      ["Provider-reported route", [request.served_provider, request.served_endpoint_id].filter(Boolean).join(" / ") || "unreported"],
      ["Provider-reported model", request.served_model || "unreported"],
      ["Latency diagnosis", `${request.latency_classification || "UNKNOWN"} · attempt ${text(request.dominant_latency_attempt, "—")}`],
      ["Send to headers / headers to first byte", `${duration(latencyAttempt.header_latency_ms)} / ${durationBetween(latencyAttempt.header_latency_ms, latencyAttempt.first_upstream_byte_latency_ms)}`],
      ["Connect setup / response headers", `${duration(latencyAttempt.transport_connect_setup_ms)} / ${duration(latencyAttempt.transport_response_headers_wait_ms)}`],
      ["Transport failure phase", latencyAttempt.transport_failure_phase || "—"],
      ["Request write / reused connection", `${duration(latencyAttempt.transport_request_write_ms)} / ${latencyAttempt.transport_connection_reused == null ? "unknown" : (latencyAttempt.transport_connection_reused ? "yes" : "no")}`],
      ["First byte to answer/tool", durationBetween(latencyAttempt.first_upstream_byte_latency_ms, latencyAttempt.first_answer_or_tool_latency_ms)],
      ["Reasoning / answer or tool", `${duration(latencyAttempt.first_reasoning_latency_ms)} / ${duration(latencyAttempt.first_answer_or_tool_latency_ms)}`],
      ["Reasoning to answer/tool", duration(latencyAttempt.reasoning_to_answer_or_tool_ms)],
      ["Precommit hold / response-header commit", `${duration(latencyAttempt.precommit_hold_ms)} / ${duration(latencyAttempt.first_downstream_commit_latency_ms)}`],
      ["Answer/tool to downstream commit", duration(latencyAttempt.semantic_output_to_commit_ms)],
      ["Upstream body duration / max chunk gap", `${duration(latencyAttempt.upstream_body_stream_ms)} / ${duration(latencyAttempt.max_upstream_chunk_gap_ms)}`],
      ["Reported output tokens / observed rate", `${tokenValue({ value: latencyAttempt.output_tokens, provenance: latencyAttempt.output_tokens_provenance })} / ${tokenRate(latencyAttempt.reported_output_tokens_per_stream_second)}`],
      ["Proxy entry to pre-send boundary", duration(request.proxy_entry_to_first_attempt_start_ms)],
      ["Proxy setup / post-admission setup", `${duration(request.proxy_entry_to_admission_ms)} / ${duration(request.admission_return_to_first_attempt_start_ms)}`],
      ["Admission wait", duration(request.admission_wait_ms)], ["Provider time", duration(request.upstream_service_ms)],
      ["Delivery", request.downstream_outcome || request.downstream_status], ["Physical attempts", request.physical_attempt_count], ["Lifecycle attempts", request.lifecycle_attempt_count],
      ["Delivery evidence", request.delivery_evidence],
      ["Muse instance (client asserted)", request.muse_instance_id],
      ["Muse session / thread / turn (client asserted)", [request.muse_session_id, request.muse_thread_id, request.muse_turn_id].filter(Boolean).join(" / ")],
      ["Muse request kind (client asserted)", request.muse_request_kind],
      ["Caller authentication reference", request.client_credential_reference],
      ["Settlement", request.settlement_state ? `${request.settlement_state} · ${text(request.settlement_reason, "")}` : "Unavailable"],
    ];
    fields.forEach(([label, value]) => {
      const field = document.createElement("div"); field.className = "detail-field";
      const caption = document.createElement("span"); caption.textContent = label;
      const strong = document.createElement("strong"); strong.textContent = text(value);
      field.append(caption, strong); grid.append(field);
    });
    $("request-detail").replaceChildren(grid);
    addLatencyWaterfall(latencyAttempt);
    addDetailTable("Physical attempts", request.attempts || [], ["Attempt", "Execution evidence", "Provider request ID", "Route provider", "Account", "Bound model", "Served provider", "Served model", "Client auth ref", "Upstream credential ref", "Upstream key fingerprint", "Status", "Provider time", "Headers", "Connect setup", "Header wait", "Transport failure phase", "First body byte", "Body stream", "Max chunk gap", "Reasoning", "Answer/tool", "Precommit hold", "Response-header commit", "Output to commit", "Parse CPU", "Write block", "Write count", "Attempt bytes", "Bytes/write", "Writes/s", "Wait polling", "Poll ticks", "Disconnect detected", "Disconnect to attempt result", "Latency evidence", "Downstream", "Retry", "Raw cache read", "Normalized read", "Raw cache write", "Normalized write"], (item) => [item.attempt, item.execution_outcome || "unknown", item.upstream_request_id, item.provider, item.account, item.resolved_model || item.model, item.served_provider || "—", item.served_model || "—", item.client_credential_reference, item.upstream_credential_reference, item.upstream_credential_fingerprint, item.upstream_status, duration(item.upstream_service_ms), duration(item.header_latency_ms), duration(item.transport_connect_setup_ms), duration(item.transport_response_headers_wait_ms), item.transport_failure_phase || "—", duration(item.first_upstream_byte_latency_ms), duration(item.upstream_body_stream_ms), duration(item.max_upstream_chunk_gap_ms), duration(item.first_reasoning_latency_ms), duration(item.first_answer_or_tool_latency_ms), duration(item.precommit_hold_ms), duration(item.first_downstream_commit_latency_ms), duration(item.semantic_output_to_commit_ms), duration(item.gateway_parse_cpu_ms), duration(item.downstream_write_block_ms), item.downstream_write_count ?? "—", item.downstream_write_attempt_bytes ?? "—", item.downstream_write_bytes_per_attempt == null ? "—" : Number(item.downstream_write_bytes_per_attempt).toFixed(1), item.downstream_write_attempts_per_second == null ? "—" : Number(item.downstream_write_attempts_per_second).toFixed(1), item.upstream_wait_poll_mode || "unknown", item.upstream_wait_poll_count ?? "—", item.downstream_disconnect_detected_by_wait_poll == null ? "unknown" : (item.downstream_disconnect_detected_by_wait_poll ? "yes" : "no"), duration(item.disconnect_to_attempt_result_ms), item.latency_classification || "UNKNOWN", item.downstream_status, item.retry_decision, tokenValue(item.raw_cache_read_tokens), tokenValue({ value: item.cache_read_tokens, provenance: item.cache_read_provenance }), tokenValue(item.raw_cache_write_tokens), tokenValue({ value: item.cache_write_tokens, provenance: item.cache_write_provenance })]);
    addDetailCache(request.cache || {});
  } catch (error) {
    const node = document.createElement("div"); node.className = "empty-state"; node.textContent = error.message;
    $("request-detail").replaceChildren(node);
  }
}

export function tokenValue(item) {
  if (item === null || item === undefined) return "—";
  if (typeof item === "object") return `${item.value == null ? "—" : count(item.value)} · ${text(item.provenance, "unknown")}`;
  return count(item);
}

export function addDetailTable(title, items, headers, fields) {
  const section = document.createElement("section"); section.className = "detail-section";
  const h = document.createElement("h3"); h.textContent = title; section.append(h);
  const wrap = document.createElement("div"); wrap.className = "table-scroll";
  const table = document.createElement("table"), thead = document.createElement("thead"), head = document.createElement("tr");
  headers.forEach((name) => { const th = document.createElement("th"); th.textContent = name; head.append(th); });
  thead.append(head); table.append(thead); const body = document.createElement("tbody");
  (items.length ? items : [{}]).forEach((item) => { const row = document.createElement("tr"); fields(item).forEach((v) => cell(row, v)); body.append(row); });
  if (!items.length) emptyRow(body, headers.length, "No physical attempt detail recorded.");
  table.append(body); wrap.append(table); section.append(wrap); $("request-detail").append(section);
}

export function addLatencyWaterfall(attempt) {
  const section = document.createElement("section"); section.className = "detail-section latency-waterfall";
  const heading = document.createElement("h3"); heading.textContent = "Measured attempt phases"; section.append(heading);
  const note = document.createElement("p"); note.className = "waterfall-note";
  note.textContent = "Only phases backed by recorded durations or timestamps are drawn. Parse time, precommit hold, and downstream blocking can overlap and are listed separately.";
  section.append(note);
  const header = Number(attempt.header_latency_ms);
  const firstByte = Number(attempt.first_upstream_byte_latency_ms);
  const semantic = Number(attempt.first_answer_or_tool_latency_ms);
  const total = Number(attempt.upstream_service_ms);
  const difference = (end, start) => Number.isFinite(end) && Number.isFinite(start) && end >= start ? end - start : null;
  const phases = [
    ["Connect setup", attempt.transport_connect_setup_ms],
    ["Request write", attempt.transport_request_write_ms],
    ["Response headers", attempt.transport_response_headers_wait_ms],
    ["Headers to first byte", difference(firstByte, header)],
    ["First byte to answer/tool", difference(semantic, firstByte)],
    ["Semantic output to attempt finish", difference(total, semantic)],
  ].filter(([, value]) => Number.isFinite(Number(value)) && Number(value) >= 0);
  const observations = [
    ["Precommit hold", attempt.precommit_hold_ms],
    ["Upstream body stream", attempt.upstream_body_stream_ms],
    ["Downstream write blocking", attempt.downstream_write_block_ms],
    ["Gateway parse CPU", attempt.gateway_parse_cpu_ms],
  ].filter(([, value]) => Number.isFinite(Number(value)) && Number(value) >= 0);
  if (!phases.length && !observations.length) {
    const empty = document.createElement("div"); empty.className = "empty-state";
    empty.textContent = "No measured phase timings are available for this attempt."; section.append(empty);
    $("request-detail").append(section); return;
  }
  const scale = Math.max(1, ...phases.map(([, value]) => Number(value)));
  const list = document.createElement("div"); list.className = "waterfall-list";
  phases.forEach(([label, value]) => {
    const row = document.createElement("div"); row.className = "waterfall-row";
    const name = document.createElement("span"); name.textContent = label;
    const measured = document.createElement("strong"); measured.textContent = duration(value);
    const track = document.createElement("span"); track.className = "waterfall-track"; track.setAttribute("aria-hidden", "true");
    const bar = document.createElement("span"); bar.style.width = `${Math.max(1, Math.min(100, Number(value) / scale * 100))}%`; track.append(bar);
    row.append(name, measured, track); list.append(row);
  });
  if (observations.length) {
    const title = document.createElement("h4"); title.textContent = "Measured overlapping observations"; list.append(title);
    observations.forEach(([label, value]) => {
      const row = document.createElement("div"); row.className = "waterfall-observation";
      const name = document.createElement("span"); name.textContent = label;
      const measured = document.createElement("strong"); measured.textContent = duration(value);
      row.append(name, measured); list.append(row);
    });
  }
  section.append(list); $("request-detail").append(section);
}

export function addDetailCache(cache) {
  const section = document.createElement("section"); section.className = "detail-section";
  const heading = document.createElement("h3"); heading.textContent = "Cache evidence"; section.append(heading);
  const grid = document.createElement("div"); grid.className = "detail-grid";
  [["State", cache.observation_state], ["Raw provider fields", Object.keys(cache.raw_provider_fields || {}).length ? JSON.stringify(cache.raw_provider_fields) : "No raw cache fields reported"], ["Raw provider cache read", tokenValue(cache.raw_read_tokens)], ["Normalized read tokens", tokenValue(cache.read_tokens)], ["Raw provider cache write", tokenValue(cache.raw_write_tokens)], ["Normalized write tokens", tokenValue(cache.write_tokens)], ["Eligible input", tokenValue(cache.eligible_input_tokens)], ["Read provenance", cache.read_provenance], ["Write provenance", cache.write_provenance], ["Anomaly", cache.anomaly], ["Accounting basis", cache.accounting_basis]].forEach(([label, value]) => {
    const field = document.createElement("div"); field.className = "detail-field";
    const span = document.createElement("span"); span.textContent = label;
    const strong = document.createElement("strong"); strong.textContent = text(value);
    field.append(span, strong); grid.append(field);
  });
  section.append(grid); $("request-detail").append(section);
}
