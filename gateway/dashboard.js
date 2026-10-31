(() => {
  "use strict";

  const $ = (id) => document.getElementById(id);
  const state = {
    view: "overview", window: "15m", overview: null, generation: null,
    settings: {}, dirty: new Set(), requestCursor: null, requestMore: false, series: [],
    provider: "", model: "", outcome: "", busy: false, latest: null,
  };
  const settingFields = [
    "max_concurrent_per_client", "max_concurrent_per_credential",
    "max_concurrent_per_model", "model_max_concurrent",
    "max_queue_wait_seconds", "circuit_breaker_threshold",
    "max_retries_small", "max_retries_medium", "max_retries_large",
    "max_retries_very_large",
  ];
  const pageCopy = {
    overview: ["Overview", "A current view of traffic, capacity, provider health, and evidence."],
    traffic: ["Traffic", "Request timelines, retries, queueing, failures, and downstream delivery."],
    providers: ["Providers", "Compare provider, route, account, model, and credential evidence."],
    cache: ["Cache", "Provider-reported reuse and write evidence with honest coverage."],
    diagnostics: ["Diagnostics", "Understand denials, retries, uncertainty, and telemetry gaps."],
    settings: ["Settings", "Review active policy and explicitly apply supported changes."],
  };
  const numberFmt = new Intl.NumberFormat(undefined, { maximumFractionDigits: 1 });
  const integerFmt = new Intl.NumberFormat();
  const dateFmt = new Intl.DateTimeFormat(undefined, { month: "short", day: "numeric", hour: "2-digit", minute: "2-digit" });

  function text(value, fallback = "—") {
    if (value === null || value === undefined || value === "") return fallback;
    return String(value);
  }
  function count(value) {
    return Number.isFinite(Number(value)) ? integerFmt.format(Number(value)) : "—";
  }
  function duration(value) {
    if (value === null || value === undefined || value === "") return "—";
    const n = Number(value);
    if (!Number.isFinite(n) || n < 0) return "—";
    return n < 1000 ? `${numberFmt.format(n)} ms` : `${numberFmt.format(n / 1000)} s`;
  }
  function percent(value) {
    const n = Number(value);
    return Number.isFinite(n) && n >= 0 ? `${numberFmt.format(n * 100)}%` : "—";
  }
  function time(value) {
    if (!value) return "—";
    const d = new Date(value);
    return Number.isNaN(d.valueOf()) ? "—" : dateFmt.format(d);
  }
  function cell(row, value, className = "") {
    const td = document.createElement("td");
    td.textContent = text(value);
    if (className) td.className = className;
    row.append(td);
    return td;
  }
  function emptyRow(tbody, columns, message) {
    const row = document.createElement("tr");
    const td = cell(row, message, "empty-cell");
    td.colSpan = columns;
    tbody.replaceChildren(row);
  }
  function badge(label, tone = "neutral") {
    const node = document.createElement("span");
    node.className = `pill ${tone}`;
    node.textContent = text(label);
    return node;
  }
  function toneFor(value) {
    const s = String(value || "").toLowerCase();
    if (["healthy", "ready", "up", "success", "complete", "hit", "miss"].includes(s)) return "good";
    if (["degraded", "unverified", "unknown", "partial", "stale", "conflict", "uncertain"].some((x) => s.includes(x))) return "warn";
    if (["unready", "down", "error", "failed", "incomplete", "denied"].some((x) => s.includes(x))) return "bad";
    return "muted";
  }
  function setSignal(valueId, detailId, value, detail, tone = "muted") {
    const valueNode = $(valueId);
    valueNode.textContent = text(value);
    valueNode.className = `signal-value tone-${tone}`;
    $(detailId).textContent = text(detail, "");
  }
  function setNotice(message, warning = false) {
    const node = $(warning ? "evidence-notice" : "notice");
    node.textContent = message || "";
    node.hidden = !message;
  }
  function query(values) {
    const params = new URLSearchParams();
    Object.entries(values).forEach(([k, v]) => {
      if (v !== "" && v !== null && v !== undefined) params.set(k, String(v));
    });
    return params.toString();
  }
  async function api(path, options = {}) {
    const response = await fetch(path, { cache: "no-store", ...options });
    let payload;
    try { payload = await response.json(); }
    catch (_) { throw new Error(`Dashboard API returned invalid JSON (${response.status}).`); }
    if (!response.ok) {
      const error = payload && payload.error;
      throw new Error(typeof error === "object" ? text(error.message, `Request failed (${response.status})`) : text(error, `Request failed (${response.status})`));
    }
    if (!payload || payload.schema_version !== 1) throw new Error("Unsupported telemetry response schema.");
    return payload;
  }
  function commonFilters() {
    return { window: state.window, provider: state.provider, model: state.model };
  }
  function freshness(meta) {
    if (!meta) return;
    const partial = Boolean(meta.partial);
    const lag = Number(meta.lag_seconds);
    const sourceTime = meta.last_ingested_at ? `through ${time(meta.last_ingested_at)}` : "No finalized records indexed";
    const detail = `${sourceTime}${Number.isFinite(lag) ? ` · ${count(lag)} sec lag` : ""}`;
    $("coverage-value").textContent = partial ? "Partial" : (meta.last_ingested_at ? "Current" : "No data");
    $("coverage-value").className = `signal-value tone-${partial || !meta.last_ingested_at ? "warn" : "good"}`;
    $("coverage-detail").textContent = `${detail}${meta.malformed_records || meta.dropped_records ? ` · ${count(meta.malformed_records || 0)} malformed, ${count(meta.dropped_records || 0)} dropped` : ""}`;
    $("coverage-label").textContent = partial ? "History is partial" : (meta.last_ingested_at ? "History index caught up" : "No telemetry indexed");
    if (partial) setNotice(meta.message || "Indexed history is incomplete; do not treat current results as a complete window.", true);
    else setNotice("", true);
  }
  function renderReadiness(gateway) {
    const live = gateway?.liveness || {};
    const readiness = gateway?.readiness || {};
    const connection = gateway?.data_source || {};
    const liveLabel = live.process_alive === true ? "Alive" : live.process_alive === false ? "Not alive" : "Unknown";
    setSignal("liveness-value", "liveness-detail", liveLabel, live.status ? `Process probe · ${live.status}` : "Process liveness unavailable", live.process_alive === true ? "good" : live.process_alive === false ? "bad" : "muted");
    let readinessLabel = "Readiness unknown";
    let readinessTone = "muted";
    let readinessDetail = "No readiness evidence";
    if (readiness.configured === false || readiness.status === "unknown") {
      readinessLabel = "Not configured";
      readinessDetail = "HealthService is not configured; provider health is unknown.";
      readinessTone = "warn";
    } else if (readiness.ready === true) {
      readinessLabel = readiness.status === "degraded" ? "Degraded · serving" : "Ready";
      readinessDetail = `${(readiness.core_usable || []).length} usable core route(s)${(readiness.degraded_providers || []).length ? ` · ${readiness.degraded_providers.length} degraded` : ""}`;
      readinessTone = readiness.status === "degraded" ? "warn" : "good";
    } else if (readiness.ready === false) {
      readinessLabel = "Not serving";
      readinessDetail = `${(readiness.degraded_providers || []).length} route(s) reported unavailable`;
      readinessTone = "bad";
    }
    setSignal("readiness-value", "readiness-detail", readinessLabel, readinessDetail, readinessTone);
    const connected = connection.connected;
    setSignal("source-value", "source-detail", connected === true ? "Connected" : connected === false ? "Disconnected" : "Unknown", text(connection.message, "Gateway status source"), connected === true ? "good" : connected === false ? "bad" : "muted");
    const card = $("gateway-card");
    card.dataset.state = readinessTone;
  }
  function renderSource(identity) {
    if (typeof identity === "string") {
      $("source-label").textContent = identity || "Source identity unavailable";
      return;
    }
    const source = identity || {};
    const parts = [source.commit, source.code_identity].filter(Boolean);
    $("source-label").textContent = parts.length ? parts.join(" · ") : "Source identity unavailable";
  }
  function renderProviders(items, target, compact = false) {
    target.replaceChildren();
    if (!Array.isArray(items) || items.length === 0) {
      const empty = document.createElement("div");
      empty.className = "empty-state";
      empty.textContent = "No provider outcomes measured in this window.";
      target.append(empty);
      return;
    }
    items.forEach((item) => {
      const line = document.createElement("div");
      line.className = compact ? "provider-line" : "provider-line provider-line-table";
      const main = document.createElement("div");
      main.className = "provider-line-main";
      const name = document.createElement("strong");
      name.textContent = [item.environment, item.route, item.provider, item.account, item.model].filter(Boolean).join(" / ") || "Provider identity unavailable";
      main.append(name);
      const sub = document.createElement("small");
      sub.textContent = `${count(item.requests)} requests · ${count(item.errors)} errors · ${duration(item.provider_time_avg_ms)} avg provider time`;
      main.append(sub);
      line.append(main);
      const stateBadge = badge(item.availability?.state || item.outcome_state || "Unknown", toneFor(item.availability?.state || item.outcome_state));
      line.append(stateBadge);
      target.append(line);
    });
  }
  function renderOverview(data) {
    state.overview = data;
    state.latest = data;
    renderReadiness(data.gateway || {});
    renderSource(data.source_identity);
    freshness(data.completeness);
    const k = data.kpis || {};
    $("kpi-rpm").textContent = k.requests_per_minute == null ? "—" : count(k.requests_per_minute);
    $("kpi-rpm-note").textContent = text(k.requests_per_minute == null ? "No measured requests in this window" : k.rate_basis, "Server-indexed requests / minute");
    $("kpi-active").textContent = k.active == null && k.queued == null ? "—" : `${count(k.active)} / ${count(k.queued)}`;
    $("kpi-active-note").textContent = k.capacity == null ? "Active / queued · capacity unavailable" : `Active / queued · ${count(k.capacity)} capacity`;
    $("kpi-cache").textContent = k.cache_reuse_rate == null ? "—" : percent(k.cache_reuse_rate);
    $("kpi-cache-note").textContent = k.cache_evidence_coverage == null ? "No valid cache denominator" : `${percent(k.cache_evidence_coverage)} requests have valid cache evidence`;
    $("kpi-errors").textContent = k.provider_errors == null ? "—" : count(k.provider_errors);
    $("kpi-errors-note").textContent = text(k.provider_errors == null ? "No measured window" : "Provider-reported failures in selected window");
    renderProviders(data.providers || [], $("overview-providers"), true);
    if (data.completeness?.partial) setNotice(data.completeness.message || "Indexed history is incomplete.", true);
    $("last-updated").textContent = `Updated ${time(data.generated_at)}`;
    renderRuntime(data.runtime || {});
  }
  function renderRuntime(runtime) {
    const root = $("runtime-details");
    root.replaceChildren();
    const fields = [
      ["Active source", runtime.source_identity || "Unavailable"],
      ["Generation", runtime.generation],
      ["Global capacity", runtime.max_concurrent_global],
      ["Base client cap", runtime.max_concurrent_per_client],
      ["Model cap", runtime.max_concurrent_per_model],
      ["Model ceiling", runtime.model_max_concurrent],
      ["Gateway identity mode", runtime.client_identity_mode],
      ["Telemetry source", runtime.telemetry_source],
    ];
    fields.forEach(([label, value]) => {
      if (value === undefined || value === null || value === "") return;
      const row = document.createElement("div");
      const dt = document.createElement("dt"); dt.textContent = label;
      const dd = document.createElement("dd"); dd.textContent = String(value);
      row.append(dt, dd); root.append(row);
    });
    if (runtime.settings && typeof runtime.settings === "object") {
      state.settings = { ...runtime.settings };
      const generation = runtime.generation;
      const changedGeneration = generation !== state.generation;
      settingFields.forEach((name) => {
        const input = $("settings-form").elements.namedItem(name);
        if (input && !state.dirty.has(name)) input.value = runtime.settings[name] ?? "";
      });
      if (changedGeneration && !state.dirty.size) renderProviderLimitFields(runtime.settings.provider_limits || {});
      if (changedGeneration && state.dirty.size) {
        $("settings-message").className = "form-message error";
        $("settings-message").textContent = "The active policy generation changed while edits were pending. Your edits are preserved; review the updated before-values before applying.";
      }
      state.generation = generation;
      $("settings-generation").textContent = `Generation ${generation ?? "—"}`;
      refreshDirtyState();
    }
  }
  function renderProviderLimitFields(limits) {
    const root = $("provider-limit-fields");
    root.replaceChildren();
    const names = Object.keys(limits || {}).sort();
    if (!names.length) {
      const empty = document.createElement("div"); empty.className = "empty-state";
      empty.textContent = "No provider-specific limits configured."; root.append(empty); return;
    }
    names.forEach((name) => {
      const label = document.createElement("label");
      label.append(document.createTextNode(`${name} concurrent cap`));
      const input = document.createElement("input");
      input.type = "number"; input.min = "0"; input.max = "512"; input.step = "1";
      input.dataset.providerLimit = name; input.value = String(limits[name]);
      input.addEventListener("input", () => markDirty(`provider_limits.${name}`, input.value));
      label.append(input); root.append(label);
    });
  }
  function markDirty(name, value) {
    const baseline = name.startsWith("provider_limits.") ? state.settings.provider_limits?.[name.slice(15)] : state.settings[name];
    if (String(value) === String(baseline)) state.dirty.delete(name);
    else state.dirty.add(name);
    refreshDirtyState();
  }
  function refreshDirtyState() {
    $("settings-submit").disabled = state.dirty.size === 0 || state.busy;
    $("settings-submit").textContent = state.dirty.size ? `Review ${state.dirty.size} change${state.dirty.size === 1 ? "" : "s"}` : "No changes";
  }
  function renderOptions(select, values, label) {
    const current = select.value;
    const first = document.createElement("option"); first.value = ""; first.textContent = label;
    const options = [first];
    (values || []).forEach((value) => {
      const option = document.createElement("option");
      option.value = String(value.value ?? value);
      option.textContent = String(value.label ?? value);
      options.push(option);
    });
    select.replaceChildren(...options);
    if (options.some((x) => x.value === current)) select.value = current;
  }
  function applyRows(rows, tbody, columns, makeRow) {
    tbody.replaceChildren();
    if (!Array.isArray(rows) || !rows.length) {
      emptyRow(tbody, columns, "No records match this window and filter."); return;
    }
    rows.forEach((entry) => tbody.append(makeRow(entry)));
  }
  function requestRow(item, full = false) {
    const row = document.createElement("tr");
    row.dataset.requestId = text(item.logical_request_id || item.request_id, "");
    cell(row, time(item.timestamp_completed));
    cell(row, [item.environment, item.route, item.provider].filter(Boolean).join(" / "));
    if (full) cell(row, item.account);
    cell(row, item.model);
    const outcomeCell = document.createElement("td"); outcomeCell.append(badge(item.final_gateway_outcome, toneFor(item.final_gateway_outcome))); row.append(outcomeCell);
    if (full) {
      cell(row, duration(item.admission_wait_ms));
      cell(row, duration(item.upstream_service_ms));
      cell(row, text(item.downstream_outcome || item.downstream_status));
    } else cell(row, duration(item.duration_ms));
    cell(row, item.physical_attempt_count);
    row.addEventListener("click", () => showRequest(row.dataset.requestId));
    return row;
  }
  async function loadSeries(canvasId, metaId) {
    const params = query({ ...commonFilters() });
    const result = await api(`/api/timeseries?${params}`);
    state.series = result.buckets || [];
    drawSeries($(canvasId), state.series);
    const win = result.measurement_window || {};
    $(metaId).textContent = `${result.bucket_seconds ? `${count(result.bucket_seconds)} sec buckets` : "Aligned buckets"} · ${time(win.start)} – ${time(win.end)}`;
    freshness(result.completeness);
  }
  function drawSeries(canvas, buckets) {
    const rect = canvas.getBoundingClientRect();
    const ratio = window.devicePixelRatio || 1;
    canvas.width = Math.max(1, Math.floor(rect.width * ratio));
    canvas.height = Math.max(1, Math.floor(rect.height * ratio));
    const ctx = canvas.getContext("2d");
    ctx.setTransform(ratio, 0, 0, ratio, 0, 0);
    const w = rect.width, h = rect.height, pad = { l: 31, r: 8, t: 11, b: 23 };
    ctx.clearRect(0, 0, w, h);
    ctx.font = "10px system-ui"; ctx.lineWidth = 1; ctx.strokeStyle = "#2b3b30"; ctx.fillStyle = "#8b9a8f";
    for (let i = 0; i < 4; i++) {
      const y = pad.t + (h - pad.t - pad.b) * i / 3;
      ctx.beginPath(); ctx.moveTo(pad.l, y); ctx.lineTo(w - pad.r, y); ctx.stroke();
    }
    if (!buckets.length) {
      ctx.textAlign = "center"; ctx.fillStyle = "#829286"; ctx.fillText("No indexed measurements in this window", w / 2, h / 2); return;
    }
    const max = Math.max(1, ...buckets.map((b) => Number(b.requests || 0)));
    const usableW = w - pad.l - pad.r, usableH = h - pad.t - pad.b;
    const slot = usableW / buckets.length, bw = Math.max(2, Math.min(14, slot * .62));
    const colors = [["requests", "#8fc6d2"], ["successes", "#82c89d"], ["failures", "#e58579"]];
    buckets.forEach((bucket, i) => {
      const x = pad.l + slot * i + (slot - bw) / 2;
      colors.forEach(([field, color], j) => {
        const value = Math.max(0, Number(bucket[field] || 0));
        const barH = usableH * value / max / 1.2;
        ctx.fillStyle = color; ctx.globalAlpha = j === 0 ? .42 : .92;
        ctx.fillRect(x + j * bw / 3, pad.t + usableH - barH, Math.max(1, bw / 3 - 1), barH);
      });
    });
    ctx.globalAlpha = 1; ctx.textAlign = "left";
    const first = time(buckets[0].timestamp); const last = time(buckets[buckets.length - 1].timestamp);
    ctx.fillStyle = "#8b9a8f"; ctx.fillText(first, pad.l, h - 4); ctx.textAlign = "right"; ctx.fillText(last, w - pad.r, h - 4);
  }
  async function loadOverview() {
    const result = await api(`/api/overview?${query({ window: state.window })}`);
    renderOverview(result);
    await Promise.all([loadSeries("overview-chart", "overview-series-meta"), loadRequests(true, true)]);
  }
  async function loadTraffic(reset = false) {
    await loadSeries("traffic-chart", "traffic-series-meta");
    await loadRequests(reset, false);
  }
  async function loadRequests(reset, compact) {
    if (reset) { state.requestCursor = null; state.requestMore = false; }
    const filters = { ...commonFilters(), limit: compact ? 5 : 50, cursor: reset ? "" : state.requestCursor, outcome: compact ? "" : state.outcome };
    const result = await api(`/api/requests?${query(filters)}`);
    const tbody = $(compact ? "overview-requests" : "request-rows");
    if (compact) applyRows(result.requests, tbody, 6, (x) => requestRow(x, false));
    else {
      const rows = result.requests || [];
      if (reset) tbody.replaceChildren();
      if (!rows.length && reset) emptyRow(tbody, 9, "No records match this window and filter.");
      else rows.forEach((item) => tbody.append(requestRow(item, true)));
      state.requestCursor = result.next_cursor || null;
      state.requestMore = Boolean(state.requestCursor);
      $("load-more").disabled = !state.requestMore;
      $("pagination-note").textContent = result.next_cursor ? "More indexed requests are available." : `End of indexed results · ${text(result.completeness?.partial ? "history partial" : "window complete")}`;
      $("request-result-meta").textContent = `${count(result.total_in_window)} in window · ${count(rows.length)} shown · identity-preserving records`;
    }
    freshness(result.completeness);
  }
  async function loadProviders() {
    const result = await api(`/api/providers?${query(commonFilters())}`);
    applyRows(result.providers, $("provider-rows"), 9, (item) => {
      const row = document.createElement("tr");
      cell(row, [item.environment, item.route].filter(Boolean).join(" / ")); cell(row, item.provider); cell(row, item.account); cell(row, item.model); cell(row, item.credential_reference);
      const stateCell = document.createElement("td");
      const availability = item.availability || {};
      const label = availability.configured === false ? "Not configured" : availability.verified === false ? "Configured · unverified" : availability.usable === true ? "Up" : availability.usable === false ? "Down" : "Unknown";
      stateCell.append(badge(label, toneFor(label))); row.append(stateCell);
      cell(row, item.requests); cell(row, item.errors); cell(row, duration(item.provider_time_avg_ms)); return row;
    });
    $("provider-coverage").textContent = text(result.coverage?.message, `${count(result.coverage?.measured_requests)} measured requests · availability evidence follows real upstream outcomes.`);
    renderOptions($("provider-filter"), result.filters?.providers || [], "All providers");
    renderOptions($("model-filter"), result.filters?.models || [], "All models");
    $("provider-filter").value = state.provider;
    $("model-filter").value = state.model;
    freshness(result.completeness);
  }
  async function loadCache() {
    const result = await api(`/api/cache?${query(commonFilters())}`);
    const summary = result.summary || {};
    $("cache-reads").textContent = summary.read_tokens == null ? "—" : count(summary.read_tokens);
    $("cache-writes").textContent = summary.write_tokens == null ? "—" : count(summary.write_tokens);
    $("cache-ratio").textContent = summary.reuse_rate == null ? "—" : percent(summary.reuse_rate);
    $("cache-coverage").textContent = summary.coverage == null ? "—" : percent(summary.coverage);
    $("cache-coverage-note").textContent = `${count(summary.measured_requests)} measured / ${count(summary.eligible_requests)} eligible requests`;
    applyRows(result.providers, $("cache-rows"), 9, (item) => {
      const row = document.createElement("tr");
      cell(row, [item.environment, item.route, item.provider].filter(Boolean).join(" / ")); cell(row, item.account); cell(row, item.model);
      cell(row, item.read_tokens == null ? "—" : count(item.read_tokens)); cell(row, item.write_tokens == null ? "—" : count(item.write_tokens));
      cell(row, item.reuse_rate == null ? "—" : percent(item.reuse_rate));
      cell(row, item.coverage == null ? "—" : percent(item.coverage));
      const stateCell = document.createElement("td"); stateCell.append(badge(item.evidence_state || "UNKNOWN", toneFor(item.evidence_state))); row.append(stateCell);
      const savings = item.savings;
      cell(row, savings?.value == null ? "Unavailable" : `${text(savings.currency, "$")}${numberFmt.format(savings.value)} · ${text(savings.basis)}`);
      return row;
    });
    $("cache-note").textContent = text(result.savings_note, "Savings are shown only for ledger-priced usage and trusted provider prices.");
    freshness(result.completeness);
  }
  async function loadDiagnostics() {
    const result = await api(`/api/diagnostics?${query(commonFilters())}`);
    const counts = result.counts || {};
    const cards = [
      ["Denied before dispatch", counts.denied], ["Retried attempts", counts.retried],
      ["Uncertain outcomes", counts.uncertain], ["Incomplete responses", counts.incomplete],
    ];
    const root = $("diagnostic-cards"); root.replaceChildren();
    cards.forEach(([label, value]) => {
      const card = document.createElement("article"); card.className = "diagnostic-card";
      const small = document.createElement("span"); small.textContent = label;
      const strong = document.createElement("strong"); strong.textContent = value == null ? "—" : count(value);
      card.append(small, strong); root.append(card);
    });
    applyRows(result.diagnostics, $("diagnostic-rows"), 6, (item) => {
      const row = document.createElement("tr");
      cell(row, time(item.timestamp_completed)); cell(row, item.environment); cell(row, item.provider);
      cell(row, item.failure_category || item.gateway_error_code || item.final_gateway_outcome);
      cell(row, item.retry_decision || (item.physical_attempt_count > 1 ? "retried" : "not retried"));
      cell(row, item.settlement_state || "Unavailable"); return row;
    });
    freshness(result.completeness);
  }
  async function showRequest(id) {
    if (!id) return;
    $("request-detail").replaceChildren();
    const loading = document.createElement("div"); loading.className = "empty-state"; loading.textContent = "Loading request evidence…"; $("request-detail").append(loading);
    $("request-dialog").showModal();
    try {
      const result = await api(`/api/requests/${encodeURIComponent(id)}`);
      const request = result.request || {};
      $("request-dialog-title").textContent = `${text(request.provider)} · ${text(request.model)}`;
      const grid = document.createElement("div"); grid.className = "detail-grid";
      const fields = [
        ["Logical request", request.logical_request_id], ["Started", time(request.timestamp_started)], ["Completed", time(request.timestamp_completed)],
        ["Environment", request.environment], ["Route", request.route], ["Provider", request.provider], ["Account", request.account],
        ["Model", request.model], ["Outcome", request.final_gateway_outcome],
        ["Admission wait", duration(request.admission_wait_ms)], ["Provider time", duration(request.upstream_service_ms)],
        ["Delivery", request.downstream_outcome || request.downstream_status], ["Attempts", request.physical_attempt_count],
        ["Settlement", request.settlement_state ? `${request.settlement_state} · ${text(request.settlement_reason, "")}` : "Unavailable"],
      ];
      fields.forEach(([label, value]) => {
        const field = document.createElement("div"); field.className = "detail-field";
        const caption = document.createElement("span"); caption.textContent = label;
        const strong = document.createElement("strong"); strong.textContent = text(value);
        field.append(caption, strong); grid.append(field);
      });
      $("request-detail").replaceChildren(grid);
      addDetailTable("Physical attempts", request.attempts || [], ["Attempt", "Provider", "Account", "Credential ref", "Status", "Provider time", "First byte", "Reasoning", "Answer/tool", "Precommit hold", "First downstream", "Parse CPU", "Write block", "Latency evidence", "Downstream", "Retry", "Raw cache read", "Normalized read", "Raw cache write", "Normalized write"], (item) => [item.attempt, item.provider, item.account, item.credential_reference, item.upstream_status, duration(item.upstream_service_ms), duration(item.first_upstream_byte_latency_ms), duration(item.first_reasoning_latency_ms), duration(item.first_answer_or_tool_latency_ms), duration(item.precommit_hold_ms), duration(item.first_downstream_commit_latency_ms), duration(item.gateway_parse_cpu_ms), duration(item.downstream_write_block_ms), item.latency_classification || "UNKNOWN", item.downstream_status, item.retry_decision, tokenValue(item.raw_cache_read_tokens), tokenValue({ value: item.cache_read_tokens, provenance: item.cache_read_provenance }), tokenValue(item.raw_cache_write_tokens), tokenValue({ value: item.cache_write_tokens, provenance: item.cache_write_provenance })]);
      addDetailCache(request.cache || {});
      if (result.completeness?.partial) setNotice("Request history is partial; details shown are the indexed evidence only.", true);
    } catch (error) {
      const node = document.createElement("div"); node.className = "empty-state"; node.textContent = error.message;
      $("request-detail").replaceChildren(node);
    }
  }
  function tokenValue(item) {
    if (item === null || item === undefined) return "—";
    if (typeof item === "object") return `${item.value == null ? "—" : count(item.value)} · ${text(item.provenance, "unknown")}`;
    return count(item);
  }
  function addDetailTable(title, items, headers, fields) {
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
  function addDetailCache(cache) {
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
  async function loadCurrentView() {
    if (state.view === "overview") return loadOverview();
    if (state.view === "traffic") return loadTraffic(true);
    if (state.view === "providers") return loadProviders();
    if (state.view === "cache") return loadCache();
    if (state.view === "diagnostics") return loadDiagnostics();
    if (state.view === "settings") {
      const result = await api(`/api/overview?${query({ window: state.window })}`);
      renderOverview(result); return;
    }
  }
  async function refresh() {
    setNotice("");
    try {
      await loadCurrentView();
      $("connection-signal").className = "signal good";
      $("connection-label").textContent = "Dashboard connected";
      $("last-updated").textContent = `Updated ${new Date().toLocaleTimeString()}`;
    } catch (error) {
      $("connection-signal").className = "signal bad";
      $("connection-label").textContent = "Dashboard data unavailable";
      $("last-updated").textContent = "Refresh failed";
      setNotice(error.message);
    }
  }
  function changeView(name) {
    if (!pageCopy[name]) return;
    state.view = name;
    document.querySelectorAll("[data-view-panel]").forEach((panel) => panel.classList.toggle("active", panel.dataset.viewPanel === name));
    document.querySelectorAll(".nav-item").forEach((button) => button.classList.toggle("active", button.dataset.view === name));
    $("page-title").textContent = pageCopy[name][0];
    $("page-description").textContent = pageCopy[name][1];
    document.body.classList.remove("nav-open");
    $("nav-toggle").setAttribute("aria-expanded", "false");
    refresh();
  }
  async function submitSettings(event) {
    event.preventDefault();
    if (state.busy || !state.dirty.size) return;
    const config = {};
    state.dirty.forEach((key) => {
      if (key.startsWith("provider_limits.")) {
        const name = key.slice(15);
        config.provider_limits ||= {};
        const input = document.querySelector(`[data-provider-limit="${CSS.escape(name)}"]`);
        config.provider_limits[name] = Number(input.value);
      } else {
        const input = $("settings-form").elements.namedItem(key);
        config[key] = input.type === "number" ? Number(input.value) : input.value;
      }
    });
    const changes = Object.entries(config).flatMap(([key, value]) => key === "provider_limits" ? Object.entries(value).map(([provider, next]) => `${provider} cap: ${state.settings.provider_limits?.[provider] ?? "unset"} → ${next}`) : [`${key}: ${state.settings[key]} → ${value}`]);
    if (!window.confirm(`Apply these gateway policy changes?\n\n${changes.join("\n")}\n\nThey will be checked against generation ${state.generation}.`)) return;
    state.busy = true; refreshDirtyState();
    const message = $("settings-message"); message.className = "form-message"; message.textContent = "Applying changes…";
    try {
      const result = await api("/api/settings", { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify({ config, expected_generation: state.generation }) });
      state.dirty.clear();
      message.className = "form-message success"; message.textContent = `Applied as generation ${text(result.generation)}`;
      state.generation = result.generation;
      await refresh();
    } catch (error) {
      message.className = "form-message error"; message.textContent = error.message;
    } finally { state.busy = false; refreshDirtyState(); }
  }
  function bind() {
    document.querySelectorAll(".nav-item").forEach((button) => button.addEventListener("click", () => changeView(button.dataset.view)));
    document.querySelectorAll("[data-open-view]").forEach((button) => button.addEventListener("click", () => changeView(button.dataset.openView)));
    $("time-range").addEventListener("change", (event) => { state.window = event.target.value; refresh(); });
    $("refresh").addEventListener("click", refresh); $("refresh-mobile").addEventListener("click", refresh);
    $("nav-toggle").addEventListener("click", () => {
      const open = !document.body.classList.contains("nav-open");
      document.body.classList.toggle("nav-open", open); $("nav-toggle").setAttribute("aria-expanded", String(open));
    });
    $("apply-filters").addEventListener("click", () => {
      state.provider = $("provider-filter").value; state.model = $("model-filter").value; state.outcome = $("outcome-filter").value; refresh();
    });
    $("load-more").addEventListener("click", async () => {
      if (!state.requestMore) return;
      try { await loadRequests(false, false); } catch (error) { setNotice(error.message); }
    });
    $("close-request").addEventListener("click", () => $("request-dialog").close());
    $("request-dialog").addEventListener("click", (event) => { if (event.target === $("request-dialog")) $("request-dialog").close(); });
    $("settings-form").addEventListener("input", (event) => {
      if (event.target.name) markDirty(event.target.name, event.target.value);
    });
    $("settings-form").addEventListener("submit", submitSettings);
    window.addEventListener("resize", () => {
      if (state.series) drawSeries($("overview-chart"), state.series);
    });
  }
  bind();
  refresh();
  window.setInterval(refresh, 10000);
})();
