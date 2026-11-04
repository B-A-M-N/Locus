(() => {
  "use strict";

  const $ = (id) => document.getElementById(id);
  const state = {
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
    policies: ["Policies", "Manage route availability, client access, quotas, and routing rules."],
    credentials: ["Credentials", "Rotate managed provider keys and inspect safe credential status."],
    batches: ["Batches", "Inspect asynchronous batch inference jobs and their usage provenance."],
  };
  const outcomeSeries = [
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
  function durationBetween(start, end) {
    if (start == null || end == null) return "—";
    const first = Number(start);
    const last = Number(end);
    return Number.isFinite(first) && Number.isFinite(last) && last >= first
      ? duration(last - first) : "—";
  }
  function tokenRate(value) {
    if (value == null || value === "") return "—";
    const n = Number(value);
    return Number.isFinite(n) && n >= 0 ? `${numberFmt.format(n)} tok/s` : "—";
  }
  function percent(value) {
    const n = Number(value);
    return Number.isFinite(n) && n >= 0 ? `${numberFmt.format(n * 100)}%` : "—";
  }
  function time(value) {
    if (!value) return "—";
    const d = new Date(typeof value === "number" ? value * 1000 : value);
    return Number.isNaN(d.valueOf()) ? "—" : dateFmt.format(d);
  }
  // Usage figures carry explicit provenance (known/estimated/unknown). An
  // unknown or estimated value is never rendered as a bare known number:
  // unknown prints "unknown", an estimate is visibly prefixed with "~".
  function batchUsageText(figure) {
    if (!figure || typeof figure !== "object") return "unknown";
    const prov = figure.provenance;
    const val = figure.value;
    if (prov === "unknown" || val === null || val === undefined) return "unknown";
    if (prov === "estimated") return "~" + integerFmt.format(Number(val));
    if (prov === "known") return integerFmt.format(Number(val));
    return "unknown";
  }
  function batchCostText(figure) {
    const value = batchUsageText(figure);
    if (value === "unknown") return "unknown";
    return "$" + value;
  }
  function batchStateLabel(state) {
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

  function metadataProbeText(probe) {
    if (!probe || probe.configured !== true) return "metadata probing disabled";
    const labels = {
      reachable: "metadata API reachable · inference unverified",
      credential_rejected: "metadata API reachable · credential rejected",
      rate_limited: "metadata API reachable · probe rate limited",
      provider_error: "metadata API returned a provider error",
      endpoint_error: "metadata endpoint returned an error",
      transport_error: "metadata API unreachable",
      credential_unavailable: "no gateway credential for metadata probe",
      route_disabled: "probe skipped · route disabled",
      unsupported: "metadata probing unsupported for this adapter",
      capacity_limited: "probe skipped · route cap reached",
      probe_error: "metadata probe failed",
    };
    const label = labels[probe.status] || "metadata probe state unknown";
    const freshness = probe.stale === true || probe.freshness_state === "stale"
      ? `stale · last known ${label}` : label;
    return `${freshness}${probe.last_observed_at ? ` · ${time(probe.last_observed_at)}` : ""}`;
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
  function setPanelStatus(id, message, isError = false) {
    const node = $(id);
    if (!node) return;
    node.textContent = message || "";
    node.hidden = !message;
    node.classList.toggle("is-error", Boolean(message && isError));
  }
  async function loadPanel(id, label, work) {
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
  function panelStale(id) {
    return !state.panelLoadedAt[id] || Date.now() - state.panelLoadedAt[id] >= 30000;
  }
  function updateConnectionLabel() {
    const signal = $("connection-signal");
    if (state.gatewayStatusConnected === false) {
      signal.className = "signal warn";
      $("connection-label").textContent = state.resourceSucceeded
        ? "Gateway status unavailable · history available"
        : "Gateway status unavailable";
    } else if (state.resourceSucceeded || state.dashboardEverSucceeded) {
      signal.className = "signal good";
      $("connection-label").textContent = "Dashboard connected";
    } else {
      signal.className = "signal unknown";
      $("connection-label").textContent = "Waiting for dashboard data";
    }
    updateLiveConnectionLabels();
  }
  function updateLiveConnectionLabels() {
    const age = state.liveLastReceived ? Date.now() - state.liveLastReceived : Infinity;
    // SSE event freshness is tracked separately from HTTP fallback
    // snapshot freshness (liveLastReceived). A successful poll must
    // never make a stalled stream look connected.
    const feedAge = state.liveEventLastReceived
      ? Date.now() - state.liveEventLastReceived : Infinity;
    const gatewaySignal = $("gateway-connection-signal");
    const gatewayLabel = $("gateway-connection-label");
    if (state.liveSnapshot?.gateway_connected === true) {
      gatewaySignal.className = "signal good";
      gatewayLabel.textContent = "Gateway connected";
    } else if (state.liveSnapshot?.gateway_connected === false) {
      gatewaySignal.className = "signal bad";
      gatewayLabel.textContent = "Gateway unavailable";
    } else {
      gatewaySignal.className = "signal unknown";
      gatewayLabel.textContent = "Gateway status unknown";
    }
    const feedSignal = $("live-feed-signal");
    const feedLabel = $("live-feed-label");
    if (state.liveFeedConnected && feedAge <= 10000) {
      feedSignal.className = "signal good";
      feedLabel.textContent = "Live stream connected";
    } else if (feedAge > 10000) {
      feedSignal.className = "signal bad";
      feedLabel.textContent = "Live stream stale";
    } else {
      feedSignal.className = "signal warn";
      feedLabel.textContent = "Live stream disconnected · polling fallback";
    }
    const telemetrySignal = $("telemetry-freshness-signal");
    const telemetryLabel = $("telemetry-freshness-label");
    const checkedAt = Number(state.liveSnapshot?.telemetry?.last_checked_at);
    const indexAge = Number.isFinite(checkedAt) && checkedAt > 0
      ? Date.now() - checkedAt * 1000 : Infinity;
    if (state.liveSnapshot && state.liveSnapshot.telemetry_current === false) {
      telemetrySignal.className = "signal bad";
      telemetryLabel.textContent = "Telemetry unavailable";
    } else if (age > 10000 || indexAge > 10000 || !state.liveSnapshot) {
      telemetrySignal.className = "signal warn";
      telemetryLabel.textContent = "Telemetry snapshot stale";
    } else if (state.liveSnapshot.telemetry_current === true) {
      telemetrySignal.className = "signal good";
      telemetryLabel.textContent = state.liveSnapshot.telemetry?.partial
        ? "Telemetry current · history gaps recorded" : "Telemetry current";
    } else { telemetrySignal.className = "signal unknown"; telemetryLabel.textContent = "Telemetry freshness unknown"; }
  }
  function renderLiveSnapshot(snapshot, viaEvent = false) {
    if (!snapshot || typeof snapshot !== "object") return;
    state.liveSnapshot = snapshot;
    state.liveLastReceived = Date.now();
    // Only actual SSE snapshot events advance event freshness; HTTP
    // fallback snapshots advance liveLastReceived above (telemetry
    // freshness) but must not make the stream look connected.
    if (viaEvent) state.liveEventLastReceived = state.liveLastReceived;
    document.documentElement.dataset.liveSequence = String(snapshot.sequence ?? "");
    document.documentElement.dataset.liveIndexedRequests = String(snapshot.telemetry?.indexed_requests ?? "");
    document.documentElement.dataset.liveCompletedRequests = String(snapshot.settled_history?.completed_requests ?? "");
    const history = snapshot.settled_history || {};
    const capacity = snapshot.live_capacity || {};
    $("live-capacity").textContent = capacity.active == null && capacity.queued == null
      ? "—" : `${count(capacity.active)} / ${count(capacity.queued)}`;
    $("live-rps").textContent = history.requests_per_second == null
      ? "—" : numberFmt.format(history.requests_per_second);
    const reported = Number(history.reported_input_tokens_per_second || 0)
      + Number(history.reported_output_tokens_per_second || 0);
    const estimated = Number(history.estimated_input_tokens_per_second || 0);
    const estimatedOutput = Number(history.estimated_output_tokens_per_second || 0);
    const estimatedTotal = estimated + estimatedOutput;
    const sampleNote = history.sample_truncated
      ? "Newest 5,000 settled requests sampled" : "Settled usage only";
    $("live-tokens").textContent = reported > 0
      ? `${numberFmt.format(reported)} reported tok/s`
      : estimatedTotal > 0 ? `~${numberFmt.format(estimatedTotal)} estimated tok/s` : "—";
    $("live-tokens-note").textContent = estimatedTotal > 0 && reported > 0
      ? `~${numberFmt.format(estimatedTotal)} estimated tok/s, including ${numberFmt.format(estimated)} estimated input · ${sampleNote}`
      : `${sampleNote}; input estimates are labeled separately`;
    const outcomes = history.outcomes || {};
    const completed = Number(history.completed_requests || 0);
    const successes = Number(outcomes.verified_success || 0);
    const failures = Math.max(0, completed - successes);
    $("live-retries").textContent = `${count(history.retries || 0)} / ${count(failures)}`;
    const cost = history.estimated_cost_usd;
    $("live-cost").textContent = cost == null ? "—" : `~$${Number(cost).toFixed(4)}`;
    $("live-cost-note").textContent = cost == null
      ? `Reported billed cost unavailable; no estimate in window · ${sampleNote}`
      : `${count(history.estimated_cost_requests)} estimated request costs · billed cost unavailable · ${sampleNote}`;
    renderReadiness(snapshot.gateway || {});
    renderProviders(capacity.providers || [], $("overview-providers"), true);
    renderLiveActivity(snapshot.runtime || {}, snapshot.generated_at);
    freshness(snapshot.telemetry || {});
    updateLiveConnectionLabels();
  }
  function connectLiveFeed() {
    if (!state.authenticated || !window.EventSource) return;
    if (state.liveSource) state.liveSource.close();
    const source = new EventSource("/api/events");
    state.liveSource = source;
    source.onopen = () => {
      state.liveFeedConnected = true;
      updateLiveConnectionLabels();
    };
    source.addEventListener("snapshot", (event) => {
      try { renderLiveSnapshot(JSON.parse(event.data), true); }
      catch (_) { state.liveFeedConnected = false; }
    });
    source.onerror = () => {
      state.liveFeedConnected = false;
      updateLiveConnectionLabels();
    };
  }
  async function pollLiveFallback() {
    // Poll when SSE events are stale, not when fallback snapshots are
    // fresh: a stalled stream must keep receiving fallback snapshots
    // instead of being masked by its own last poll.
    if (!state.authenticated || (state.liveFeedConnected &&
        state.liveEventLastReceived &&
        Date.now() - state.liveEventLastReceived < 10000)) return;
    try {
      const response = await fetch("/api/live", { cache: "no-store" });
      const snapshot = await response.json();
      if (response.ok) renderLiveSnapshot(snapshot);
      else throw new Error("live snapshot unavailable");
    } catch (_) {
      state.liveLastReceived = 0;
      updateLiveConnectionLabels();
    }
  }
  function query(values) {
    const params = new URLSearchParams();
    Object.entries(values).forEach(([k, v]) => {
      if (v !== "" && v !== null && v !== undefined) params.set(k, String(v));
    });
    return params.toString();
  }
  async function api(path, options = {}) {
    let response;
    try {
      response = await fetch(path, { cache: "no-store", ...options });
    } catch (error) {
      const reason = error instanceof Error && error.message ? `: ${error.message}` : "";
      throw new Error(`Dashboard fetch failed for ${String(path).split("?", 1)[0]}${reason}`);
    }
    let payload;
    try { payload = await response.json(); }
    catch (_) { throw new Error(`Dashboard API returned invalid JSON (${response.status}).`); }
    if (!response.ok) {
      const error = payload && payload.error;
      throw new Error(typeof error === "object" ? text(error.message, `Request failed (${response.status})`) : text(error, `Request failed (${response.status})`));
    }
    const controlResponse = ["/api/settings", "/api/policies", "/api/routes", "/api/credentials/rotate", "/api/credentials/create", "/api/client-keys/create", "/api/client-keys/rotate", "/api/client-keys/revoke"].includes(String(path).split("?", 1)[0]);
    if (!payload || (!controlResponse && payload.schema_version !== 1)) throw new Error("Unsupported telemetry response schema.");
    return payload;
  }
  function commonFilters() {
    return { window: state.window, provider: state.provider, model: state.model };
  }
  function freshness(meta) {
    if (!meta) return;
    const partial = Boolean(meta.partial);
    const sourceMismatch = meta.gateway_source_match === false;
    const integrityIssues = Number(meta.historical_integrity_issues || 0);
    const caughtUpWithGaps = integrityIssues > 0 && !meta.backlog;
    const lag = Number(meta.lag_seconds);
    const sourceTime = meta.last_ingested_at ? `through ${time(meta.last_ingested_at)}` : "No finalized records indexed";
    const detail = `${sourceTime}${Number.isFinite(lag) ? ` · ${count(lag)} sec lag` : ""}`;
    $("coverage-value").textContent = sourceMismatch ? "Source mismatch" : caughtUpWithGaps ? "Caught up · gaps" : partial ? "Partial" : (meta.last_ingested_at ? "Current" : "No data");
    $("coverage-value").className = `signal-value tone-${sourceMismatch || partial || !meta.last_ingested_at ? "warn" : "good"}`;
    $("coverage-detail").textContent = `${detail}${sourceMismatch ? " · indexed log differs from active gateway" : ""}${meta.malformed_records || meta.dropped_records ? ` · ${count(meta.malformed_records || 0)} malformed, ${count(meta.dropped_records || 0)} dropped` : ""}`;
    $("coverage-label").textContent = sourceMismatch ? "Gateway log source mismatch" : caughtUpWithGaps ? "Indexer caught up · current-window completeness unknown" : partial ? "History is partial" : (meta.last_ingested_at ? "History index caught up" : "No telemetry indexed");
    state.evidenceNotices.sourceMismatch = sourceMismatch
      ? "Dashboard telemetry is not reading the active gateway request log." : "";
    state.evidenceNotices.partial = partial
      ? (meta.message || "Indexed history is incomplete; do not treat current results as a complete window.") : "";
    const messages = Object.values(state.evidenceNotices).filter(Boolean);
    setNotice(messages.join(" "), true);
    if (integrityIssues > 0 || meta.unclassified_legacy_issues > 0 || meta.partial_line) {
      const link = document.createElement("button");
      link.id = "ingestion-diagnostics-link";
      link.type = "button";
      link.className = "notice-link";
      link.textContent = "Open ingestion diagnostics";
      link.addEventListener("click", () => changeView("diagnostics"));
      $("evidence-notice").append(document.createTextNode(" "), link);
    }
  }
  function renderReadiness(gateway) {
    const live = gateway?.liveness || {};
    const readiness = gateway?.readiness || {};
    const connection = gateway?.data_source || {};
    if (typeof connection.connected === "boolean") {
      state.gatewayStatusConnected = connection.connected;
    }
    const liveLabel = live.process_alive === true ? "Alive" : live.process_alive === false ? "Not alive" : "Unknown";
    setSignal("liveness-value", "liveness-detail", liveLabel, live.status ? `Process probe · ${live.status}` : "Process liveness unavailable", live.process_alive === true ? "good" : live.process_alive === false ? "bad" : "muted");
    let readinessLabel = "Readiness unknown";
    let readinessTone = "muted";
    let readinessDetail = "No readiness evidence";
    // A genuine serving withdrawal (draining/unavailable admission, an
    // incomplete runtime publication, a credential-health block, or a
    // configured-but-dead core provider) outweighs the not-configured label:
    // the gateway is NOT serving even when the opt-in operational views are
    // off. Only when admission is serving and no withdrawal is reported does
    // the not-configured/unknown state mean "operator chose not to monitor".
    const admissionState = readiness.admission && readiness.admission.state;
    const withdrawing = readiness.ready === false && (
      readiness.status === "unready"
      || (admissionState && admissionState !== "ready"));
    if (readiness.ready === true) {
      const unverified = (readiness.unverified_providers || []).length;
      readinessLabel = unverified ? "Dispatchable · provider unverified" : readiness.status === "degraded" ? "Degraded · serving" : "Ready";
      readinessDetail = `${(readiness.core_usable || []).length} usable core route(s)${(readiness.degraded_providers || []).length ? ` · ${readiness.degraded_providers.length} degraded` : ""}${unverified ? ` · ${unverified} provider(s) have no confirming outcome` : ""}`;
      readinessTone = unverified ? "warn" : readiness.status === "degraded" ? "warn" : "good";
    } else if (withdrawing) {
      readinessLabel = "Not serving";
      readinessDetail = `${(readiness.degraded_providers || []).length} route(s) reported unavailable`;
      readinessTone = "bad";
    } else if (readiness.configured === false || readiness.status === "unknown") {
      readinessLabel = "Not monitored";
      readinessDetail = "Provider health checks are off; availability is unknown. Request outcomes are shown separately.";
      readinessTone = "muted";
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
    const ranked = items.slice();
    if (compact) ranked.sort((a, b) => {
      const score = (item) => Number(item.errors || 0) * 5 +
        Number(item.incomplete_requests || 0) * 5 + Number(item.uncertain_outcomes || 0) * 4 +
        Number(item.delivery_failures || 0) * 3 + Number(item.downstream_disconnects || 0) * 2;
      return score(b) - score(a) || Number(b.provider_time_avg_ms || 0) - Number(a.provider_time_avg_ms || 0) || Number(b.requests || 0) - Number(a.requests || 0);
    });
    ranked.forEach((item) => {
      const line = document.createElement("div");
      line.className = compact ? "provider-line" : "provider-line provider-line-table";
      const main = document.createElement("div");
      main.className = "provider-line-main";
      const name = document.createElement("strong");
      const providerName = item.provider === "nvidia_nim"
        ? "NVIDIA NIM (nvidia_nim)" : item.provider;
      const modelName = item.model || "No model observed";
      name.textContent = [item.environment, item.route, providerName, item.account, modelName].filter(Boolean).join(" / ") || "Provider identity unavailable";
      main.append(name);
      const sub = document.createElement("small");
      const percentiles = item.latency_percentiles_ms || {};
      const upstream = percentiles.upstream_service_ms || {};
      const total = percentiles.request_total_ms || {};
      const availability = item.availability || {};
      const availabilityText = availability.verified === true
        ? `last request ${availability.usable ? "succeeded" : "failed"}`
        : "request reliability unverified";
      const probeText = metadataProbeText(availability.probe);
      const latestFailure = item.last_failure_at ? ` · last non-success ${time(item.last_failure_at)}` : "";
      const routeState = routeRuntimeText(item.route_runtime);
      sub.textContent = `${count(item.requests)} observed requests · ${count(item.successes)} successful · upstream p50/p95 ${duration(upstream.p50)} / ${duration(upstream.p95)} · total p95 ${duration(total.p95)} · ${availabilityText} · ${probeText} · ${routeState} · ${modelAdmissionText(item.model_admission)}${latestFailure}`;
      main.append(sub);
      line.append(main);
      const availabilityState = item.availability?.state || item.outcome_state || "Unknown";
      const stateLabel = availabilityState === "not monitored" ? "Not monitored"
        : availabilityState === "request_ok" ? "Recent request OK"
          : availabilityState === "request_failed" ? "Recent request failed" : availabilityState;
      const stateBadge = badge(stateLabel, toneFor(availabilityState));
      line.append(stateBadge);
      target.append(line);
    });
  }
  function routeRuntimeText(route) {
    if (!route || typeof route !== "object") return "route runtime unknown";
    const states = [];
    states.push(route.configured === true ? "configured" : route.configured === false ? "not configured" : "configuration unknown");
    if (route.static_disabled) states.push("startup-disabled");
    else if (route.runtime_disabled || route.disabled) states.push("operator-disabled");
    if (route.cooling_down) states.push("cooling down");
    if (route.throttled) states.push("throttled");
    if (route.degraded) states.push("degraded");
    if (route.draining) states.push("draining");
    if (route.circuit_state && route.circuit_state !== "closed" && route.circuit_state !== "unknown") states.push(`circuit ${route.circuit_state}`);
    if (route.active_model_throttle_count) states.push(`${count(route.active_model_throttle_count)} model throttle(s)`);
    if (route.route_eligible === true) states.push("route-level eligible");
    if (route.route_eligible === false) states.push("route-level blocked");
    if (route.route_eligible == null) states.push("route eligibility unknown");
    return `${states.join(" · ")} (caller/model checks are request-specific)`;
  }
  function modelAdmissionText(admission) {
    if (!admission || admission.observed !== true) {
      return "Model admission capacity unavailable";
    }
    const active = count(admission.active);
    const limit = count(admission.concurrency_limit);
    const waiting = count(admission.queued ?? 0);
    const ceiling = admission.ceiling == null ? null : Number(admission.ceiling);
    const currentLimit = Number(admission.concurrency_limit);
    const cap = Number.isFinite(ceiling) && Number.isFinite(currentLimit)
      && currentLimit < ceiling
      ? `adaptive model cap ${limit} / ${count(ceiling)}`
      : `model cap ${limit}`;
    let result = `${active} active · ${cap} · ${waiting} queued`;
    if (admission.paused === true) {
      const reason = text(admission.pause_reason, "provider throttle").replaceAll("_", " ");
      const remaining = Number(admission.paused_remaining_seconds);
      result += ` · paused: ${reason}${Number.isFinite(remaining) && remaining > 0
        ? ` for ${duration(remaining * 1000)}` : ""}`;
    }
    return result;
  }
  function renderOutcomeBreakdown(breakdown = {}) {
    const target = $("outcome-breakdown");
    const counts = breakdown.counts || {};
    const entries = outcomeSeries.filter(([key]) => Number(counts[key] || 0) > 0);
    target.replaceChildren();
    const nonSuccess = Number(breakdown.non_success_count || 0);
    const total = Number(breakdown.request_count || 0);
    $("outcome-summary").textContent = total
      ? `${count(nonSuccess)} non-success · ${percent(breakdown.non_success_rate)} of ${count(total)}`
      : "No requests in window";
    if (!entries.length) {
      const empty = document.createElement("div");
      empty.className = "empty-state";
      empty.textContent = total ? "No outcome counts were classified." : "No finalized requests in this window.";
      target.append(empty);
      return;
    }
    entries.forEach(([key, label, color]) => {
      const button = document.createElement("button");
      button.type = "button";
      button.className = "outcome-item";
      button.setAttribute("aria-label", `${label}: ${count(counts[key])} requests. Open filtered traffic.`);
      const marker = document.createElement("span");
      marker.className = "outcome-marker";
      marker.style.backgroundColor = color;
      const name = document.createElement("span");
      name.className = "outcome-name";
      name.textContent = label;
      const value = document.createElement("strong");
      value.textContent = count(counts[key]);
      button.append(marker, name, value);
      button.addEventListener("click", () => {
        state.outcome = key;
        $("outcome-filter").value = key;
        changeView("traffic");
      });
      target.append(button);
    });
  }
  function renderOverview(data) {
    state.overview = data;
    state.latest = data;
    renderReadiness(data.gateway || {});
    renderSource(data.source_identity);
    freshness(data.completeness);
    const k = data.kpis || {};
    const capacity = data.runtime?.runtime_capacity || {};
    const workers = capacity.worker_pool || {};
    $("kpi-rpm").textContent = k.requests_per_minute == null ? "—" : count(k.requests_per_minute);
    $("kpi-rpm-note").textContent = text(k.requests_per_minute == null ? "No measured requests in this window" : k.rate_basis, "Server-indexed requests / minute");
    $("kpi-active").textContent = k.active == null && k.queued == null ? "—" : `${count(k.active)} / ${count(k.queued)}`;
    const capacityNote = k.capacity == null ? "Admission capacity unavailable" : `${count(k.capacity)} admission capacity`;
    const workerNote = workers.available === true
      ? ` · HTTP workers ${count(workers.active)} / ${count(workers.limit)} · ${count(capacity.workers_waiting_for_admission)} waiting admission`
      : " · HTTP worker status unavailable";
    $("kpi-active-note").textContent = `${capacityNote}${workerNote}`;
    $("kpi-cache").textContent = k.cache_reuse_rate == null ? "—" : percent(k.cache_reuse_rate);
    $("kpi-cache-note").textContent = k.cache_evidence_coverage == null ? "No valid cache denominator" : `${percent(k.cache_evidence_coverage)} requests have valid cache evidence`;
    $("kpi-errors").textContent = k.non_success_requests == null ? "—" : count(k.non_success_requests);
    $("kpi-errors-note").textContent = k.non_success_rate == null
      ? "No measured window" : `${percent(k.non_success_rate)} of requests · all attributed outcomes`;
    renderProviders(data.providers || [], $("overview-providers"), true);
    renderOutcomeBreakdown(data.outcome_breakdown || {});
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
      state.settingMutability = { ...(runtime.setting_mutability || {}) };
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
      renderSettingMutability(state.settingMutability, runtime.restart_required_settings || []);
      refreshDirtyState();
    }
  }
  // Label every control with how its value can be changed. A setting the
  // gateway classifies as restart-required must not look like it applies
  // on submit, so the badge is derived from the gateway's own
  // classification rather than from the interface.
  function renderSettingMutability(mutability, restartRequired) {
    settingFields.forEach((name) => {
      const input = $("settings-form").elements.namedItem(name);
      if (!input) return;
      const wrapper = input.closest("label");
      if (!wrapper) return;
      let badge = wrapper.querySelector(".mutability-badge");
      if (!badge) {
        badge = document.createElement("span");
        badge.className = "mutability-badge";
        wrapper.append(badge);
      }
      const kind = mutability[name] || "hot_reloadable";
      badge.textContent = kind === "restart_required" ? "restart required" : "hot reloadable";
      badge.dataset.kind = kind;
    });
    const host = $("restart-required-list");
    if (!host) return;
    host.replaceChildren();
    const names = Object.keys(mutability).filter((name) => mutability[name] === "restart_required");
    if (!names.length) {
      const empty = document.createElement("p");
      empty.className = "footnote";
      empty.textContent = "Every published setting can be changed on the running gateway.";
      host.append(empty);
      return;
    }
    const note = document.createElement("p");
    note.className = "footnote";
    note.textContent = `These settings need a gateway restart to take effect: ${names.join(", ")}.`;
    host.append(note);
    if (restartRequired.length) {
      const other = document.createElement("p");
      other.className = "footnote";
      other.textContent = `Also restart-required and not editable here: ${restartRequired.join(", ")}.`;
      host.append(other);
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
  async function loadSeries(canvasId, metaId) {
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
  function drawSeries(canvas, buckets, tooltip) {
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
  function drawQueueSeries(canvas, buckets, tooltip) {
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
  function renderOutcomeTable(targetId, buckets) {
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
  function renderLatencyTable(targetId, buckets) {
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
  async function loadOverview(poll = false) {
    const tasks = [];
    if (!poll || panelStale("overview-summary-status")) {
      tasks.push(loadPanel("overview-summary-status", "Overview summary", async () => {
        const result = await api(`/api/overview?${query({ window: state.window })}`);
        renderOverview(result);
      }));
    }
    if (!poll || panelStale("overview-chart-status")) {
      tasks.push(loadPanel("overview-chart-status", "Request activity", () => loadSeries("overview-chart", "overview-series-meta")));
    }
    if (!poll || panelStale("overview-history-status")) {
      tasks.push(loadPanel("overview-history-status", "Recent requests", () => loadRequests(true, true)));
    }
    await Promise.all(tasks);
  }
  async function loadTraffic(reset = false, poll = false) {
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
  function renderLiveActivity(runtime, generatedAt) {
    const capacity = runtime.runtime_capacity || {};
    const workers = capacity.worker_pool || {};
    const target = $("traffic-live");
    if (!target) return;
    if (workers.available !== true) {
      target.textContent = "Live gateway capacity unavailable · waiting for authenticated status";
      target.dataset.state = "unknown";
      return;
    }
    target.dataset.state = workers.saturated ? "busy" : "live";
    target.textContent = `Live gateway · HTTP workers ${count(workers.active)} / ${count(workers.limit)} · admitted streams ${count(capacity.admitted_inflight_streams)} · waiting for admission ${count(capacity.workers_waiting_for_admission)} · waiting for worker ${count(workers.waiting_for_worker)} · refreshed ${time(generatedAt)}`;
  }
  async function loadCallers() {
    const result = await api(`/api/overview?${query({ window: state.window })}`);
    renderCallers(result.caller_attribution || {});
    renderSourceIps(result.source_ip_attribution || {});
  }
  function renderCallers(attribution) {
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
  function renderSourceIps(attribution) {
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
  async function loadMuseActivity() {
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
  async function loadRequests(reset, compact) {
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
  async function loadProviders() {
    const result = await api(`/api/providers?${query(commonFilters())}`);
    applyRows(result.providers, $("provider-rows"), 17, (item) => {
      const row = document.createElement("tr");
      const providerName = item.provider === "nvidia_nim"
        ? "NVIDIA NIM (nvidia_nim)" : item.provider;
      const managedKeys = (item.managed_credentials || []).map((key) =>
        `${text(key.status, "unknown")} · ${key.fingerprint || "fingerprint unavailable"} · ${key.in_flight == null ? "in-flight unknown" : `${count(key.in_flight)} in flight`}`);
      const observedFingerprint = item.credential_fingerprint
        ? `request fingerprint ${item.credential_fingerprint}` : "request fingerprint unavailable";
      const credentialEvidence = `${text(item.credential_reference, "provider key ref unavailable")} · ${managedKeys.join("; ") || observedFingerprint}`;
      cell(row, [item.environment, item.route].filter(Boolean).join(" / ")); cell(row, providerName); cell(row, item.account); cell(row, item.model || "No model observed"); cell(row, credentialEvidence);
      cell(row, routeRuntimeText(item.route_runtime));
      const stateCell = document.createElement("td");
      const availability = item.availability || {};
      const probeLabels = {
        reachable: "API reachable", credential_rejected: "Credential rejected",
        rate_limited: "Probe rate limited", provider_error: "API error",
        endpoint_error: "Endpoint error", transport_error: "API unreachable",
        credential_unavailable: "Probe credential unavailable",
        route_disabled: "Probe skipped", unsupported: "Probe unsupported",
        capacity_limited: "Probe cap reached", probe_error: "Probe error",
      };
      const label = availability.probe?.configured === true
        ? probeLabels[availability.probe.status] || "Probe state unknown"
        : availability.verified === true
          ? availability.usable === true ? "Recent request OK" : "Recent request failed"
          : availability.configured === false ? "Not monitored" : "Configured · unverified";
      stateCell.append(badge(label, toneFor(label)));
      const evidence = document.createElement("small"); evidence.className = "availability-evidence";
      const requestEvidence = availability.verified === true
        ? `${availability.evidence_source} · ${availability.last_observed_at ? time(availability.last_observed_at) : "no observation time"} · ${text(availability.reason, "Reason unavailable")}`
        : "request reliability unverified";
      evidence.textContent = `${metadataProbeText(availability.probe)} · ${requestEvidence}`;
      stateCell.append(evidence); row.append(stateCell);
      const admission = document.createElement("small");
      admission.className = "model-admission-evidence";
      admission.textContent = modelAdmissionText(item.model_admission);
      stateCell.append(admission);
      cell(row, item.requests); cell(row, item.errors);
      cell(row, item.downstream_disconnects);
      cell(row, item.uncertain_outcomes);
      cell(row, item.delivery_failures);
      const rate = item.completed_requests_per_second;
      cell(row, rate == null ? "—" : `${Number(rate).toFixed(3)} / s`);
      const percentiles = item.latency_percentiles_ms || {};
      const formatPercentiles = (phase) => {
        const values = percentiles[phase] || {};
        return [values.p50, values.p95, values.p99].map(duration).join(" / ");
      };
      cell(row, formatPercentiles("request_total_ms"));
      cell(row, formatPercentiles("admission_wait_ms"));
      cell(row, formatPercentiles("upstream_service_ms"));
      cell(row, duration(item.provider_time_avg_ms));
      return row;
    });
    const coverage = text(result.coverage?.message, "");
    const sampleCapped = (result.providers || []).some(
      (item) => item.latency_sample_complete === false);
    $("provider-coverage").textContent = coverage +
      (sampleCapped ? " Latency percentiles use the capped recent sample." : "");
    renderOptions($("provider-filter"), result.filters?.providers || [], "All providers");
    renderOptions($("model-filter"), result.filters?.models || [], "All models");
    $("provider-filter").value = state.provider;
    $("model-filter").value = state.model;
    freshness(result.completeness);
  }
  async function loadCache() {
    const result = await api(`/api/cache?${query(commonFilters())}`);
    const summary = result.summary || {};
    // Reported, unknown, unsupported, and zero are distinct: null renders
    // as "unknown" (or "unsupported" when the provider row says so),
    // never as a bare 0, and a reported 0 renders as 0.
    const fmtTokens = (v, state) => v == null
      ? (state === "UNSUPPORTED" ? "unsupported" : "unknown")
      : count(v);
    const fmtRate = (v, state) => v == null
      ? (state === "UNSUPPORTED" ? "unsupported" : "unknown")
      : percent(v);
    $("cache-reads").textContent = fmtTokens(summary.read_tokens, summary.evidence_state);
    $("cache-writes").textContent = fmtTokens(summary.write_tokens, summary.evidence_state);
    $("cache-ratio").textContent = fmtRate(summary.reuse_rate, summary.evidence_state);
    $("cache-coverage").textContent = fmtRate(summary.coverage, summary.evidence_state);
    $("cache-coverage-note").textContent = `${count(summary.measured_requests)} measured / ${count(summary.eligible_requests)} eligible requests`;
    applyRows(result.providers, $("cache-rows"), 9, (item) => {
      const row = document.createElement("tr");
      cell(row, [item.environment, item.route, item.provider].filter(Boolean).join(" / ")); cell(row, item.account); cell(row, item.model);
      cell(row, fmtTokens(item.read_tokens, item.evidence_state)); cell(row, fmtTokens(item.write_tokens, item.evidence_state));
      cell(row, fmtRate(item.reuse_rate, item.evidence_state));
      cell(row, fmtRate(item.coverage, item.evidence_state));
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
    const completeness = result.completeness || {};
    const issueRows = completeness.recent_ingestion_issues || [];
    const issueCounts = completeness.ingestion_issue_counts || {};
    const totalIssues = Number(completeness.historical_integrity_issues || 0);
    const unknownIssues = Number(completeness.unclassified_legacy_issues || 0);
    const issueKinds = Object.entries(issueCounts).map(([reason, value]) => `${reason.replaceAll("_", " ")} ${count(value)}`).join(" · ");
    $("ingestion-issue-summary").textContent = `${count(totalIssues)} indexed issue(s)${issueKinds ? ` · ${issueKinds}` : ""} · ${count(unknownIssues)} legacy reason(s) unavailable${completeness.backlog ? " · indexing backlog present" : " · no indexing backlog"}`;
    const issueBody = $("ingestion-issue-rows");
    const diagnosticIssues = issueRows.slice();
    if (unknownIssues) diagnosticIssues.push({ reason: "unclassified_legacy", encountered_at: null, record_timestamp: null, time_range_known: false, count: unknownIssues });
    if (!diagnosticIssues.length) emptyRow(issueBody, 4, "No ingestion diagnostics.");
    else {
      issueBody.replaceChildren();
      diagnosticIssues.forEach((issue) => {
        const row = document.createElement("tr");
        cell(row, issue.encountered_at ? time(issue.encountered_at) : "Not retained");
        const labels = { invalid_json: "Invalid JSON", invalid_schema: "Invalid request schema", oversized_record: "Oversized record", incomplete_line: "Incomplete or truncated line", unclassified_legacy: "Legacy issue; reason unavailable" };
        cell(row, `${labels[issue.reason] || "Other ingestion issue"}${issue.count ? ` · ${count(issue.count)}` : ""}`);
        cell(row, issue.record_timestamp ? time(issue.record_timestamp) : "Unknown");
        cell(row, issue.time_range_known ? "Record time known" : "Could affect current window");
        issueBody.append(row);
      });
    }
    applyRows(result.diagnostics, $("diagnostic-rows"), 6, (item) => {
      const row = document.createElement("tr");
      cell(row, time(item.timestamp_completed)); cell(row, item.environment); cell(row, item.provider);
      cell(row, item.diagnostic_category || item.gateway_error_code || item.final_gateway_outcome);
      cell(row, item.retry_count ? `${count(item.retry_count)} retry${item.retry_count === 1 ? "" : "ies"}` : "not retried");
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
  function addLatencyWaterfall(attempt) {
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
  async function loadCurrentView(poll = false) {
    if (state.view === "overview") return loadOverview(poll);
    if (state.view === "traffic") {
      const reset = !poll || !state.trafficLoaded;
      state.trafficLoaded = true;
      return loadTraffic(reset, poll);
    }
    if (state.view === "providers") return loadPanel("providers-status", "Provider data", () => loadProviders());
    if (state.view === "cache") return loadPanel("cache-status", "Cache data", () => loadCache());
    if (state.view === "diagnostics") return loadPanel("diagnostics-status", "Diagnostics", () => loadDiagnostics());
    if (state.view === "settings") {
      return loadPanel("overview-summary-status", "Settings overview", async () => {
        const result = await api(`/api/overview?${query({ window: state.window })}`);
        renderOverview(result);
      });
    }
    if (state.view === "policies") {
      // Keep the operator's in-progress policy edits intact during polling.
      if (poll && state.policyDirty) return;
      return loadPolicies();
    }
    if (state.view === "credentials") return loadCredentials();
    if (state.view === "batches") return loadPanel("batches-status-row", "Batch data", () => loadBatches(true));
  }
  async function refresh(poll = false) {
    if (!state.authenticated) return;
    if (state.refreshing) {
      // User-driven changes (time range, filters, view navigation, or the
      // Refresh button) must not disappear behind an in-flight poll. Remember
      // one fresh load using the latest state; background polls remain
      // coalesced and do not add work.
      if (!poll) state.refreshAgain = true;
      return;
    }
    state.refreshing = true;
    state.refreshSuccesses = 0;
    state.resourceSucceeded = false;
    setNotice("");
    try {
      await loadCurrentView(poll);
      updateConnectionLabel();
      if (state.refreshSuccesses) $("last-updated").textContent = `Updated ${new Date().toLocaleTimeString()}`;
    } catch (error) {
      updateConnectionLabel();
      if (!state.refreshSuccesses) $("last-updated").textContent = "Refresh failed";
      setNotice(error.message);
    } finally {
      state.refreshing = false;
      if (state.refreshAgain) {
        state.refreshAgain = false;
        setTimeout(() => refresh(false), 0);
      }
    }
  }
  function changeView(name) {
    if (!pageCopy[name]) return;
    state.view = name;
    if ($("outcome-filter")) $("outcome-filter").value = state.outcome;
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
      state.provider = $("provider-filter").value; state.model = $("model-filter").value; state.outcome = $("outcome-filter").value;
      state.sourceIp = $("source-ip-filter").value.trim();
      state.caller = $("caller-filter").value.trim(); refresh();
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
    $("login-form").addEventListener("submit", submitLogin);
    $("logout-button").addEventListener("click", logout);
    $("policy-reload").addEventListener("click", loadPolicies);
    $("policy-form").addEventListener("submit", submitPolicies);
    $("batch-policy-reload").addEventListener("click", loadPolicies);
    $("batch-policy-form").addEventListener("submit", submitBatchPolicy);
    ["policy-form", "batch-policy-form"].forEach((id) => {
      $(id).addEventListener("input", () => { state.policyDirty = true; });
      $(id).addEventListener("change", () => { state.policyDirty = true; });
    });
    $("batches-refresh").addEventListener("click", () => loadBatches(true));
    $("batch-preview").addEventListener("click", () => batchComposerParse());
    $("batch-composer-form").addEventListener("submit", submitBatchComposer);
    $("batch-more").addEventListener("click", () => loadBatches(false));
    $("credentials-refresh").addEventListener("click", loadCredentials);
    $("credential-create-form").addEventListener("submit", submitCredentialCreation);
    $("rotation-form").addEventListener("submit", submitRotation);
    $("client-keys-refresh").addEventListener("click", () => loadClientKeys(true));
    $("client-key-environments").addEventListener("change", (event) => {
      if (event.target.matches('input[name="environments"]')) state.clientKeyEnvDirty = true;
    });
    $("client-key-create-form").addEventListener("submit", submitClientKey);
    $("client-key-issued-dismiss").addEventListener("click", () => {
      clearIssuedClientKey();
    });
    window.addEventListener("resize", () => {
      const overviewSeries = state.seriesByView["overview-chart"];
      const trafficSeries = state.seriesByView["traffic-chart"];
      if (overviewSeries) drawSeries($("overview-chart"), overviewSeries, $("overview-chart-tooltip"));
      if (trafficSeries) {
        drawSeries($("traffic-chart"), trafficSeries, $("traffic-chart-tooltip"));
        drawQueueSeries($("traffic-latency-chart"), trafficSeries, $("traffic-latency-tooltip"));
      }
    });
  }
  // Structured policy editors replace the raw JSON textareas. Each policy
  // declares the shape of its values so the editor never has to guess:
  //   "scalar" - one plain string per entry
  //   "list"   - a comma-separated list of strings per entry
  //   "pairs"  - comma-separated key=value pairs per entry
  //   "json"   - an arbitrary nested object, edited as JSON
  // The submitted value is still the configuration the gateway already
  // accepts; only the editing surface changes.
  const policyFields = [
    ["client_permissions", "Client permissions", "list",
     "Which client keys may use which models, providers, accounts, or permissions."],
    ["client_quotas", "Client quotas", "pairs",
     "Per-client request, token, and spend limits."],
    ["priority_clients", "Priority clients", "scalar",
     "Clients served first when the gateway is saturated."],
    ["environment_providers", "Environment to provider", "scalar",
     "Which upstream provider each environment route uses."],
    ["routing_policy", "Provider/model routing policy", "json",
     "Primary provider and model, fallbacks, and priority."],
    ["declared_models", "Declared models", "scalar",
     "Models this gateway is permitted to serve."],
    ["declared_providers", "Declared providers", "scalar",
     "Upstream providers this gateway is permitted to use."],
    ["declared_accounts", "Declared accounts", "scalar",
     "Upstream accounts this gateway is permitted to use."],
  ];
  function buildPolicyFields() {
    const host = $("policy-fields"); host.replaceChildren();
    policyFields.forEach(([name, label, type, help]) => {
      const section = document.createElement("section"); section.className = "policy-section";
      const heading = document.createElement("div"); heading.className = "subsection-heading";
      const title = document.createElement("h3"); title.textContent = label;
      const count = document.createElement("span"); count.dataset.policyCount = name;
      heading.append(title, count);
      const note = document.createElement("p"); note.className = "footnote"; note.textContent = help;
      const rows = document.createElement("div"); rows.className = "policy-rows"; rows.dataset.policyRows = name;
      const add = document.createElement("button"); add.type = "button"; add.className = "button secondary";
      add.dataset.policyAdd = name; add.textContent = "Add entry";
      // User-initiated Add marks the form dirty so polling preserves
      // the new row. Server-driven rendering (renderPolicyFields)
      // calls addPolicyRow directly and must not mark dirty.
      add.addEventListener("click", () => {
        state.policyDirty = true;
        addPolicyRow(rows, type, "", "");
      });
      section.append(heading, note, rows, add);
      host.append(section);
    });
  }
  function policyRowValues(rows, shape) {
    const entries = [];
    rows.querySelectorAll(".policy-row").forEach((row) => {
      const key = row.querySelector("[data-policy-key]");
      const value = row.querySelector("[data-policy-value]");
      if (!key || !value) return;
      const rawKey = key.value.trim(); const rawValue = value.value.trim();
      if (!rawKey && !rawValue) return;
      entries.push([rawKey, rawValue]);
    });
    const result = {};
    entries.forEach(([key, value]) => {
      switch (shape) {
        case "scalar": result[key] = value; break;
        case "list": result[key] = value ? value.split(",").map((item) => item.trim()).filter(Boolean) : []; break;
        case "pairs": {
          const pairs = {};
          value.split(",").map((item) => item.trim()).filter(Boolean).forEach((pair) => {
            const index = pair.indexOf("=");
            if (index < 1) throw new Error(`“${pair}” must be written as key=value.`);
            const number = Number(pair.slice(index + 1).trim());
            if (!Number.isFinite(number)) throw new Error(`“${pair}” must have a numeric value.`);
            pairs[pair.slice(0, index).trim()] = number;
          });
          result[key] = pairs; break;
        }
        case "json": {
          let parsed;
          try { parsed = value ? JSON.parse(value) : {}; }
          catch (error) { throw new Error(`“${key}” must be valid JSON: ${error.message}`); }
          if (!parsed || Array.isArray(parsed) || typeof parsed !== "object") {
            throw new Error(`“${key}” must be a JSON object.`);
          }
          result[key] = parsed; break;
        }
        default: result[key] = value; break;
      }
    });
    return result;
  }
  function addPolicyRow(rows, shape, key, value) {
    const row = document.createElement("div"); row.className = "policy-row";
    const keyInput = document.createElement("input");
    keyInput.type = "text"; keyInput.placeholder = "name"; keyInput.dataset.policyKey = "";
    keyInput.value = key; keyInput.setAttribute("aria-label", "Entry name");
    row.append(keyInput);
    if (shape === "json") {
      const area = document.createElement("textarea");
      area.rows = 3; area.spellcheck = false; area.dataset.policyValue = "json";
      area.setAttribute("aria-label", "Entry value as JSON");
      area.value = value || "{}";
      row.append(area);
    } else {
      const valueInput = document.createElement("input");
      valueInput.type = "text"; valueInput.dataset.policyValue = shape;
      valueInput.setAttribute("aria-label", "Entry value");
      valueInput.placeholder = shape === "list" ? "comma separated values"
        : shape === "pairs" ? "key=value, key=value" : "value";
      valueInput.value = value;
      row.append(valueInput);
    }
    const remove = document.createElement("button");
    remove.type = "button"; remove.className = "button secondary"; remove.textContent = "Remove";
    remove.addEventListener("click", () => {
      // User-initiated Remove marks dirty; rendering never clicks.
      state.policyDirty = true;
      row.remove(); refreshPolicyCounts();
    });
    row.append(remove);
    rows.append(row);
    refreshPolicyCounts();
  }
  function refreshPolicyCounts() {
    policyFields.forEach(([name, , shape]) => {
      const rows = document.querySelector(`[data-policy-rows="${name}"]`);
      const counter = document.querySelector(`[data-policy-count="${name}"]`);
      if (!rows || !counter) return;
      const size = rows.querySelectorAll(".policy-row").length;
      counter.textContent = size ? `${size} configured` : "not configured";
    });
  }
  function renderPolicyFields(settings) {
    policyFields.forEach(([name, , shape]) => {
      const rows = document.querySelector(`[data-policy-rows="${name}"]`);
      if (!rows) return;
      rows.replaceChildren();
      const value = settings?.[name];
      const entries = (value && typeof value === "object" && !Array.isArray(value))
        ? Object.entries(value) : [];
      entries.forEach(([key, item]) => {
        addPolicyRow(rows, shape, key, policyValueToText(item, shape));
      });
    });
    refreshPolicyCounts();
  }
  function policyValueToText(value, shape) {
    if (shape === "json") return JSON.stringify(value, null, 2);
    if (shape === "list") return Array.isArray(value) ? value.join(", ") : String(value ?? "");
    if (shape === "pairs") {
      if (!value || typeof value !== "object") return String(value ?? "");
      return Object.entries(value).map(([key, item]) => `${key}=${item}`).join(", ");
    }
    return String(value ?? "");
  }
  async function loadPolicies() {
    const result = await api("/api/policies");
    state.policyGeneration = result.generation;
    $("policy-generation").textContent = `Generation ${text(result.generation)}`;
    renderPolicyFields(result.settings || {});
    renderBatchPolicy(result.settings || {}, result.batch_policy || {}, result.generation);
    state.policyDirty = false;
    const host = $("route-controls"); host.replaceChildren();
    if (!result.routes?.length) host.textContent = "No configured environment routes were reported.";
    (result.routes || []).forEach((environment) => {
      const policy = result.route_policies?.[environment] || {};
      const disabled = policy.effective_enabled === false || Object.hasOwn(result.disabled_routes || {}, environment);
      const row = document.createElement("div"); row.className = "route-row";
      const label = document.createElement("strong"); label.textContent = environment;
      const stateLabel = document.createElement("span");
      stateLabel.textContent = policy.static_disabled ? "Disabled by startup configuration" : policy.runtime_disabled ? "Disabled by operator" : disabled ? "Disabled" : "Enabled";
      const button = document.createElement("button"); button.type = "button"; button.className = "button secondary";
      button.textContent = disabled ? "Enable route" : "Disable route";
      if (policy.static_disabled) {
        button.disabled = true;
        button.title = "Change the startup route policy and restart the gateway to enable this route.";
      }
      button.addEventListener("click", () => changeRoute(environment, disabled));
      row.append(label, stateLabel, button); host.append(row);
    });
  }
  async function changeRoute(environment, disabled) {
    const action = disabled ? "enable" : "disable";
    if (!window.confirm(`${action === "disable" ? "Disable" : "Enable"} route “${environment}”?`)) return;
    try {
      await api("/api/routes", { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify({ action, environment }) });
      $("route-message").textContent = `Route ${environment} ${action === "enable" ? "enabled" : "disabled"}.`; await loadPolicies();
    } catch (error) { $("route-message").textContent = error.message; }
  }
  async function submitPolicies(event) {
    event.preventDefault();
    const config = {};
    try {
      policyFields.forEach(([name, , shape]) => {
        const rows = document.querySelector(`[data-policy-rows="${name}"]`);
        if (!rows) return;
        config[name] = policyRowValues(rows, shape);
      });
    } catch (error) { $("policy-message").textContent = error.message; return; }
    if (!window.confirm(`Validate and publish these policy changes against generation ${state.policyGeneration}?`)) return;
    $("policy-message").textContent = "Applying policy…";
    try {
      const result = await api("/api/policies", { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify({ config, expected_generation: state.policyGeneration }) });
      $("policy-message").textContent = `Applied as generation ${result.generation}.`;
      await loadPolicies();
    } catch (error) { $("policy-message").textContent = error.message; }
  }
  function setManagedFormsEnabled(enabled, reason) {
    ["credential-create-form", "rotation-form"].forEach((id) => {
      const form = $(id);
      if (!form) return;
      form.querySelectorAll("input, button").forEach((el) => { el.disabled = !enabled; });
      const msg = $(id === "credential-create-form" ? "credential-create-message" : "rotation-message");
      if (msg && !enabled) msg.textContent = reason;
    });
  }
  function setClientKeyFormEnabled(enabled, reason) {
    const form = $("client-key-create-form");
    if (!form) return;
    form.querySelectorAll("input, button").forEach((el) => { el.disabled = !enabled; });
    const msg = $("client-key-create-message");
    if (msg && !enabled) msg.textContent = reason;
  }
  async function loadCredentials() {
    const status = $("credentials-status");
    const body = $("credential-rows");
    let result;
    try {
      // The credential store reports "unavailable" with a 503 and a body
      // that says which setting enables it. The generic api() helper
      // turns any non-2xx into a thrown error, which would discard that
      // explanation, so read the raw response here.
      const response = await fetch("/api/credentials", { cache: "no-store" });
      result = await response.json();
      if (!response.ok && !(result && result.available === false)) {
        const error = result && result.error;
        throw new Error(typeof error === "object" ? text(error.message, `Request failed (${response.status})`) : text(error, `Request failed (${response.status})`));
      }
      // The api() helper rejects an unversioned payload, and this endpoint
      // is not a control response, so keep that check on the success path.
      if (response.ok && (!result || result.schema_version !== 1)) {
        throw new Error("Unsupported telemetry response schema.");
      }
    } catch (error) { status.textContent = error.message; emptyRow(body, 6, "Credential status unavailable."); await loadClientKeys(); return; }
    if (result.available) {
      status.textContent = "Managed credential store is available. Managed keys are optional; environment/systemd keys remain the deployment keys.";
      status.className = "";
      setManagedFormsEnabled(true, "");
    } else {
      // An unavailable store is not an empty store. Say which capability
      // is missing and what enables it, so the operator is not left
      // staring at a blank table with no explanation. Actions are
      // disabled with the reason so they cannot be attempted blindly,
      // and nothing is auto-enabled or migrated.
      status.textContent = result.remediation
        ? `Managed credential storage is not configured. ${result.remediation}`
        : (result.message || "Managed credential storage is not configured.");
      status.className = "footnote";
      setManagedFormsEnabled(false, status.textContent);
    }
    body.replaceChildren();
    const providerCaps = (result.provider_capabilities || {});
    (result.credentials || []).forEach((credential) => {
      const caps = providerCaps[credential.provider] || {};
      const row = document.createElement("tr");
      cell(row, credential.provider);
      cell(row, credential.account);
      cell(row, credential.version);
      cell(row, credential.status);
      cell(row, caps.native_batch ? "yes" : "no");
      cell(row, caps.batch_mode || "unknown");
      cell(row, credential.fingerprint);
      cell(row, credential.inflight);
      body.append(row);
    });
    if (!body.children.length) emptyRow(body, 8, result.available ? "No managed provider keys." : "Managed credential storage is unavailable, so no keys can be listed.");
    populateCredentialHints(result.credentials || []);
    await loadClientKeys();
  }
  async function loadClientKeys(forceEnvironmentRefresh = false) {
    const status = $("client-keys-status");
    const body = $("client-key-rows");
    try {
      const response = await fetch("/api/client-keys", { cache: "no-store" });
      const result = await response.json();
      if (!response.ok || !result || result.schema_version !== 1) {
        status.textContent = text(result && (result.message || (result.error && result.error.message)), `Application key store unavailable (${response.status}).`);
        status.className = "footnote";
        setClientKeyFormEnabled(false, status.textContent);
        if (forceEnvironmentRefresh || !state.clientKeyEnvDirty) {
          populateClientKeyEnvironments([]);
          if (forceEnvironmentRefresh) state.clientKeyEnvDirty = false;
        }
        emptyRow(body, 6, "Application keys unavailable.");
        $("client-keys-scope").textContent = text(result && result.remediation);
        return;
      }
      status.textContent = "Application key store is available. Plaintext keys are never listed. Application keys authorize callers; they are not provider keys.";
      status.className = "";
      setClientKeyFormEnabled(true, "");
      $("client-keys-scope").textContent = `New keys default to these explicitly configured production environments: ${(result.production_environments || []).join(", ") || "none"}. Staging is always denied.`;
      if (forceEnvironmentRefresh || !state.clientKeyEnvDirty) {
        populateClientKeyEnvironments(result.production_environments || []);
        state.clientKeyEnvDirty = false;
      }
      body.replaceChildren();
      (result.keys || []).forEach((key) => {
        const row = document.createElement("tr");
        cell(row, key.name);
        cell(row, key.key_id);
        cell(row, (key.environments || []).join(", "));
        cell(row, time(key.created_at));
        cell(row, key.revoked ? "revoked" : "active");
        const actions = document.createElement("td");
        if (!key.revoked) {
          const rotate = document.createElement("button");
          rotate.type = "button"; rotate.className = "button secondary"; rotate.textContent = "Rotate";
          rotate.addEventListener("click", () => rotateClientKey(key.name));
          const revoke = document.createElement("button");
          revoke.type = "button"; revoke.className = "button danger"; revoke.textContent = "Revoke";
          revoke.addEventListener("click", () => revokeClientKey(key.name));
          actions.append(rotate, revoke);
        }
        row.append(actions); body.append(row);
      });
      if (!body.children.length) emptyRow(body, 6, "No Locus application keys.");
    } catch (error) {
      status.textContent = error.message;
      status.className = "footnote";
      if (forceEnvironmentRefresh || !state.clientKeyEnvDirty) {
        populateClientKeyEnvironments([]);
        if (forceEnvironmentRefresh) state.clientKeyEnvDirty = false;
      }
      emptyRow(body, 6, "Application keys unavailable.");
    }
  }
  function populateClientKeyEnvironments(environments) {
    const container = $("client-key-environments");
    container.replaceChildren();
    if (!environments.length) {
      const note = document.createElement("span");
      note.className = "footnote";
      note.textContent = "No production routes are configured for application keys.";
      container.append(note);
      return;
    }
    environments.forEach((environment) => {
      const label = document.createElement("label");
      label.className = "check-field";
      const checkbox = document.createElement("input");
      checkbox.type = "checkbox";
      checkbox.name = "environments";
      checkbox.value = environment;
      checkbox.checked = true;
      const text = document.createElement("span");
      text.textContent = environment;
      label.append(checkbox, text);
      container.append(label);
    });
  }
  function displayIssuedClientKey(secret) {
    $("client-key-issued-value").textContent = secret;
    $("client-key-issued").hidden = false;
  }
  function clearIssuedClientKey() {
    $("client-key-issued-value").textContent = "";
    $("client-key-issued").hidden = true;
  }
  async function submitClientKey(event) {
    event.preventDefault();
    const form = $("client-key-create-form");
    const formData = new FormData(form);
    const name = String(formData.get("name") || "").trim();
    const environments = formData.getAll("environments").map((value) => String(value));
    if (!environments.length) {
      $("client-key-create-message").textContent = "Select at least one production environment.";
      return;
    }
    if (!window.confirm(`Issue a production-scoped Locus application key for “${name}”?`)) return;
    const message = $("client-key-create-message");
    message.textContent = "Issuing key…";
    try {
      const result = await api("/api/client-keys/create", {
        method: "POST", headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ name, environments }),
      });
      displayIssuedClientKey(result.secret);
      message.textContent = `Issued a key for ${name}; copy it now.`;
      state.clientKeyEnvDirty = false;
      await loadClientKeys();
    } catch (error) { message.className = "form-message error"; message.textContent = error.message; }
  }
  async function rotateClientKey(name) {
    if (!window.confirm(`Rotate ${name} now? The current key is revoked immediately and cannot be restored.`)) return;
    clearIssuedClientKey();
    try {
      const result = await api("/api/client-keys/rotate", {
        method: "POST", headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ name }),
      });
      displayIssuedClientKey(result.secret);
      $("client-key-create-message").textContent = `Rotated ${name}; copy the new key now.`;
      await loadClientKeys();
    } catch (error) { $("client-key-create-message").textContent = error.message; }
  }
  async function revokeClientKey(name) {
    if (!window.confirm(`Revoke ${name}'s active Locus application key immediately?`)) return;
    clearIssuedClientKey();
    try {
      await api("/api/client-keys/revoke", {
        method: "POST", headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ name }),
      });
      $("client-key-create-message").textContent = `Revoked ${name}'s active key.`;
      await loadClientKeys();
    } catch (error) { $("client-key-create-message").textContent = error.message; }
  }
  function populateCredentialHints(credentials) {
    const providers = new Set(); const accounts = new Set();
    credentials.forEach((item) => {
      if (item.provider) providers.add(String(item.provider));
      if (item.account) accounts.add(String(item.account));
    });
    const fill = (id, values) => {
      const host = $(id); if (!host) return;
      host.replaceChildren();
      [...values].sort().forEach((value) => {
        const option = document.createElement("option");
        option.value = value; host.append(option);
      });
    };
    fill("known-providers", providers);
    fill("known-accounts", accounts);
  }
  async function submitCredentialCreation(event) {
    event.preventDefault();
    const form = $("credential-create-form"); const data = Object.fromEntries(new FormData(form).entries());
    if (!window.confirm(`Register a NEW managed key for ${data.provider} / ${data.account}? This adds a key; it does not replace an existing one. The key is stored by the gateway and is never shown again.`)) return;
    const message = $("credential-create-message");
    message.className = "form-message"; message.textContent = "Registering key…";
    try {
      const result = await api("/api/credentials/create", { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify(data) });
      form.elements.namedItem("secret").value = "";
      const credential = result.credential || {};
      // A second key for an identity that already has one is permitted as
      // redundancy, not a replacement. Say which it is, so the operator
      // does not read a successful add as an update.
      const duplicate = Number(result.existing_for_identity) > 0;
      message.textContent = duplicate
        ? `Registered an additional key for ${credential.provider} / ${credential.account} (fingerprint ${credential.fingerprint}). This identity already had ${result.existing_for_identity} other key(s); the existing key(s) are unchanged.`
        : `Registered ${credential.provider} / ${credential.account} (fingerprint ${credential.fingerprint}).`;
      await loadCredentials();
    } catch (error) { form.elements.namedItem("secret").value = ""; message.className = "form-message error"; message.textContent = error.message; }
  }
  async function submitRotation(event) {
    event.preventDefault();
    const form = $("rotation-form"); const data = Object.fromEntries(new FormData(form).entries());
    if (!window.confirm(`Rotate the managed key for ${data.provider} / ${data.account}? The gateway may validate the new key using provider support; provider-side revocation may be unavailable.`)) return;
    $("rotation-message").textContent = "Rotating key…";
    try {
      const result = await api("/api/credentials/rotate", { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify(data) });
      form.elements.namedItem("secret").value = "";
      $("rotation-message").textContent = result.success ? `Rotation complete. Validation: ${result.validation_performed ? "performed" : "not supported"}; provider revocation: ${result.provider_revocation_performed ? "performed" : "not performed"}.` : `Rotation rejected: ${text(result.failure_reason)}`;
      await loadCredentials();
    } catch (error) { form.elements.namedItem("secret").value = ""; $("rotation-message").textContent = error.message; }
  }
  // ---- Batch composer (preview, validate, submit) -----------------------
  let batchComposerRequests = null;
  function batchComposerError(message) {
    const el = $("batch-composer-message");
    el.className = "form-message error"; el.textContent = message;
    $("batch-submit").disabled = true;
    $("batch-preview-output").textContent = "";
    batchComposerRequests = null;
  }
  async function batchComposerParse() {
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
  async function submitBatchComposer(event) {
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
  async function loadBatches(reset) {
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
  function renderBatchRow(job) {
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
  async function loadBatchDetail(id) {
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
  function renderBatchDetail(job) {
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
  async function cancelBatch(id) {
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
  function exportBatch(job) {
    const payload = JSON.stringify({ schema_version: 1, job }, null, 2);
    const blob = new Blob([payload], { type: "application/json" });
    const url = URL.createObjectURL(blob);
    const a = document.createElement("a"); a.href = url; a.download = `batch-${job.job_id || "job"}.json`;
    document.body.append(a); a.click(); a.remove(); setTimeout(() => URL.revokeObjectURL(url), 1000);
  }
  // ---- Batch inference policy (generation-checked) ------------------------
  const batchPolicyFields = [
    ["batch_enabled", "checkbox", "Enable batch inference", "Master switch; batch is disabled by default and there is no implicit enablement."],
    ["batch_execution_mode", "select", "Execution mode", "Default resolution when a submission does not declare one: provider_default / native / gateway_managed."],
    ["batch_max_job_size", "number", "Max requests per job", "Ceiling on the number of requests a single batch job may carry."],
    ["batch_max_active_jobs", "number", "Max active jobs", "Ceiling on pending/queued/running/uncertain jobs; 0 is unlimited."],
    ["batch_scheduling_priority", "number", "Scheduling priority", "Admission priority used by the gateway-managed executor (0..3; 2 = background)."],
    ["batch_budget_usd", "number", "Budget (USD)", "Not enforced. Positive values are rejected at reload because batch has no budget enforcement path; 0 is the only accepted value."],
    ["batch_retention_seconds", "number", "Retention (seconds)", "Seconds to keep a terminal job before pruning; 0 keeps it indefinitely."],
    ["batch_client_permissions", "text", "Client permissions", "Comma-separated name:allow or name:deny entries."],
    ["batch_provider_permissions", "text", "Provider permissions", "Comma-separated provider:allow or provider:deny entries."],
  ];
  function renderBatchPolicy(settings, batchPolicy, generation) {
    state.batchPolicyGeneration = generation;
    $("batch-policy-generation").textContent = `Generation ${text(generation)}`;
    const host = $("batch-policy-fields"); host.replaceChildren();
    const enforcement = (batchPolicy && batchPolicy.enforcement) || {};
    batchPolicyFields.forEach(([name, kind, label, help]) => {
      const wrap = document.createElement("label"); wrap.className = "batch-policy-field";
      const title = document.createElement("span"); title.textContent = label;
      wrap.append(title);
      const eff = document.createElement("span"); eff.className = "footnote";
      const enforcementScope = enforcement[name] || "local";
      eff.textContent = `enforced ${enforcementScope === "local" ? "locally" : enforcementScope}`;
      let input;
      if (kind === "checkbox") {
        input = document.createElement("input"); input.type = "checkbox"; input.name = name;
        input.checked = Boolean(settings && settings[name]);
      } else if (kind === "select") {
        input = document.createElement("select"); input.name = name;
        ["provider_default", "native", "gateway_managed"].forEach((opt) => {
          const o = document.createElement("option"); o.value = opt; o.textContent = opt;
          if (settings && settings[name] === opt) o.selected = true;
          input.append(o);
        });
      } else if (kind === "number") {
        input = document.createElement("input"); input.type = "number"; input.name = name;
        input.step = "any"; input.min = "0"; input.value = settings ? String(settings[name] ?? 0) : "0";
      } else {
        input = document.createElement("input"); input.type = "text"; input.name = name;
        input.placeholder = name === "batch_client_permissions" || name === "batch_provider_permissions" ? "name:allow,name:deny" : "";
        const v = settings && settings[name];
        input.value = v && typeof v === "object" ? Object.entries(v).map(([k, fl]) => `${k}:${fl}`).join(", ") : (v ? String(v) : "");
      }
      wrap.append(input, eff);
      const note = document.createElement("p"); note.className = "footnote"; note.textContent = help;
      wrap.append(note);
      host.append(wrap);
    });
  }
  function collectBatchPolicy() {
    const config = {};
    batchPolicyFields.forEach(([name, kind]) => {
      const input = $("batch-policy-fields").querySelector(`[name="${CSS.escape(name)}"]`);
      if (!input) return;
      if (kind === "checkbox") { config[name] = input.checked; return; }
      if (kind === "number") {
        if (name === "batch_budget_usd" || name === "batch_retention_seconds") { const n = Number(input.value); config[name] = Number.isFinite(n) ? n : 0; }
        else { const n = Number(input.value); if (!Number.isInteger(n) || n < 0) throw new Error(`${name} must be a non-negative integer.`); config[name] = n; }
        return;
      }
      if (name === "batch_client_permissions" || name === "batch_provider_permissions") {
        const map = {};
        (input.value || "").split(",").map((item) => item.trim()).filter(Boolean).forEach((entry) => {
          const idx = entry.indexOf(":");
          if (idx < 1) throw new Error(`“${entry}” must be written as name:allow or name:deny.`);
          const key = entry.slice(0, idx).trim(); const flag = entry.slice(idx + 1).trim().toLowerCase();
          if (flag !== "allow" && flag !== "deny") throw new Error(`“${entry}” flag must be allow or deny.`);
          map[key] = flag;
        });
        config[name] = map; return;
      }
      config[name] = input.value;
    });
    return config;
  }
  async function submitBatchPolicy(event) {
    event.preventDefault();
    let config;
    try { config = collectBatchPolicy(); }
    catch (error) { $("batch-policy-message").className = "form-message error"; $("batch-policy-message").textContent = error.message; return; }
    if (!window.confirm(`Validate and publish the batch policy against generation ${state.batchPolicyGeneration}?`)) return;
    $("batch-policy-message").className = "form-message"; $("batch-policy-message").textContent = "Applying batch policy…";
    try {
      const result = await api("/api/policies", { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify({ config, expected_generation: state.batchPolicyGeneration }) });
      $("batch-policy-message").className = "form-message success";
      $("batch-policy-message").textContent = `Applied as generation ${result.generation}.`;
      await loadPolicies();
    } catch (error) { $("batch-policy-message").className = "form-message error"; $("batch-policy-message").textContent = error.message; }
  }
  async function submitLogin(event) {
    event.preventDefault(); const username = $("login-username").value; const password = $("login-password").value;
    const message = $("login-message"); message.textContent = "Signing in…";
    try {
      const response = await fetch("/api/login", { method: "POST", cache: "no-store", headers: { "Content-Type": "application/json" }, body: JSON.stringify({ username, password }) });
      const result = await response.json(); $("login-password").value = "";
      if (!response.ok) throw new Error(result.error?.message || "Sign-in failed.");
      state.authenticated = true; $("login-gate").hidden = true;
      connectLiveFeed(); await refresh();
    } catch (error) { $("login-password").value = ""; message.textContent = error.message; }
  }
  async function logout() {
    if (state.liveSource) { state.liveSource.close(); state.liveSource = null; }
    state.liveFeedConnected = false;
    state.liveEventLastReceived = 0;
    clearIssuedClientKey();
    try { await fetch("/api/logout", { method: "POST", cache: "no-store", headers: { "Content-Type": "application/json" }, body: "{}" }); } catch (_) {}
    state.authenticated = false; $("login-gate").hidden = false; $("login-password").focus();
  }
  async function initializeAuth() {
    buildPolicyFields();
    try { const response = await fetch("/api/auth", { cache: "no-store" }); const result = await response.json(); state.authenticated = Boolean(result.authenticated); }
    catch (_) { state.authenticated = false; }
    $("login-gate").hidden = state.authenticated;
    if (state.authenticated) { connectLiveFeed(); refresh(); } else $("login-username").focus();
  }
  bind();
  initializeAuth();
  window.setInterval(() => {
    if (document.visibilityState === "visible") {
      refresh(true);
      pollLiveFallback();
    }
  }, 5000);
})();
