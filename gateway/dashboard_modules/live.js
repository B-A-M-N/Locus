// The gateway's own live state.
//
// It owns the event stream, the fallback poll, the live snapshot rendering
// and the connection signals, plus the readiness and source-identity
// signals the gateway reports about itself.

import { $, count, numberFmt, setSignal, state, text } from "./state.js";
import { freshness } from "./api.js";
import { renderProviders } from "./providers.js";
import { renderLiveActivity } from "./capacity.js";

export function updateConnectionLabel() {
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

export function updateLiveConnectionLabels() {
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

export function renderLiveSnapshot(snapshot, viaEvent = false) {
  if (!snapshot || typeof snapshot !== "object") return;
  state.liveSnapshot = snapshot;
  state.liveLastReceived = Date.now();
  // Only actual SSE snapshot events advance event freshness; HTTP
  // fallback snapshots advance liveLastReceived above (telemetry
  // freshness) but must not make the stream look connected.
  if (viaEvent) state.liveEventLastReceived = state.liveLastReceived;
  document.documentElement.dataset.liveSequence = String(snapshot.sequence ?? "");
  document.documentElement.dataset.liveGeneratedAt = String(snapshot.generated_at ?? "");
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

export function connectLiveFeed() {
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

export async function pollLiveFallback() {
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

export function renderReadiness(gateway) {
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

export function renderSource(identity) {
  if (typeof identity === "string") {
    $("source-label").textContent = identity || "Source identity unavailable";
    return;
  }
  const source = identity || {};
  const parts = [source.commit, source.code_identity].filter(Boolean);
  $("source-label").textContent = parts.length ? parts.join(" · ") : "Source identity unavailable";
}
