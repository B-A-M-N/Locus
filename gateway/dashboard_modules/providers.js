// Provider-reported evidence.
//
// It owns the provider health rows, the provider outcome breakdown and the
// provider-reported cache evidence: what the providers themselves reported
// about their own availability and cache use.

import {
  $, applyRows, badge, cell, count, duration, emptyRow, numberFmt, outcomeSeries,
  percent, state, text, time, toneFor,
} from "./state.js";
import { api, commonFilters, freshness, query } from "./api.js";
import { modelAdmissionText } from "./capacity.js";
import { app } from "./state.js";

export function metadataProbeText(probe) {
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

export function renderProviders(items, target, compact = false) {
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

export function routeRuntimeText(route) {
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

export function renderOutcomeBreakdown(breakdown = {}) {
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
      app.changeView("traffic");
    });
    target.append(button);
  });
}

export function renderOptions(select, values, label) {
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

export async function loadProviders() {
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

// The capacity report: the limit in force for each provider target and
// why it differs from the configured ceiling.
//
// Each limit is rendered with the owner that declared it, so the operator
// can tell a configured ceiling from a qualified one, a learned target and
// the limit actually in force. A limit the report does not know renders as
// unknown ("—"), never as a bare 0.

// A limit the report does not know is UNKNOWN, not zero. A limit of zero
// is a real limit and renders as 0.
export function capacityLimitText(limit) {
  return limit == null ? "—" : count(limit);
}

// The report's own counters, so the operator sees how many targets are
// contracted, probing, frozen, unqualified or overridden.
export function capacitySummaryText(summary) {
  const targets = count(summary?.targets);
  const parts = [`${targets} ${targets === "1" ? "target" : "targets"}`];
  if (summary?.contracted) parts.push(`${count(summary.contracted)} contracted`);
  if (summary?.probing) parts.push(`${count(summary.probing)} probing`);
  if (summary?.frozen) parts.push(`${count(summary.frozen)} frozen`);
  if (summary?.unqualified) parts.push(`${count(summary.unqualified)} unqualified`);
  if (summary?.overridden) parts.push(`${count(summary.overridden)} overridden`);
  return parts.join(" · ");
}

function limitCell(row, limit, source) {
  const td = document.createElement("td");
  td.textContent = capacityLimitText(limit);
  const evidence = document.createElement("small");
  evidence.className = "capacity-evidence";
  evidence.textContent = text(source, "source unknown");
  td.append(evidence);
  row.append(td);
  return td;
}

export async function loadCapacity() {
  const report = await api("/api/capacity");
  const targets = Array.isArray(report.targets) ? report.targets : [];
  const summary = report.summary || {};
  applyRows(targets, $("capacity-rows"), 11, (item) => {
    const row = document.createElement("tr");
    cell(row, [item.environment, item.scope].filter(Boolean).join(" / ") || text(item.target_key, "target unavailable"));
    cell(row, [item.provider_id, item.account_id].filter(Boolean).join(" / "));
    cell(row, item.model);
    limitCell(row, item.configured_limit, item.configured_source);
    limitCell(row, item.qualified_limit, item.qualified_source);
    limitCell(row, item.learned_limit, item.learned_source);
    limitCell(row, item.effective_limit, item.effective_source);
    cell(row, count(item.active));
    cell(row, count(item.queued));
    const recovery = document.createElement("td");
    recovery.append(badge(text(item.recovery_state, "unknown"), toneFor(item.recovery_state)));
    if (item.recovery_reason) {
      const reason = document.createElement("small");
      reason.className = "capacity-evidence";
      reason.textContent = item.recovery_reason;
      recovery.append(reason);
    }
    row.append(recovery);
    const why = document.createElement("td");
    why.textContent = text(item.adjustment_reason, "No adjustment recorded");
    if (item.operator_override_limit != null) {
      const override = document.createElement("small");
      override.className = "capacity-evidence";
      override.textContent = `operator override ${count(item.operator_override_limit)}`;
      why.append(override);
    }
    if (item.authority_enforced === true) {
      const enforced = document.createElement("small");
      enforced.className = "capacity-evidence";
      enforced.textContent = "enforced by the capacity authority";
      why.append(enforced);
    }
    row.append(why);
    return row;
  });
  $("capacity-summary").textContent = capacitySummaryText(summary);
  const authority = report.authority || {};
  const authorityParts = [`Capacity authority: ${text(report.authority_mode, "unknown")} serving`];
  if (authority.unavailable) authorityParts.push(`authority unavailable (${authority.unavailable})`);
  if (authority.authority_instance_id) authorityParts.push(`instance ${authority.authority_instance_id}`);
  if (authority.authority_epoch != null) authorityParts.push(`epoch ${authority.authority_epoch}`);
  if (authority.policy_revision != null) authorityParts.push(`policy revision ${authority.policy_revision}`);
  if (authority.draining) authorityParts.push("draining");
  $("capacity-authority").textContent = authorityParts.join(" · ");
}

export async function loadCache() {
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
  const locEl = $("cache-locality-summary");
  if (locEl) {
    const loc = result.locality_intelligence;
    if (loc && typeof loc === "object" && loc.available !== false) {
      const mae = loc.mean_absolute_prediction_error_tokens == null
        ? "n/a" : `${count(loc.mean_absolute_prediction_error_tokens)} tok`;
      const unkRatio = loc.unknown_observation_ratio == null
        ? "n/a" : percent(loc.unknown_observation_ratio);
      locEl.textContent = `Locality estimator: ${count(loc.active_entries)} active domains · ${count(loc.positive_observations)} positive / ${count(loc.negative_observations)} negative / ${count(loc.unknown_observations)} unknown (${unkRatio}) · ${count(loc.deduplicated_observations)} deduplicated · prediction MAE ${mae}`;
    } else {
      locEl.textContent = "Locality estimator: unavailable.";
    }
  }
  freshness(result.completeness);
}
