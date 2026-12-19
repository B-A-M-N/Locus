// The overview page.
//
// It owns the summary the operator reads first: the measured KPIs, the
// runtime details and the panels the overview refreshes.

import {
  $, count, loadPanel, panelStale, percent, settingFields, state, text, time,
} from "./state.js";
import { api, freshness, query } from "./api.js";
import { renderProviders, renderOutcomeBreakdown } from "./providers.js";
import { renderReadiness, renderSource } from "./live.js";
import {
  refreshDirtyState, renderProviderLimitFields, renderSettingMutability,
} from "./settings.js";
import { loadRequests, loadSeries } from "./requests.js";

export function renderOverview(data) {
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
    ? ` · execution ${count(workers.active)} / ${count(workers.limit)} · ingress ${count(workers.active_ingress)} / ${count(workers.ingress_limit)} (${count(workers.waiting_ingress)} waiting) · handlers ${count(workers.handlers)} / ${count(workers.handler_limit)} · control ${count(workers.control_handlers)} / ${count(workers.control_handler_limit)} · ${count(workers.waiting_admission_handlers)} admission waiters · ${count(workers.waiting_for_worker)} execution waiters · ${count(workers.overload_rejections)} overload rejections`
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

export function renderRuntime(runtime) {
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
    ["Application key mode", runtime.client_key_mode],
    ["Security profile", runtime.security_profile],
    ["Legacy credential passthrough", runtime.legacy_credential_passthrough === true
      ? "Enabled" : runtime.legacy_credential_passthrough === false ? "Disabled" : "Unknown"],
    ["Transport backend", runtime.upstream_transport_policy?.backend || "python"],
    ["Telemetry source", runtime.telemetry_source],
  ];
  if (runtime.feature_status && typeof runtime.feature_status === "object") {
    const summary = Object.entries(runtime.feature_status)
      .map(([name, st]) => `${name}: ${st?.enabled ? "on" : "off"} (syn=${st?.synthetic_qualification || "?"}, live=${st?.live_qualification || "?"})`)
      .join(" · ");
    if (summary) fields.push(["Feature qualification", summary]);
  }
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
    if (changedGeneration && !state.dirty.size) {
      renderProviderLimitFields(runtime.settings.provider_limits || {}, runtime.settings);
    }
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

export async function loadOverview(poll = false) {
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
