// The dashboard's HTTP boundary.
//
// Every read and write the browser makes goes through `api()`, so the
// schema check, the error shape and the control-response list live in one
// place. `freshness()` renders the completeness metadata every endpoint
// returns.

import { $, app, count, setNotice, state, text, time } from "./state.js";

export function query(values) {
  const params = new URLSearchParams();
  Object.entries(values).forEach(([k, v]) => {
    if (v !== "" && v !== null && v !== undefined) params.set(k, String(v));
  });
  return params.toString();
}

export async function api(path, options = {}) {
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
  const controlResponse = ["/api/settings", "/api/policies", "/api/routes", "/api/credentials/reconcile", "/api/client-keys/plan", "/api/client-keys/preview", "/api/client-keys/create", "/api/client-keys/stage_rotate", "/api/client-keys/rotate", "/api/client-keys/revoke", "/api/client-keys/retire-rotation"].includes(String(path).split("?", 1)[0]);
  if (!payload || (!controlResponse && payload.schema_version !== 1)) throw new Error("Unsupported telemetry response schema.");
  return payload;
}

export function commonFilters() {
  return { window: state.window, provider: state.provider, model: state.model };
}

export function freshness(meta) {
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
    link.addEventListener("click", () => app.changeView("diagnostics"));
    $("evidence-notice").append(document.createTextNode(" "), link);
  }
}
