// The dashboard composition root.
//
// It wires the panels together: it binds the controls, routes the views,
// runs the refresh loop and owns the operator session. It holds no panel
// logic of its own - each view lives in its own module under
// gateway/dashboard_modules/ and is reached through that module's public
// functions.

import {
  $, app, loadPanel, pageCopy, setNotice, state,
} from "./dashboard_modules/state.js";
import { api, query } from "./dashboard_modules/api.js";
import {
  connectLiveFeed, pollLiveFallback, updateConnectionLabel,
} from "./dashboard_modules/live.js";
import { loadOverview, renderOverview } from "./dashboard_modules/overview.js";
import { loadCache, loadCapacity, loadProviders } from "./dashboard_modules/providers.js";
import {
  drawQueueSeries, drawSeries, loadRequests, loadTraffic,
} from "./dashboard_modules/requests.js";
import {
  buildPolicyFields, loadPolicies, markDirty, refreshDirtyState,
  submitBatchPolicy, submitPolicies, submitSettings,
} from "./dashboard_modules/settings.js";
import {
  clearIssuedClientKey, loadClientKeys, loadCredentials, submitClientKey,
  submitProviderCredential,
} from "./dashboard_modules/credentials.js";
import {
  loadOpenCodeGoUsage, loadOpenCodeCatalog, syncSelectedOpenCodeModels,
} from "./dashboard_modules/opencode_console.js";
import {
  batchComposerParse, loadBatches, submitBatchComposer,
} from "./dashboard_modules/batches.js";
import { loadDiagnostics } from "./dashboard_modules/diagnostics.js";

async function loadCurrentView(poll = false) {
  if (state.view === "overview") return loadOverview(poll);
  if (state.view === "traffic") {
    const reset = !poll || !state.trafficLoaded;
    state.trafficLoaded = true;
    return loadTraffic(reset, poll);
  }
  if (state.view === "providers") {
    return loadPanel("providers-status", "Provider data", () => loadProviders());
  }
  if (state.view === "capacity") {
    // The capacity report is its own section: a report that cannot be
    // read reports why, and never disturbs another view.
    return loadPanel("capacity-status", "Capacity data", () => loadCapacity());
  }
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
    applyReleaseAlignment(state.releaseAlignment);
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
  $("opencode-go-usage-refresh").addEventListener("click", loadOpenCodeGoUsage);
  $("opencode-catalog-refresh").addEventListener("click", loadOpenCodeCatalog);
  $("opencode-catalog-sync").addEventListener("click", syncSelectedOpenCodeModels);
  $("provider-key-form").addEventListener("submit", submitProviderCredential);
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

async function submitLogin(event) {
  event.preventDefault(); const username = $("login-username").value; const password = $("login-password").value;
  const message = $("login-message"); message.textContent = "Signing in…";
  try {
    const response = await fetch("/api/login", { method: "POST", cache: "no-store", headers: { "Content-Type": "application/json" }, body: JSON.stringify({ username, password }) });
    const result = await response.json(); $("login-password").value = "";
    if (!response.ok) throw new Error(result.error?.message || "Sign-in failed.");
    state.authenticated = true;
    applyReleaseAlignment("unknown");
    $("login-gate").hidden = true;
    await loadReleaseAlignment();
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
  if (state.authenticated) { applyReleaseAlignment("unknown"); await loadReleaseAlignment(); connectLiveFeed(); refresh(); } else $("login-username").focus();
}

function applyReleaseAlignment(alignment) {
  const value = ["aligned", "mismatch", "unknown", "development"].includes(alignment)
    ? alignment : "unknown";
  state.releaseAlignment = value;
  const restricted = value === "mismatch" || value === "unknown";
  const notice = $("release-restriction");
  notice.hidden = !restricted;
  notice.textContent = value === "mismatch"
    ? "Dashboard and gateway releases differ. This dashboard is read-only until their verified releases align."
    : restricted
      ? "Release alignment could not be verified. This dashboard is read-only until both deployed artifacts are verified."
      : "";
  document.documentElement.dataset.releaseAlignment = value;
  for (const id of ["settings-form", "policy-form", "batch-policy-form",
    "batch-composer-form", "provider-key-form", "client-key-create-form",
    "route-controls", "batch-rows", "batch-detail",
    "credential-operation-rows", "client-key-rows", "opencode-catalog-sync"]) {
    const root = $(id);
    if (root) root.inert = restricted;
  }
}

let lastReleaseAlignmentCheck = 0;
async function loadReleaseAlignment() {
  try {
    const response = await fetch("/api/release-alignment", { cache: "no-store" });
    if (!response.ok) throw new Error("release alignment unavailable");
    const result = await response.json();
    applyReleaseAlignment(result.release_alignment);
  } catch (_) {
    applyReleaseAlignment("unknown");
  } finally {
    lastReleaseAlignmentCheck = Date.now();
  }
}
// The panels reach the router and the refresh loop through the shared
// hooks; the composition root owns the implementations.
app.refresh = refresh;
app.changeView = changeView;
bind();
initializeAuth();
window.setInterval(() => {

  if (document.visibilityState === "visible") {
    if (Date.now() - lastReleaseAlignmentCheck >= 30000) loadReleaseAlignment();
    refresh(true);
    pollLiveFallback();
  }
}, 5000);
