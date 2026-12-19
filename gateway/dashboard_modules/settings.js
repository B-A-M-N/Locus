// The policy surfaces.
//
// It owns the settings form, the structured policy editors and the batch
// policy form: the configuration the gateway publishes and the operator
// applies against a generation.

import { $, app, count, settingFields, state, text } from "./state.js";
import { api } from "./api.js";

// Label every control with how its value can be changed. A setting the
// gateway classifies as restart-required must not look like it applies
// on submit, so the badge is derived from the gateway's own
// classification rather than from the interface.
export function renderSettingMutability(mutability, restartRequired) {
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

export function configuredProviderLimitNames(settings = {}) {
  const names = new Set(Object.keys(settings.provider_limits || {}));
  const add = (provider) => {
    if (typeof provider === "string" && provider.trim()) names.add(provider.trim());
  };
  add(settings.provider_id);
  Object.values(settings.environment_providers || {}).forEach(add);
  (settings.declared_providers || []).forEach((item) => add(item?.name));
  (settings.declared_models || []).forEach((item) => add(item?.provider));
  return [...names].sort();
}

export function renderProviderLimitFields(limits, settings = {}) {
  const root = $("provider-limit-fields");
  root.replaceChildren();
  const names = configuredProviderLimitNames({
    ...settings, provider_limits: limits || {},
  });
  if (!names.length) {
    const empty = document.createElement("div"); empty.className = "empty-state";
    empty.textContent = "No configured providers are available for provider-specific limits."; root.append(empty); return;
  }
  names.forEach((name) => {
    const label = document.createElement("label");
    label.append(document.createTextNode(`${name} concurrent cap`));
    const input = document.createElement("input");
    input.type = "number"; input.min = "0"; input.max = "512"; input.step = "1";
    input.dataset.providerLimit = name;
    input.value = String(Object.hasOwn(limits || {}, name) ? limits[name] : 0);
    input.addEventListener("input", () => markDirty(`provider_limits.${name}`, input.value));
    label.append(input); root.append(label);
  });
  const note = document.createElement("p");
  note.className = "footnote";
  note.textContent = "0 means no independent provider cap. New caps are saved only after review and generation-checked publication.";
  root.append(note);
}

export function markDirty(name, value) {
  const baseline = name.startsWith("provider_limits.") ? state.settings.provider_limits?.[name.slice(15)] : state.settings[name];
  if (String(value) === String(baseline)) state.dirty.delete(name);
  else state.dirty.add(name);
  refreshDirtyState();
}

export function refreshDirtyState() {
  $("settings-submit").disabled = state.dirty.size === 0 || state.busy;
  $("settings-submit").textContent = state.dirty.size ? `Review ${state.dirty.size} change${state.dirty.size === 1 ? "" : "s"}` : "No changes";
}

export async function submitSettings(event) {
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
    await app.refresh();
  } catch (error) {
    message.className = "form-message error"; message.textContent = error.message;
  } finally { state.busy = false; refreshDirtyState(); }
}

// Structured policy editors replace the raw JSON textareas. Each policy
// declares the shape of its values so the editor never has to guess:
//   "scalar" - one plain string per entry
//   "list"   - a comma-separated list of strings per entry
//   "pairs"  - comma-separated key=value pairs per entry
//   "json"   - an arbitrary nested object, edited as JSON
// The submitted value is still the configuration the gateway already
// accepts; only the editing surface changes.
export const policyFields = [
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
];

export function buildPolicyFields() {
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
  const catalogNote = document.createElement("p");
  catalogNote.className = "footnote";
  catalogNote.textContent = "Executable provider, account, and model catalogs are managed by the gateway configuration source; these records are not edited by the policy form.";
  host.append(catalogNote);
}

export function policyRowValues(rows, shape) {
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

export function addPolicyRow(rows, shape, key, value) {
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

export function refreshPolicyCounts() {
  policyFields.forEach(([name, , shape]) => {
    const rows = document.querySelector(`[data-policy-rows="${name}"]`);
    const counter = document.querySelector(`[data-policy-count="${name}"]`);
    if (!rows || !counter) return;
    const size = rows.querySelectorAll(".policy-row").length;
    counter.textContent = size ? `${size} configured` : "not configured";
  });
}

export function renderPolicyFields(settings) {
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

export function policyValueToText(value, shape) {
  if (shape === "json") return JSON.stringify(value, null, 2);
  if (shape === "list") return Array.isArray(value) ? value.join(", ") : String(value ?? "");
  if (shape === "pairs") {
    if (!value || typeof value !== "object") return String(value ?? "");
    return Object.entries(value).map(([key, item]) => `${key}=${item}`).join(", ");
  }
  return String(value ?? "");
}

export async function loadPolicies() {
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

export async function changeRoute(environment, disabled) {
  const action = disabled ? "enable" : "disable";
  if (!window.confirm(`${action === "disable" ? "Disable" : "Enable"} route “${environment}”?`)) return;
  try {
    await api("/api/routes", { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify({ action, environment }) });
    $("route-message").textContent = `Route ${environment} ${action === "enable" ? "enabled" : "disabled"}.`; await loadPolicies();
  } catch (error) { $("route-message").textContent = error.message; }
}

export async function submitPolicies(event) {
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

// ---- Batch inference policy (generation-checked) ------------------------
export const batchPolicyFields = [
  ["batch_enabled", "checkbox", "Enable batch inference", "Master switch; batch is disabled by default and there is no implicit enablement."],
  ["batch_execution_mode", "select", "Execution mode", "Default resolution when a submission does not declare one: provider_default / native / gateway_managed."],
  ["batch_max_job_size", "number", "Max requests per job", "Ceiling on the number of requests a single batch job may carry."],
  ["batch_max_active_jobs", "number", "Max active jobs", "Ceiling on pending/queued/running/uncertain jobs; 0 is unlimited."],
  ["batch_scheduling_priority", "number", "Scheduling priority", "Admission priority used by the gateway-managed executor (0..3; 2 = background)."],
  ["batch_budget_usd", "number", "Budget (USD)", "Daily USD spending ceiling enforced across native batch execution. Zero is unlimited/unset."],
  ["batch_retention_seconds", "number", "Retention (seconds)", "Seconds to keep a terminal job before pruning; 0 keeps it indefinitely."],
  ["batch_client_permissions", "text", "Client permissions", "Comma-separated name:allow or name:deny entries."],
  ["batch_provider_permissions", "text", "Provider permissions", "Comma-separated provider:allow or provider:deny entries."],
];

export function renderBatchPolicy(settings, batchPolicy, generation) {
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
  if (batchPolicy && (batchPolicy.provider_modes || batchPolicy.provider_profiles)) {
    const modeNote = document.createElement("p");
    modeNote.className = "footnote";
    const entries = Object.entries(batchPolicy.provider_modes || {}).map(([p, m]) => `${p}: ${m.mode}${m.native_batch ? ' (native eligible)' : ''}`);
    modeNote.textContent = `Provider modes: ${entries.join(", ") || 'none'}. Active jobs: ${batchPolicy.active_jobs || 0}, Queue depth: ${batchPolicy.queue_depth || 0}.`;
    host.append(modeNote);
  }
}

export function collectBatchPolicy() {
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

export async function submitBatchPolicy(event) {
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
