// Operator-only OpenCode Go and Zen account views.
// Upstream usage and model inventory are fetched only after an explicit click.

import { $, cell, emptyRow, text, time } from "./state.js";

let catalogSnapshot = null;

export function setOpenCodeGoAccounts(credentials) {
  const select = $("opencode-go-usage-account");
  const button = $("opencode-go-usage-refresh");
  if (!select || !button) return;
  const previous = select.value;
  const accounts = [...new Set((credentials || [])
    .filter((item) => item.provider === "opencode_go"
      && item.status === "active" && !item.expired_now)
    .map((item) => String(item.account || "").trim())
    .filter(Boolean))].sort();
  select.replaceChildren();
  const placeholder = document.createElement("option");
  placeholder.value = "";
  placeholder.textContent = accounts.length ? "Choose an account" : "No active managed Go account";
  select.append(placeholder);
  accounts.forEach((account) => {
    const option = document.createElement("option");
    option.value = account;
    option.textContent = account;
    select.append(option);
  });
  if (accounts.includes(previous)) select.value = previous;
  else if (accounts.length === 1) select.value = accounts[0];
  select.disabled = accounts.length === 0;
  button.disabled = accounts.length === 0;
  if (!accounts.length) {
    $("opencode-go-usage-status").textContent = "No active managed OpenCode Go credential is available.";
  } else {
    $("opencode-go-usage-status").textContent = "Usage is fetched only when you click Check Go usage.";
  }
}

export function setOpenCodeCatalogAccounts(credentials) {
  const select = $("opencode-catalog-account");
  const button = $("opencode-catalog-refresh");
  if (!select || !button) return;
  select.onchange = () => {
    catalogSnapshot = null;
    $("opencode-catalog-sync").disabled = true;
  };
  const previous = select.value;
  const accounts = (credentials || [])
    .filter((item) => ["opencode_go", "opencode_zen"].includes(item.provider)
      && item.status === "active" && !item.expired_now
      && String(item.account || "").trim())
    .map((item) => ({ provider: item.provider, account: String(item.account).trim() }))
    .sort((a, b) => `${a.provider}:${a.account}`.localeCompare(`${b.provider}:${b.account}`));
  select.replaceChildren();
  const placeholder = document.createElement("option");
  placeholder.value = "";
  placeholder.textContent = accounts.length ? "Choose an account" : "No active managed account";
  select.append(placeholder);
  for (const item of accounts) {
    const option = document.createElement("option");
    option.value = JSON.stringify([item.provider, item.account]);
    option.textContent = `${item.provider} / ${item.account}`;
    select.append(option);
  }
  if (accounts.some((item) => JSON.stringify([item.provider, item.account]) === previous)) {
    select.value = previous;
  } else if (accounts.length === 1) {
    select.value = JSON.stringify([accounts[0].provider, accounts[0].account]);
  }
  select.disabled = accounts.length === 0;
  button.disabled = accounts.length === 0;
  $("opencode-catalog-status").textContent = accounts.length
    ? "Catalog is fetched only when you click Fetch model inventory."
    : "No active managed OpenCode Go or Zen credential is available.";
}

export function setOpenCodeAccounts(credentials) {
  setOpenCodeGoAccounts(credentials);
  setOpenCodeCatalogAccounts(credentials);
}

export async function loadOpenCodeGoUsage() {
  const account = $("opencode-go-usage-account")?.value || "";
  const status = $("opencode-go-usage-status");
  const meters = $("opencode-go-usage-meters");
  if (!account) {
    status.textContent = "Choose an active OpenCode Go account first.";
    meters.textContent = "";
    return;
  }
  status.textContent = "Checking Go allowance…";
  meters.textContent = "";
  try {
    const response = await fetch(`/api/opencode-go/usage?account=${encodeURIComponent(account)}`, { cache: "no-store" });
    const payload = await response.json();
    if (!response.ok || !payload?.available) {
      const code = payload?.error?.code || "usage_unavailable";
      const message = code === "go_entitlement_unavailable"
        ? "OpenCode Go did not report an active entitlement for this account."
        : code === "go_credential_unavailable" || code === "go_account_unavailable"
          ? "The selected managed Go credential is no longer available. Refresh credentials and try again."
          : "OpenCode Go usage is temporarily unavailable.";
      throw new Error(message);
    }
    status.textContent = `Updated ${time(payload.fetched_at)} · ${text(account)}`;
    const rows = [];
    for (const [label, key] of [["5-hour", "rolling"], ["Weekly", "weekly"], ["Monthly", "monthly"]]) {
      const meter = payload.usage?.[key];
      const row = document.createElement("p");
      row.textContent = meter
        ? `${label}: ${meter.percent}% used · ${meter.status} · resets ${time(meter.resets_at)}`
        : `${label}: unavailable`;
      rows.push(row);
    }
    meters.replaceChildren(...rows);
  } catch (error) {
    status.textContent = error.message;
    meters.textContent = "";
  }
}

export async function loadOpenCodeCatalog() {
  const select = $("opencode-catalog-account");
  const status = $("opencode-catalog-status");
  const rows = $("opencode-catalog-rows");
  let selection;
  try { selection = JSON.parse(select?.value || ""); }
  catch { selection = null; }
  if (!Array.isArray(selection) || selection.length !== 2
      || !["opencode_go", "opencode_zen"].includes(selection[0])
      || typeof selection[1] !== "string" || !selection[1]) {
    status.textContent = "Choose an active managed OpenCode account first.";
    return;
  }
  const [provider, account] = selection;
  status.textContent = `Fetching ${provider} model inventory…`;
  catalogSnapshot = null;
  $("opencode-catalog-sync").disabled = true;
    emptyRow(rows, 11, "Loading model inventory…");
  try {
    const query = new URLSearchParams({ provider, account });
    const response = await fetch(`/api/opencode/catalog?${query}`, { cache: "no-store" });
    const payload = await response.json();
    if (!response.ok || !payload?.available || !Array.isArray(payload.models)) {
      const code = payload?.error?.code || "catalog_unavailable";
      status.textContent = code === "catalog_entitlement_unavailable"
        ? "This credential cannot read the OpenCode model catalog."
        : code === "managed_account_unavailable"
          ? "The selected managed account is no longer active. Refresh credentials."
          : "OpenCode model inventory is temporarily unavailable.";
      emptyRow(rows, 11, "Model inventory unavailable.");
      return;
    }
    catalogSnapshot = {
      provider, account,
      config_generation: payload.config_generation,
      config_source_digest: payload.config_source_digest,
      registration_available: payload.registration_available === true,
      ids: new Set(payload.models.map((model) => model.id)),
    };
    rows.replaceChildren();
    for (const model of payload.models) {
      const row = document.createElement("tr");
      const selection = document.createElement("td");
      const checkbox = document.createElement("input");
      checkbox.type = "checkbox";
      checkbox.className = "opencode-catalog-model-selection";
      checkbox.value = text(model.id);
      const supported = model.locus_supported === true;
      checkbox.setAttribute("aria-label", supported
        ? `Select ${text(model.id)} for registration`
        : `${text(model.id)} is not supported by Locus`);
      checkbox.disabled = !catalogSnapshot.registration_available || !supported;
      checkbox.addEventListener("change", updateCatalogSyncButton);
      selection.append(checkbox);
      row.append(selection);
      cell(row, text(model.id));
      cell(row, text(model.type));
      cell(row, Array.isArray(model.api_protocols)
        ? model.api_protocols.map(text).join(" · ")
        : text(model.api, "unknown"));
      cell(row, supported ? "Supported" : "Unsupported by Locus");
      cell(row, model.limit?.input ?? "unknown");
      cell(row, model.limit?.context ?? "unknown");
      cell(row, model.limit?.output ?? "unknown");
      const monthly = model.go?.monthly_usage;
      cell(row, monthly ? Object.entries(monthly).map(([plan, amount]) => `${plan}: ${amount}`).join(" · ") : "—");
      cell(row, typeof model.go?.training === "boolean" ? (model.go.training ? "yes" : "no") : "—");
      cell(row, typeof model.go?.zdr === "boolean" ? (model.go.zdr ? "yes" : "no") : "—");
      rows.append(row);
    }
    if (!rows.children.length) emptyRow(rows, 11, "No models were returned for this account.");
    const supportedCount = payload.models.filter(
      (model) => model.locus_supported === true).length;
    status.textContent = catalogSnapshot.registration_available
      ? `${supportedCount} of ${payload.model_count} models for ${provider} / ${account} are supported by Locus. Catalog visibility does not confirm entitlement.`
      : `${payload.model_count} models for ${provider} / ${account}; registration requires a TOML startup source and reload manager.`;
  } catch {
    catalogSnapshot = null;
    status.textContent = "OpenCode model inventory is temporarily unavailable.";
    emptyRow(rows, 11, "Model inventory unavailable.");
  }
}

function updateCatalogSyncButton() {
  const selected = document.querySelectorAll(
    ".opencode-catalog-model-selection:checked").length;
  $("opencode-catalog-sync").disabled = !catalogSnapshot
    || !catalogSnapshot.registration_available || selected === 0;
}

export async function syncSelectedOpenCodeModels() {
  const status = $("opencode-catalog-status");
  if (!catalogSnapshot?.registration_available) return;
  let currentSelection;
  try { currentSelection = JSON.parse($("opencode-catalog-account").value); }
  catch { currentSelection = null; }
  if (!Array.isArray(currentSelection)
      || currentSelection[0] !== catalogSnapshot.provider
      || currentSelection[1] !== catalogSnapshot.account) {
    status.textContent = "The selected account changed. Fetch its catalog before registering models.";
    $("opencode-catalog-sync").disabled = true;
    return;
  }
  const selected_model_ids = [...document.querySelectorAll(
    ".opencode-catalog-model-selection:checked")].map((input) => input.value);
  if (!selected_model_ids.length) return;
  $("opencode-catalog-sync").disabled = true;
  status.textContent = `Registering ${selected_model_ids.length} selected model(s)…`;
  try {
    const response = await fetch("/api/opencode/catalog/sync", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({
        provider: catalogSnapshot.provider,
        account: catalogSnapshot.account,
        selected_model_ids,
        config_generation: catalogSnapshot.config_generation,
        config_source_digest: catalogSnapshot.config_source_digest,
      }),
    });
    const payload = await response.json();
    if (!response.ok || !payload?.available) {
      const code = payload?.error?.code || "catalog_sync_failed";
      status.textContent = code.startsWith("stale_")
        ? "Configuration changed since this inventory was fetched. Fetch it again before registering."
        : code === "catalog_selection_stale"
          ? "The selected models are no longer in the current catalog. Fetch it again."
          : code === "catalog_model_unsupported"
            ? "The selected model protocol is not supported by Locus."
          : "Selected models could not be registered in the active configuration.";
      return;
    }
    status.textContent = payload.added_model_ids.length
      ? `Registered ${payload.added_model_ids.length} model(s) in generation ${payload.config_generation}. Reload the page's configuration view to inspect routes and access policy.`
      : "The selected models were already registered with these provider bindings.";
    await loadOpenCodeCatalog();
  } catch {
    status.textContent = "Selected models could not be registered.";
  } finally {
    updateCatalogSyncButton();
  }
}
