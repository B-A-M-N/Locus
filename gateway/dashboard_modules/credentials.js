// The credential surfaces.
//
// It owns the managed provider key store and the Locus application keys:
// what the gateway holds, what it can rotate, and what an operator may
// issue.

import { $, cell, count, emptyRow, state, text, time } from "./state.js";
import { api } from "./api.js";
import { setOpenCodeAccounts } from "./opencode_console.js";

const protocolLabels = {
  chat_completions: "Chat Completions",
  responses: "Responses",
  anthropic_messages: "Messages",
  gemini_generate_content: "Gemini Generate Content",
  system_one: "System One decisions",
  openai_decisions: "OpenAI Decisions",
  model_catalog: "Model catalog",
};

export function providerProtocolText(caps = {}) {
  const protocols = Array.isArray(caps.protocols)
    ? caps.protocols.map((name) => protocolLabels[name] || String(name)) : [];
  if (caps.profile === "console") protocols.push("Console profile");
  else if (caps.profile === "legacy") protocols.push("legacy URL profile");
  if (caps.session_header) {
    protocols.push(`session: ${String(caps.session_header)} (${caps.session_header_required ? "required" : "optional"})`);
  }
  return protocols.length ? protocols.join(" · ") : "unknown";
}

export function setClientKeyFormEnabled(enabled, reason) {
  const form = $("client-key-create-form");
  if (!form) return;
  form.querySelectorAll("input, button").forEach((el) => { el.disabled = !enabled; });
  const msg = $("client-key-create-message");
  if (msg && !enabled) msg.textContent = reason;
}

export function credentialCapabilityText(inventory = {}) {
  const caps = inventory.capabilities || {};
  const supported = (name) => caps[name]?.supported ? "yes" : "no";
  const create = caps.create?.authority === "provider_api" ? "API" : "manual";
  return `validate ${supported("validate")} · create ${create} · activate exact version ${supported("activate")} · drain leases ${supported("drain")} · local revoke ${supported("revoke_locally")} · upstream revoke ${supported("revoke_upstream")} · reconcile ${supported("reconcile")}`;
}

export async function loadCredentials() {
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
  } catch (error) { status.textContent = error.message; emptyRow(body, 12, "Credential status unavailable."); setOpenCodeAccounts([]); await loadClientKeys(); return; }
  const providerCaps = (result.provider_capabilities || {});
  const inventoryByAccount = new Map(
    (result.credential_capability_inventory || []).map((item) =>
      [`${item.provider}\u0000${item.account}`, item]),
  );
  const capabilitiesText = Object.entries(providerCaps).map(([provider, caps]) =>
    `${provider}: validate ${caps.can_validate ? "yes" : "no"}, create ${caps.can_create ? "yes" : "no"}, revoke ${caps.can_revoke ? "yes" : "no"}, protocols ${providerProtocolText(caps)}`,
  ).join("; ");
  if (result.available) {
    status.textContent = `Managed credential store is available. Managed keys are optional; environment/systemd keys remain the deployment keys.${capabilitiesText ? ` Provider management: ${capabilitiesText}.` : ""}`;
    status.className = "";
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
  }
  body.replaceChildren();
  setOpenCodeAccounts(result.credentials || []);
  const representedAccounts = new Set();
  (result.credentials || []).forEach((credential) => {
    const caps = providerCaps[credential.provider] || {};
    representedAccounts.add(`${credential.provider}\u0000${credential.account}`);
    const accountCapabilities = inventoryByAccount.get(
      `${credential.provider}\u0000${credential.account}`,
    );
    const row = document.createElement("tr");
    cell(row, credential.provider);
    cell(row, credential.account);
    cell(row, credential.version);
    cell(row, credential.status);
    cell(row, credential.rotation_due_at
      ? `${credential.rotation_due ? "due · " : "due "}${time(credential.rotation_due_at)}`
      : "not scheduled");
    cell(row, credential.expires_at ? time(credential.expires_at) : "never");
    cell(row, accountCapabilities
      ? credentialCapabilityText(accountCapabilities)
      : `validate ${caps.can_validate ? "yes" : "no"} · create ${caps.can_create ? "yes" : "no"} · revoke ${caps.can_revoke ? "yes" : "no"}`);
    cell(row, providerProtocolText(caps));
    cell(row, caps.native_batch ? "yes" : "no");
    cell(row, caps.batch_mode || "unknown");
    cell(row, credential.fingerprint);
    cell(row, credential.inflight);
    body.append(row);
  });
  (result.credential_capability_inventory || []).forEach((item) => {
    if (representedAccounts.has(`${item.provider}\u0000${item.account}`)) return;
    const caps = providerCaps[item.provider] || {};
    const row = document.createElement("tr");
    cell(row, item.provider);
    cell(row, item.account);
    cell(row, "—");
    cell(row, "no managed key");
    cell(row, "—");
    cell(row, "—");
    cell(row, credentialCapabilityText(item));
    cell(row, providerProtocolText(caps));
    cell(row, caps.native_batch ? "yes" : "no");
    cell(row, caps.batch_mode || "unknown");
    cell(row, "—");
    cell(row, item.evidence?.inflight_leases ?? 0);
    body.append(row);
  });
  if (!body.children.length) emptyRow(body, 12, result.available ? "No managed provider keys." : "Managed credential storage is unavailable, so no keys can be listed.");
  const operationBody = $("credential-operation-rows");
  operationBody.replaceChildren();
  (result.operations || []).forEach((operation) => {
    const row = document.createElement("tr");
    cell(row, operation.provider);
    cell(row, operation.account);
    cell(row, `${text(operation.credential_id)} v${text(operation.version)}`);
    cell(row, `${text(operation.related_credential_id)} v${text(operation.related_version)}`);
    cell(row, operation.status);
    cell(row, time(operation.updated_at || operation.created_at));
    const action = document.createElement("td");
    if (operation.status === "reconciliation_required") {
      for (const [outcome, label] of [
        ["verified", "Confirm revoked"],
        ["failed", "Confirm not revoked"],
      ]) {
        const button = document.createElement("button");
        button.type = "button";
        button.className = outcome === "verified" ? "button secondary" : "button danger";
        button.textContent = label;
        button.addEventListener("click", () => reconcileProviderRevocation(
          operation, outcome));
        action.append(button);
      }
    }
    row.append(action);
    operationBody.append(row);
  });
  if (!operationBody.children.length) {
    emptyRow(operationBody, 7, "No provider revocation operations.");
  }
  populateCredentialHints(result.credentials || []);
  await loadClientKeys();
}

async function reconcileProviderRevocation(operation, outcome) {
  const state = outcome === "verified"
    ? "the provider confirms the retired key is revoked"
    : "the provider confirms the retired key is still active";
  if (!window.confirm(`After checking the provider, confirm that ${state}? This records your check and never retries the provider call.`)) return;
  const status = $("credentials-status");
  try {
    await api("/api/credentials/reconcile", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ operation_id: operation.operation_id, outcome }),
    });
    await loadCredentials();
  } catch (error) {
    status.textContent = error.message;
    status.className = "footnote";
  }
}

export async function loadClientKeys(forceEnvironmentRefresh = false) {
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
      populateClientKeyScopeOptions({ available: false });
      emptyRow(body, 10, "Application keys unavailable.");
      $("client-keys-scope").textContent = text(result && result.remediation);
      return;
    }
    status.textContent = "Application key store is available. Plaintext keys are never listed. Application keys authorize callers; they are not provider keys.";
    status.className = "";
    setClientKeyFormEnabled(true, "");
    const keyMode = text(result.client_key_mode, "unknown");
    const modeGuidance = {
      unified: "Unified mode: choose the production environments this key may use and leave Models, Providers, and Accounts blank. The key inherits its authorization principal's full explicit inference grants.",
      provider_isolated: "Provider-isolated mode: choose production environments that resolve to one provider. Locus binds the key to that provider and those assigned accounts; leave Providers and Accounts blank. Use Models only to narrow access.",
      hybrid: "Hybrid mode: choose the production environments this key may use. Leave Models, Providers, and Accounts blank to inherit the client's grants, or fill them to narrow this key.",
    };
    const guidance = modeGuidance[keyMode];
    $("client-key-mode-guidance").textContent = typeof guidance === "string"
      ? guidance
      : "Key issuance mode is unknown. Check LOCUS_CLIENT_KEY_MODE before issuing a key.";
    $("client-keys-scope").textContent = `Mode: ${keyMode}. New keys default to these explicitly configured production environments: ${(result.production_environments || []).join(", ") || "none"}. Staging is always denied. Each request intersects the key restrictions with the authorization principal's current grants and the bound target.`;
    populateClientKeyScopeOptions(result.scope_options || {});
    if (result.scope_options?.available) {
      const count = Number(result.scope_options.target_count || 0);
      $("client-key-scope-options-status").textContent = count
        ? count + " executable model target" + (count === 1 ? "" : "s")
          + " in the active generation. Suggestions are optional; preview checks the selected principal's current grants."
        : "The active generation has no executable model targets. Key preview remains the authority for access.";
    } else {
      $("client-key-scope-options-status").textContent =
        "Active target suggestions are unavailable. Key preview still validates each restriction.";
    }
    if (forceEnvironmentRefresh || !state.clientKeyEnvDirty) {
      populateClientKeyEnvironments(result.production_environments || []);
      state.clientKeyEnvDirty = false;
    }
    body.replaceChildren();
    const keys = result.keys || [];
    const keysById = new Map(keys.map((key) => [key.key_id, key]));
    keys.forEach((key) => {
      const successor = keysById.get(key.successor_key_id);
      const predecessor = keysById.get(key.predecessor_key_id);
      const keyExpired = key.expires_at
        && key.expires_at <= Date.now() / 1000;
      const rotation = key.rotation || {
        state: "rotation state unknown", actions: {},
      };
      const rotationActions = rotation.actions || {};
      const row = document.createElement("tr");
      cell(row, `${key.name} · principal ${key.principal_id || key.name}`);
      cell(row, key.key_id);
      const relation = [];
      if (predecessor) relation.push(`successor of ${predecessor.key_id.slice(0, 8)}…`);
      if (successor) relation.push(`predecessor of ${successor.key_id.slice(0, 8)}…`);
      cell(row, `${key.key_family_id || key.key_id} · ${relation.join(" · ") || "root key"}`);
      cell(row, (key.environments || []).join(", "));
      cell(row, time(key.created_at));
      const lastUse = key.last_successful_use || { state: "unknown" };
      cell(row, lastUse.state === "observed"
        ? time(lastUse.timestamp) : "Unknown");
      const rotationDue = key.rotation_due_at
        ? `${key.rotation_due ? "due · " : "due "}${time(key.rotation_due_at)}`
        : "not scheduled";
      cell(row, `${rotation.state} · ${rotationDue}`);
      cell(row, key.expires_at ? time(key.expires_at) : "never");
      cell(row, key.revoked ? "revoked" : keyExpired ? "expired" : "active");
      const actions = document.createElement("td");
      if (rotationActions.stage) {
        const stageBtn = document.createElement("button");
        stageBtn.type = "button"; stageBtn.className = "button secondary"; stageBtn.textContent = "Stage";
        stageBtn.title = "Stage replacement key for zero-downtime rotation";
        stageBtn.addEventListener("click", () => stageRotateClientKey(key.name, key.key_id));
        actions.append(stageBtn);
      }
      if (rotationActions.rotate) {
        const rotate = document.createElement("button");
        rotate.type = "button"; rotate.className = "button secondary"; rotate.textContent = "Rotate";
        rotate.title = "Rotate immediately (revokes existing key)";
        rotate.addEventListener("click", () => rotateClientKey(key.name, key.key_id));
        actions.append(rotate);
      }
      if (rotationActions.revoke || rotationActions.cancel) {
        const revoke = document.createElement("button");
        revoke.type = "button"; revoke.className = "button danger";
        revoke.textContent = rotationActions.cancel
          ? "Cancel staged key" : "Revoke";
        revoke.title = rotationActions.cancel
          ? "Cancel this staged replacement and keep its predecessor active"
          : "Revoke key";
        revoke.addEventListener("click", () => revokeClientKey(key.name, key.key_id));
        actions.append(revoke);
      }
      if (rotationActions.retire) {
        const retire = document.createElement("button");
        retire.type = "button"; retire.className = "button danger";
        retire.textContent = "Retire predecessor";
        retire.title = "Retire only after proving possession of the staged replacement";
        retire.addEventListener("click", () => retireStagedClientKey(
          key.name, key.key_id, key.successor_key_id));
        actions.append(retire);
      }
      row.append(actions); body.append(row);
    });
    if (!body.children.length) emptyRow(body, 10, "No Locus application keys.");
  } catch (error) {
    status.textContent = error.message;
    status.className = "footnote";
    if (forceEnvironmentRefresh || !state.clientKeyEnvDirty) {
      populateClientKeyEnvironments([]);
      if (forceEnvironmentRefresh) state.clientKeyEnvDirty = false;
    }
    populateClientKeyScopeOptions({ available: false });
    emptyRow(body, 10, "Application keys unavailable.");
  }
}

export function populateClientKeyEnvironments(environments) {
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

export function populateClientKeyScopeOptions(options = {}) {
  const groups = [
    ["client-key-model-options", options.models],
    ["client-key-provider-options", options.providers],
    ["client-key-account-options", options.accounts],
  ];
  groups.forEach(([id, values]) => {
    const list = $(id);
    if (!list) return;
    list.replaceChildren();
    (Array.isArray(values) ? values : []).forEach((value) => {
      if (typeof value !== "string" || !value) return;
      const option = document.createElement("option");
      option.value = value;
      list.append(option);
    });
  });
}

export function displayIssuedClientKey(secret) {
  $("client-key-issued-value").textContent = secret;
  $("client-key-issued").hidden = false;
}

export function clearIssuedClientKey() {
  $("client-key-issued-value").textContent = "";
  $("client-key-issued").hidden = true;
}

function issuedKeyMessage(result, normal) {
  return result.durability_status === "uncertain"
    ? "Durability is uncertain: the write may have committed, but may not survive a crash. Copy the key, verify it before relying on it, and refresh the key list before retrying."
    : normal;
}

async function publishKeyPermissionDraft(plan, message) {
  const draft = plan.policy_draft || {};
  const principal = draft.principal_id;
  const additions = draft.add_permissions || [];
  const resultingPermissions = draft.resulting_permissions;
  const generation = draft.expected_generation;
  if (typeof principal !== "string" || !principal
      || !Number.isInteger(generation) || generation < 0
      || !Array.isArray(additions)
      || additions.some((permission) => typeof permission !== "string")
      || !Array.isArray(resultingPermissions)
      || resultingPermissions.some((permission) => typeof permission !== "string")) {
    throw new Error("The policy draft is incomplete; reload current settings and retry.");
  }

  const current = await api("/api/policies");
  if (current.generation !== generation) {
    throw new Error("Gateway policy changed after this draft was prepared. Refresh the key plan before publishing.");
  }
  const currentPermissions = current.settings?.client_permissions || {};
  if (!currentPermissions || typeof currentPermissions !== "object"
      || Array.isArray(currentPermissions)) {
    throw new Error("Current client permissions are unavailable; no changes were published.");
  }
  const quotaRequired = draft.quota_requires_operator_choice === true;
  const quotaInput = document.querySelector(
    '#client-key-create-form [name="max_concurrent_requests"]');
  const quotaText = String(quotaInput?.value || "").trim();
  const maxConcurrent = quotaRequired ? Number(quotaText) : null;
  if (quotaRequired && (!/^[1-9][0-9]*$/.test(quotaText)
      || !Number.isSafeInteger(maxConcurrent) || maxConcurrent <= 0)) {
    throw new Error("Choose a positive whole-number concurrency quota before publishing this policy draft.");
  }
  const nextPermissions = { ...currentPermissions,
    [principal]: resultingPermissions };
  const config = { client_permissions: nextPermissions };
  let quotaMessage = "";
  if (quotaRequired) {
    const currentQuotas = current.settings?.client_quotas || {};
    if (!currentQuotas || typeof currentQuotas !== "object"
        || Array.isArray(currentQuotas)) {
      throw new Error("Current client quotas are unavailable; no changes were published.");
    }
    const principalQuota = currentQuotas[principal] || {};
    if (!principalQuota || typeof principalQuota !== "object"
        || Array.isArray(principalQuota)) {
      throw new Error("Current principal quota is invalid; no changes were published.");
    }
    config.client_quotas = { ...currentQuotas,
      [principal]: { ...principalQuota,
        max_concurrent_requests: maxConcurrent } };
    quotaMessage = ` Set max_concurrent_requests=${maxConcurrent}.`;
  }
  const summary = [
    `Publish this policy draft for principal ${principal}?`,
    `Add permissions: ${additions.length ? additions.join(", ") : "none"}.`,
    "This changes the principal's current grants for every credential using that principal. No key will be issued by this action.",
    `Reviewed generation: ${generation}.${quotaMessage}`,
  ].join("\n\n");
  if (!window.confirm(summary)) return false;

  const result = await api("/api/policies", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({
      config,
      expected_generation: generation,
    }),
  });
  message.className = "form-message success";
  message.textContent = `Published access policy as generation ${text(result.generation)}. No key was issued; review the updated plan before creating one.`;
  try {
    await loadClientKeys();
  } catch (_error) {
    message.textContent += " Refresh the key page to check the updated prerequisites.";
  }
  return true;
}

export async function submitClientKey(event) {
  event.preventDefault();
  const form = $("client-key-create-form");
  const formData = new FormData(form);
  const name = String(formData.get("name") || "").trim();
  const principalId = String(formData.get("principal_id") || "").trim();
  const environments = formData.getAll("environments").map((value) => String(value));
  if (!environments.length) {
    $("client-key-create-message").textContent = "Select at least one production environment.";
    return;
  }
  const modelsRaw = String(formData.get("models") || "").trim();
  const providersRaw = String(formData.get("providers") || "").trim();
  const accountsRaw = String(formData.get("accounts") || "").trim();
  const allowMultiple = formData.get("allow_multiple") === "on";
  const parseList = (raw) => raw ? raw.split(",").map((s) => s.trim()).filter(Boolean) : [];
  const payload = {
    name,
    principal_id: principalId,
    environments,
  };
  if (allowMultiple) payload.allow_multiple = true;
  const models = parseList(modelsRaw);
  if (models.length) payload.models = models;
  const providers = parseList(providersRaw);
  if (providers.length) payload.providers = providers;
  const accounts = parseList(accountsRaw);
  if (accounts.length) payload.accounts = accounts;

  const message = $("client-key-create-message");
  message.textContent = "Checking current grants and quotas…";
  try {
    const plan = await api("/api/client-keys/plan", {
      method: "POST", headers: { "Content-Type": "application/json" },
      body: JSON.stringify(payload),
    });
    if (!plan.ready) {
      const missingPermissions = (plan.missing_permissions || []).join(", ") || "none reported";
      const missingApplications = (plan.applications_missing_explicit_permissions || [])
        .join(", ") || "none";
      const missingQuotas = (plan.missing_quota_principals || []).join(", ") || "none reported";
      const missingModels = (plan.missing_model_grants || []).join(", ") || "none reported";
      const policyDraft = plan.policy_draft || {};
      const suggestedPermissions = (policyDraft.add_permissions || []).join(", ") || "none";
      const canPublishDraft = Boolean(
        policyDraft.add_permissions?.length
        || policyDraft.quota_requires_operator_choice);
      const modelRequirement = plan.requires_at_least_one_model_grant
        ? "At least one exact model grant is required."
        : "";
      message.className = "form-message error";
      message.textContent = [
        `Key issuance is blocked: ${plan.blocking_reason || "policy prerequisites are missing"}.`,
        `Missing permissions: ${missingPermissions}.`,
        `Applications without explicit permissions: ${missingApplications}.`,
        `Missing quota principals: ${missingQuotas}.`,
        `Missing requested model grants: ${missingModels}.`,
        `Suggested additions for principal ${policyDraft.principal_id || "unknown"}: ${suggestedPermissions}.`,
        policyDraft.quota_requires_operator_choice
          ? "Choose a positive concurrency limit above or configure another quota in Settings; Locus never guesses quota limits."
          : "Existing quota policy is retained.",
        modelRequirement,
        canPublishDraft
          ? `Review the draft for generation ${policyDraft.expected_generation ?? "unknown"} and use the button below to publish it. This updates the active runtime only; update startup TOML separately to persist it.`
          : "Review and publish the missing policy in Settings > Policies, then retry issuance.",
      ].filter(Boolean).join(" ");
      if (canPublishDraft && Number.isInteger(policyDraft.expected_generation)) {
        const publish = document.createElement("button");
        publish.type = "button";
        publish.className = "button secondary";
        publish.textContent = "Review access and quota draft";
        publish.addEventListener("click", async () => {
          publish.disabled = true;
          try {
            const applied = await publishKeyPermissionDraft(plan, message);
            if (!applied) publish.disabled = false;
          } catch (error) {
            message.className = "form-message error";
            message.textContent = error.message;
            publish.disabled = false;
          }
        });
        message.append(document.createElement("br"), publish);
      }
      return;
    }
    const preview = await api("/api/client-keys/preview", {
      method: "POST", headers: { "Content-Type": "application/json" },
      body: JSON.stringify(payload),
    });
    const restrictions = preview.key_restrictions || {};
    const principals = (preview.principals || []).map((principal) =>
      `${principal.name}: grants ${principal.permissions.join(", ")}; quotas ${JSON.stringify(principal.quotas)}`,
    ).join("\n");
    const lifetime = preview.key_lifetime_seconds == null
      ? "no configured expiry"
      : `${preview.key_lifetime_seconds} seconds`;
    const guidance = preview.client_config_guidance || {};
    const summary = [
      `Issue credential ${preview.name} for principal ${preview.principal_id}?`,
      `Access workflow: ${guidance.access_workflow || "hybrid"} (mode: ${guidance.client_key_mode || "hybrid"})`,
      `Base URL: ${guidance.base_url || "/v1"}`,
      `Routes: ${(preview.environments || []).join(", ")}`,
      `Model restrictions: ${restrictions.models?.join(", ") || "inherit current grants"}`,
      `Provider restrictions: ${restrictions.providers?.join(", ") || "inherit current grants"}`,
      `Account restrictions: ${restrictions.accounts?.join(", ") || "inherit current grants"}`,
      `Key lifetime: ${lifetime}; renew ${preview.renew_before_expiry_seconds} seconds before expiry.`,
      `Multiple active keys: ${preview.allow_multiple ? "allowed" : "not allowed"}`,
      `Current principal policy:\n${principals}`,
      "The server revalidates policy when issuing. The secret is shown once.",
    ].join("\n\n");
    if (!window.confirm(summary)) return;
    message.textContent = "Issuing key…";
    const result = await api("/api/client-keys/create", {
      method: "POST", headers: { "Content-Type": "application/json" },
      body: JSON.stringify(payload),
    });
    displayIssuedClientKey(result.secret);
    const createdGuidance = result.client_config_guidance || guidance;
    const guidanceSuffix = createdGuidance.base_url
      ? ` Base URL: ${createdGuidance.base_url} · Auth: Authorization: Bearer <LOCUS_API_KEY> (OpenAI) or X-Locus-API-Key (Anthropic).`
      : "";
    message.textContent = issuedKeyMessage(
      result, `Issued a key for ${name}; copy it now.${guidanceSuffix}`);
    state.clientKeyEnvDirty = false;
    await loadClientKeys();
  } catch (error) { message.className = "form-message error"; message.textContent = error.message; }
}

export async function stageRotateClientKey(name, keyId) {
  const label = keyId ? `${name} (${keyId.slice(0, 8)}…)` : name;
  if (!window.confirm(`Stage a replacement key for ${label}? The current key remains active until retired, enabling zero-downtime rotation.`)) return;
  clearIssuedClientKey();
  try {
    const payload = { name, staged: true };
    if (keyId) payload.key_id = keyId;
    const result = await api("/api/client-keys/stage_rotate", {
      method: "POST", headers: { "Content-Type": "application/json" },
      body: JSON.stringify(payload),
    });
    displayIssuedClientKey(result.secret);
    $("client-key-create-message").textContent = issuedKeyMessage(
      result, `Staged replacement key for ${label}; distribute it, then retire the predecessor with the replacement key as proof.`);
    await loadClientKeys();
  } catch (error) { $("client-key-create-message").textContent = error.message; }
}

export async function retireStagedClientKey(name, keyId, successorKeyId) {
  const label = `${name} (${keyId.slice(0, 8)}…)`;
  let successorSecret = window.prompt(
    `Paste the verified replacement key (${String(successorKeyId).slice(0, 8)}…) to retire ${label}.`);
  if (!successorSecret) return;
  try {
    await api("/api/client-keys/retire-rotation", {
      method: "POST", headers: { "Content-Type": "application/json" },
      body: JSON.stringify({
        name, key_id: keyId, successor_secret: successorSecret,
      }),
    });
    $("client-key-create-message").textContent =
      `Retired predecessor ${label}; the verified replacement remains active.`;
    await loadClientKeys();
  } catch (error) {
    $("client-key-create-message").textContent = error.message;
  } finally {
    successorSecret = "";
  }
}

export async function rotateClientKey(name, keyId) {
  const label = keyId ? `${name} (${keyId.slice(0, 8)}…)` : name;
  if (!window.confirm(`Rotate ${label} now? The current key is revoked immediately and cannot be restored.`)) return;
  clearIssuedClientKey();
  try {
    const payload = { name };
    if (keyId) payload.key_id = keyId;
    const result = await api("/api/client-keys/rotate", {
      method: "POST", headers: { "Content-Type": "application/json" },
      body: JSON.stringify(payload),
    });
    displayIssuedClientKey(result.secret);
    $("client-key-create-message").textContent = issuedKeyMessage(
      result, `Rotated ${label}; copy the new key now.`);
    await loadClientKeys();
  } catch (error) { $("client-key-create-message").textContent = error.message; }
}

export async function revokeClientKey(name, keyId) {
  const label = keyId ? `${name} (${keyId.slice(0, 8)}…)` : name;
  if (!window.confirm(`Revoke ${label}'s active Locus application key? If this is a staged replacement, its predecessor remains active and can be staged again.`)) return;
  clearIssuedClientKey();
  try {
    const payload = { name };
    if (keyId) payload.key_id = keyId;
    await api("/api/client-keys/revoke", {
      method: "POST", headers: { "Content-Type": "application/json" },
      body: JSON.stringify(payload),
    });
    $("client-key-create-message").textContent = `Revoked ${label}'s active key.`;
    await loadClientKeys();
  } catch (error) { $("client-key-create-message").textContent = error.message; }
}

export function populateCredentialHints(credentials) {
  const providers = new Set(["opencode_go", "opencode_zen"]);
  const accounts = new Set();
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

function nativeCredentialHandoff(request, timeoutMs = 90000) {
  const id = crypto.randomUUID();
  return new Promise((resolve, reject) => {
    const timeout = window.setTimeout(() => {
      window.removeEventListener("message", onMessage);
      reject(new Error(request.op === "status"
        ? "Install the Locus credential bridge extension and native host, then configure its access to the credential socket."
        : "Credential handoff timed out. Check the key inventory before retrying."));
    }, timeoutMs);
    function onMessage(event) {
      const result = event.data;
      if (event.source !== window || event.origin !== window.location.origin
          || !result || result.type !== "locus-credential-handoff-result"
          || result.id !== id) return;
      window.clearTimeout(timeout);
      window.removeEventListener("message", onMessage);
      resolve(result.reply || { ok: false, error: "bridge_unavailable" });
    }
    window.addEventListener("message", onMessage);
    window.postMessage({
      type: request.op === "status"
        ? "locus-credential-bridge-probe" : "locus-credential-handoff",
      id, request,
    },
      window.location.origin);
  });
}

export async function submitProviderCredential(event) {
  event.preventDefault();
  const form = $("provider-key-form");
  const message = $("provider-key-message");
  const button = form.querySelector('button[type="submit"]');
  const provider = form.elements.namedItem("provider").value.trim();
  const account = form.elements.namedItem("account").value.trim();
  const credential = form.elements.namedItem("credential").value;
  if (!window.confirm(`Install or rotate the active key for ${provider} / ${account}?`)) return;
  button.disabled = true;
  message.className = "form-message";
  message.textContent = "Handing off key through the local credential bridge…";
  try {
    const bridge = await nativeCredentialHandoff({ op: "status" }, 1800);
    if (!bridge.ok || !bridge.available) {
      throw new Error(
        "Credential bridge unavailable. Install the Locus browser extension and native host, then check its access to the credential socket.");
    }
    const result = await nativeCredentialHandoff({
      op: "rotate", provider, account, credential,
    });
    if (!result.ok) {
      const reason = result.error === "provider_validation_required"
        ? "This provider does not offer key validation; the active key was not changed."
        : result.error === "bridge_unavailable"
          || result.error === "recipient_unavailable"
          || result.error === "unauthorized_peer"
          ? "Credential bridge unavailable. Install or start the Locus browser bridge and check the credential socket access."
          : result.failure_reason || "Provider credential rotation was rejected.";
      throw new Error(reason);
    }
    const record = result.credential || {};
    message.textContent = `Key installed. Validation: ${result.validation_performed ? "confirmed" : "not supported"}; provider revocation: ${text(result.provider_revocation_status, "unknown")}.`;
    if (record.provider) await loadCredentials();
  } catch (error) {
    message.className = "form-message error";
    message.textContent = error.message;
  } finally {
    form.elements.namedItem("credential").value = "";
    button.disabled = false;
  }
}
