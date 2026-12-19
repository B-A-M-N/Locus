"""The operator CLI's VERIFICATION helpers.

The CLI itself parses arguments and talks to the control socket. The
question "did the mutation actually take effect, and is the deployment
the one I think it is?" is a separate concern with its own rules, so it
lives here: one module, one owner, and the CLI imports it.

Nothing in this module mutates anything. Every helper either proves a
mutation landed, refuses an ambiguous outcome, or reports that the
evidence is unavailable.
"""

from __future__ import annotations

import json
import sys
import urllib.error
import urllib.request
from pathlib import Path
from typing import Optional

from gateway.control.active_release import inspect_cli_path_shadowing


def go_section_of(status: dict) -> dict:
    """Return the status ``capacity_authority.go`` block or raise."""
    try:
        section = (status or {}).get("capacity_authority") or {}
        go = section.get("go")
    except Exception:
        go = None
    if not isinstance(go, dict):
        raise RuntimeError(
            "Locus did not report its Go authority identity; "
            "refusing to guess admission state.")
    return go


def controller_live_totals(observed: dict) -> dict:
    """Tolerant active/queued totals projected from Python-path controllers."""
    active = 0
    queued = 0
    revisions = set()
    controllers = observed.get("controllers") if isinstance(observed, dict) else None
    if isinstance(controllers, dict):
        for state in controllers.values():
            if not isinstance(state, dict):
                continue
            for key in ("active_upstream", "queued"):
                try:
                    value = state.get(key, 0)
                    if value is None or isinstance(value, bool):
                        continue
                    number = int(value)
                except (TypeError, ValueError, OverflowError):
                    continue
                if number > 0:
                    if key == "active_upstream":
                        active += number
                    else:
                        queued += number
            try:
                revision = state.get("policy_revision")
                if isinstance(revision, bool):
                    continue
                revisions.add(int(revision))
            except (TypeError, ValueError, OverflowError):
                pass
    totals: dict = {"active": active, "queued": queued}
    if len(revisions) == 1:
        totals["policy_revision"] = next(iter(revisions))
    return totals


def verify_go_drain(pre: dict, observed: dict, want_draining: bool) -> dict:
    """Pin generation + authority identity across a Go drain mutation."""
    if observed.get("runtime_generation") != pre.get("runtime_generation"):
        raise RuntimeError(
            "Runtime generation changed during the command; "
            "read status and retry.")
    pre_go = go_section_of(pre)
    post_go = go_section_of(observed)
    pre_live = pre_go.get("live") or {}
    post_live = post_go.get("live") or {}
    if post_live.get("unavailable") is not None:
        raise RuntimeError(
            "Locus go authority state is unavailable after the mutation "
            "(%s); outcome is unknown. Inspect status before retrying."
            % (post_live.get("unavailable"),))
    for key in ("authority_instance_id", "authority_epoch",
                "policy_revision", "policy_fingerprint"):
        if post_live.get(key) != pre_live.get(key):
            raise RuntimeError(
                "Locus serving authority changed during the command "
                "(%s moved); outcome is ambiguous. Inspect status before "
                "retrying." % key)
    if post_live.get("draining") is not want_draining:
        raise RuntimeError(
            "Locus go authority did not confirm the requested admission state.")
    live = {"serving_authority": "go", "draining": want_draining}
    for key in ("active", "queued", "epoch", "policy_revision",
                "retained", "uncertain"):
        try:
            value = post_live.get(key)
            if value is None or isinstance(value, bool):
                continue
            live[key] = int(value)
        except (TypeError, ValueError, OverflowError):
            continue
    return live


def verify_python_drain(pre: dict, observed: dict,
                         want_draining: bool) -> dict:
    """Pin generation across a Python drain mutation (controller state)."""
    if observed.get("runtime_generation") != pre.get("runtime_generation"):
        raise RuntimeError(
            "Runtime generation changed during the command; "
            "read status and retry.")
    controllers = observed.get("controllers") or {}
    mismatched = [
        str(name) for name, state in controllers.items()
        if not isinstance(state, dict)
        or bool(state.get("draining")) is not want_draining
    ]
    if (not controllers or mismatched
            or observed.get("global_admission_draining") is not want_draining):
        raise RuntimeError(
            "Locus did not confirm the requested admission state" +
            (": " + ", ".join(mismatched) if mismatched else "."))
    live = controller_live_totals(observed)
    live["serving_authority"] = "python"
    live["draining"] = want_draining
    return live


def dashboard_url(port: int) -> str:
    if not 1 <= int(port) <= 65535:
        raise RuntimeError("Dashboard port must be between 1 and 65535.")
    return f"http://127.0.0.1:{int(port)}/"


def verify_dashboard(url: str) -> dict:
    request = urllib.request.Request(
        url, headers={"Accept": "text/html", "User-Agent": "Locus-CLI"},
        method="GET")
    try:
        with urllib.request.urlopen(request, timeout=1.5) as response:
            if response.status != 200 or response.geturl() != url:
                raise RuntimeError("The service on this port is not the Locus dashboard.")
            content_type = str(response.headers.get("Content-Type", "")).lower()
            if "text/html" not in content_type:
                raise RuntimeError("The service on this port is not the Locus dashboard.")
            release_id = str(response.headers.get("X-Locus-Release-ID", "") or "")
            artifact_identity = str(
                response.headers.get("X-Locus-Artifact-Identity", "") or "")
            dashboard_pid = str(response.headers.get("X-Locus-PID", "") or "")
            body = response.read(1024 * 1024 + 1)
    except (OSError, TimeoutError, urllib.error.URLError) as exc:
        raise RuntimeError(f"The managed Locus dashboard is unavailable at {url}") from exc
    if len(body) > 1024 * 1024 or b"<title>Locus \xc2\xb7 Operations</title>" not in body:
        raise RuntimeError("The service on this port did not identify itself as the Locus dashboard.")
    return {"release_id": release_id or None,
            "artifact_identity": artifact_identity or None,
            "pid": dashboard_pid or None}


def verified_cli_release_id(executable: Path) -> Optional[str]:
    """Read the canonical identity from the executable's verified release."""
    try:
        from gateway.runtime.deployment_identity import verified_release_identity
        resolved = executable.resolve(strict=True)
        scripts = resolved.parent
        venv = scripts.parent
        root = venv.parent
        if scripts.name != "bin" or venv.name != "venv":
            return None
        # The identity is reported only when the release verifies its own
        # deployed artifacts, so the CLI cannot claim a release whose
        # files do not match its manifest.
        manifest = verified_release_identity(root)
        return str(manifest.get("release_id") or "") or None
    except (OSError, ValueError, TypeError, json.JSONDecodeError):
        return None


def release_alignment(status: dict, executable: Optional[Path] = None) -> dict:
    """Compare the CLI, the gateway and the dashboard release identity.

    ``executable`` is the CLI's own executable; the caller passes it so
    this module never reads the process arguments itself.
    """
    receipt = status.get("deployment_receipt") or {}
    if executable is None:
        executable = Path(sys.argv[0]).resolve()
    else:
        executable = Path(executable).resolve()
    cli_release = verified_cli_release_id(executable)
    try:
        from importlib.metadata import version
        cli_version = version("locus")
    except Exception:
        cli_version = None
    try:
        dashboard = verify_dashboard(dashboard_url(18800))
    except RuntimeError:
        dashboard = {"release_id": None, "artifact_identity": None,
                     "pid": None}
    cli_release = cli_release or "unknown"
    gateway_release = receipt.get("release_id") or "unknown"
    dashboard_release = dashboard.get("release_id") or "unknown"
    known = [str(value) for value in (cli_release, gateway_release, dashboard_release)
             if value not in (None, "", "unknown")]
    aligned = len(known) == 3 and len(set(known)) == 1
    path_hygiene = inspect_cli_path_shadowing(current_executable=executable)
    warnings: list[str] = []
    if not aligned:
        warnings.append("CLI, gateway, and dashboard release alignment is not confirmed.")
    if path_hygiene.get("shadowed_by_user_local"):
        warnings.extend(path_hygiene.get("warnings") or [])
    return {
        "cli": {"release_id": cli_release, "executable": str(executable),
                "package_version": cli_version,
                "path_hygiene": path_hygiene},
        "gateway": {"release_id": gateway_release,
                    "artifact_identity": receipt.get("artifact_identity"),
                    "artifact_state": receipt.get("artifact_state", "unknown"),
                    "pid": receipt.get("pid"),
                    "runtime_generation": status.get("runtime_generation")},
        "dashboard": {"release_id": dashboard_release,
                      "artifact_identity": dashboard.get("artifact_identity"),
                      "pid": dashboard.get("pid")},
        "aligned": aligned and not bool(path_hygiene.get("shadowed_by_user_local")),
        "warning": " ".join(warnings) if warnings else None,
    }


def _doctor_check(verdict: str, summary: str, **evidence) -> dict:
    return {"status": verdict, "summary": summary, "evidence": evidence}


def _opencode_credential_checks(status: dict, managed_credentials: dict) -> dict:
    """Project Go and Zen credential configuration without probing providers."""
    provider_ids = ("opencode_go", "opencode_zen")
    settings = status.get("settings")
    settings = settings if isinstance(settings, dict) else {}
    configured_accounts = {provider: set() for provider in provider_ids}
    configured_providers = set()

    for provider in settings.get("declared_providers", ()) or ():
        if isinstance(provider, dict) and provider.get("name") in configured_accounts:
            configured_providers.add(provider["name"])
    for model in settings.get("declared_models", ()) or ():
        if not isinstance(model, dict):
            continue
        provider = model.get("provider")
        account = model.get("account")
        if provider in configured_accounts:
            configured_providers.add(provider)
            if isinstance(account, str) and account:
                configured_accounts[provider].add(account)
    environment_providers = settings.get("environment_providers")
    if isinstance(environment_providers, dict):
        for account, provider in environment_providers.items():
            if provider in configured_accounts and isinstance(account, str):
                configured_providers.add(provider)
                configured_accounts[provider].add(account)

    available = (isinstance(managed_credentials, dict)
                 and managed_credentials.get("available") is True)
    rows = (managed_credentials.get("credentials", ())
            if isinstance(managed_credentials, dict) else ())
    rows = rows if isinstance(rows, list) else []
    for row in rows:
        if (isinstance(row, dict) and row.get("provider") in configured_accounts
                and isinstance(row.get("account"), str)
                and row["account"]):
            configured_providers.add(row["provider"])

    checks = {}
    for provider in provider_ids:
        provider_rows = [row for row in rows
                         if isinstance(row, dict)
                         and row.get("provider") == provider]
        active_accounts = sorted({
            row["account"] for row in provider_rows
            if row.get("status") == "active"
            and isinstance(row.get("account"), str) and row["account"]
            and row.get("expired_now") is not True
        })
        inactive_accounts = sorted({
            row["account"] for row in provider_rows
            if (row.get("status") in {
                    "inactive", "expired", "revoked", "quarantined"}
                or row.get("expired_now") is True)
            and isinstance(row.get("account"), str) and row["account"]
        } - set(active_accounts))
        unknown_status_accounts = sorted({
            row["account"] for row in provider_rows
            if row.get("status") not in {
                "active", "inactive", "expired", "revoked", "quarantined"
            }
            and isinstance(row.get("account"), str) and row["account"]
        } - set(active_accounts) - set(inactive_accounts))
        declared_accounts = configured_accounts[provider]
        known_accounts = sorted(declared_accounts | set(active_accounts)
                                | set(inactive_accounts)
                                | set(unknown_status_accounts))
        inventory_accounts = set(active_accounts) | set(inactive_accounts) | set(
            unknown_status_accounts)
        missing_accounts = sorted(declared_accounts - inventory_accounts)
        failing_inactive_accounts = (
            sorted(set(inactive_accounts) & declared_accounts)
            if declared_accounts else
            list(inactive_accounts) if not active_accounts else [])
        truncated = (isinstance(managed_credentials, dict)
                     and managed_credentials.get("truncated") is True)
        if truncated:
            verdict = "UNKNOWN"
            summary = (f"The managed credential inventory is truncated; {provider} "
                       "account coverage is incomplete.")
        elif not available:
            verdict = "UNKNOWN" if provider in configured_providers or provider_rows else "NOT_CONFIGURED"
            summary = (f"{provider} credential status is unavailable."
                       if verdict == "UNKNOWN" else
                       f"No {provider} account or credential is configured.")
        elif provider not in configured_providers and not provider_rows:
            verdict = "NOT_CONFIGURED"
            summary = f"No {provider} account or credential is configured."
        elif missing_accounts or failing_inactive_accounts:
            verdict = "FAIL"
            summary = (f"Configured {provider} accounts are missing or their "
                       "credentials are inactive or expired.")
        elif not provider_rows and declared_accounts:
            verdict = "FAIL"
            summary = f"Configured {provider} accounts have no managed credential."
        elif not provider_rows and provider in configured_providers:
            verdict = "UNKNOWN"
            summary = (f"{provider} is configured, but no account identity is "
                       "available to verify.")
        elif active_accounts:
            verdict = "UNKNOWN"
            summary = (f"{provider} has active managed credential configuration; "
                       "endpoint usability was not tested.")
        elif unknown_status_accounts:
            verdict = "UNKNOWN"
            summary = f"{provider} credential status values are incomplete or unknown."
        else:
            verdict = "UNKNOWN"
            summary = f"{provider} credential configuration evidence is incomplete."
        checks[provider] = _doctor_check(
            verdict, summary, configured_accounts=sorted(declared_accounts),
            credential_accounts=known_accounts,
            active_accounts=active_accounts, inactive_accounts=inactive_accounts,
            missing_accounts=missing_accounts,
            failing_inactive_accounts=failing_inactive_accounts,
            unknown_status_accounts=unknown_status_accounts,
            managed_credential_inventory_available=available,
            managed_credential_inventory_truncated=truncated,
            endpoint_usability="not_tested")
    return checks


def doctor_report(status: dict, *, observed_at: str,
                  managed_credentials: dict | None = None) -> dict:
    """Build a content-free health report from one authenticated status read.

    Missing evidence stays UNKNOWN. This projection never probes providers,
    changes runtime state, or interprets an HTTP success as inference health.
    """
    status = status if isinstance(status, dict) else {}
    security = status.get("security")
    security = security if isinstance(security, dict) else {}
    security_profile = security.get("profile")
    security_identity_mode = security.get("client_identity_mode")
    security_key_mode = security.get("client_key_mode")
    legacy_passthrough = security.get("legacy_credential_passthrough")
    if (not isinstance(security_profile, str)
            or security_profile not in {"compatibility", "hardened"}):
        security_verdict = "UNKNOWN"
        security_summary = "Effective security profile evidence is unavailable or invalid."
    elif (security_profile == "hardened"
          and security_identity_mode == "authenticated"
          and legacy_passthrough is False):
        security_verdict = "PASS"
        security_summary = (
            "Hardened profile is active with authenticated identity and "
            "legacy credential passthrough disabled.")
    elif security_profile == "hardened":
        security_verdict = "FAIL"
        security_summary = (
            "Hardened profile is active but its identity or credential "
            "passthrough evidence is inconsistent.")
    else:
        security_verdict = "NOT_CONFIGURED"
        security_summary = (
            "Compatibility profile is active; inspect identity mode and "
            "legacy credential passthrough before production use.")
    receipt = status.get("deployment_receipt")
    receipt = receipt if isinstance(receipt, dict) else {}
    alignment = status.get("release_alignment")
    alignment = alignment if isinstance(alignment, dict) else {}
    cli_alignment = alignment.get("cli") if isinstance(alignment.get("cli"), dict) else {}
    ids = [((alignment.get(name) or {}).get("release_id")
            if isinstance(alignment.get(name), dict) else None)
           for name in ("cli", "gateway", "dashboard")]
    gateway_dashboard_ids = ids[1:]
    known_gateway_dashboard = [str(value) for value in gateway_dashboard_ids
                               if value not in (None, "", "unknown")]
    if len(known_gateway_dashboard) != 2:
        release_verdict = "UNKNOWN"
        release_summary = "Gateway or dashboard release identity is unavailable."
    elif len(set(known_gateway_dashboard)) == 1:
        release_verdict = "PASS"
        release_summary = "Gateway and dashboard release IDs agree."
    else:
        release_verdict = "FAIL"
        release_summary = "Gateway and dashboard release IDs differ."
    cli_gateway_ids = ids[:2]
    known_cli_gateway = [str(value) for value in cli_gateway_ids
                         if value not in (None, "", "unknown")]
    if len(known_cli_gateway) != 2:
        cli_gateway_verdict = "UNKNOWN"
        cli_gateway_summary = "CLI or gateway release identity is unavailable."
    elif len(set(known_cli_gateway)) == 1:
        cli_gateway_verdict = "PASS"
        cli_gateway_summary = "CLI and gateway release IDs agree."
    else:
        cli_gateway_verdict = "FAIL"
        cli_gateway_summary = "CLI and gateway release IDs differ."

    artifact_state = str(receipt.get("artifact_state") or "unknown").lower()
    artifact_identity = str(receipt.get("artifact_identity") or "")
    deployed_commit = str(receipt.get("deployed_commit") or "")
    artifact_verdict = ("PASS" if artifact_state == "verified" and
                        artifact_identity and deployed_commit else
                        "FAIL" if artifact_state in {"failed", "unverified"} else
                        "UNKNOWN")
    artifact_evidence = {"artifact_state": artifact_state}
    if artifact_identity:
        artifact_evidence["artifact_identity"] = artifact_identity
    if deployed_commit:
        artifact_evidence["deployed_commit"] = deployed_commit

    dashboard_identity = ""
    dashboard_alignment = alignment.get("dashboard")
    if isinstance(dashboard_alignment, dict):
        dashboard_identity = str(
            dashboard_alignment.get("artifact_identity") or "").strip()
    if artifact_state != "verified" or not artifact_identity or not dashboard_identity:
        artifact_alignment_verdict = "UNKNOWN"
        artifact_alignment_summary = (
            "Verified gateway or dashboard artifact identity is unavailable.")
    elif artifact_identity == dashboard_identity:
        artifact_alignment_verdict = "PASS"
        artifact_alignment_summary = (
            "Gateway and dashboard artifact identities agree.")
    else:
        artifact_alignment_verdict = "FAIL"
        artifact_alignment_summary = (
            "Gateway and dashboard artifact identities differ.")

    mode = status.get("serving_authority")
    live = status.get("authority_live")
    live = live if isinstance(live, dict) else {}
    go = ((status.get("capacity_authority") or {}).get("go")
          if isinstance(status.get("capacity_authority"), dict) else None)
    go = go if isinstance(go, dict) else {}
    go_live = go.get("live") if isinstance(go.get("live"), dict) else {}
    if mode == "go":
        sidecar = ("FAIL" if live.get("unavailable") or go_live.get("unavailable")
                   else "PASS" if isinstance(live.get("draining"), bool)
                   else "UNKNOWN")
        sidecar_summary = ("Serving Go authority is unavailable." if sidecar == "FAIL"
                           else "Serving Go authority status is readable." if sidecar == "PASS"
                           else "Serving Go authority status is missing.")
        sidecar_evidence = {"serving_authority": "go"}
    elif mode in {"python", "shadow"}:
        sidecar = "UNKNOWN"
        sidecar_summary = "Go sidecar is not selected; its reachability was not checked."
        sidecar_evidence = {"serving_authority": str(mode)}
    else:
        sidecar = "UNKNOWN"
        sidecar_summary = "Serving authority is unknown."
        sidecar_evidence = {}

    drain = status.get("global_admission_draining")
    authority_drain = live.get("draining")
    if drain is True or authority_drain is True:
        admission_verdict = "FAIL"
        admission_summary = "Admission is explicitly paused."
    elif drain is False and authority_drain is False:
        admission_verdict = "PASS"
        admission_summary = "Gateway and selected authority report admission open."
    else:
        admission_verdict = "UNKNOWN"
        admission_summary = "Admission state is incomplete or inconsistent."

    controllers = status.get("controllers")
    controllers = controllers if isinstance(controllers, dict) else {}
    route_states = [value.get("health_state") for value in controllers.values()
                    if isinstance(value, dict)]
    route_availability = [value.get("availability_state")
                          for value in controllers.values() if isinstance(value, dict)]
    route_drains = [value.get("draining") for value in controllers.values()
                    if isinstance(value, dict)]
    route_shutdown = [value.get("shutting_down") for value in controllers.values()
                      if isinstance(value, dict)]
    if not controllers or len(route_states) != len(controllers):
        route_verdict, route_summary = "UNKNOWN", "Route health evidence is incomplete."
    elif any(value in {"degraded", "rate_limited", "unhealthy"} for value in route_states):
        route_verdict, route_summary = "FAIL", "At least one route reports degraded health."
    elif any(value in {"OPEN", "HALF_OPEN"} for value in route_availability):
        route_verdict, route_summary = "FAIL", "At least one route circuit is open or recovering."
    elif any(value is True for value in route_drains + route_shutdown):
        route_verdict, route_summary = "FAIL", "At least one route is paused or shutting down."
    elif all(value == "healthy" for value in route_states) and all(
            value is False for value in route_drains) and all(
            value == "CLOSED" for value in route_availability) and all(
            value is False for value in route_shutdown):
        route_verdict, route_summary = "PASS", "All reported routes are healthy and accepting."
    else:
        route_verdict, route_summary = "UNKNOWN", "Route readiness is not fully established."

    accounting = status.get("accounting")
    accounting = accounting if isinstance(accounting, dict) else {}
    if accounting.get("available") is not True:
        runtime_accounting_verdict = "UNKNOWN"
        runtime_accounting_summary = "Runtime accounting status is unavailable."
    elif accounting.get("degraded") is True:
        runtime_accounting_verdict = "FAIL"
        runtime_accounting_summary = "Runtime accounting reports degraded state."
    elif accounting.get("degraded") is False:
        runtime_accounting_verdict = "PASS"
        runtime_accounting_summary = "Runtime accounting reports available and not degraded."
    else:
        runtime_accounting_verdict = "UNKNOWN"
        runtime_accounting_summary = "Runtime accounting degradation state is unavailable."
    price_coverage = accounting.get("price_coverage")
    if isinstance(price_coverage, dict) and price_coverage.get("complete") is True:
        accounting_policy_verdict = "PASS"
        accounting_policy_summary = "Runtime accounting reports complete price coverage."
    elif isinstance(price_coverage, dict) and price_coverage.get("complete") is False:
        accounting_policy_verdict = "FAIL"
        accounting_policy_summary = "Runtime accounting reports incomplete price coverage."
    else:
        accounting_policy_verdict = "UNKNOWN"
        accounting_policy_summary = "Runtime status does not expose price coverage."

    ledger_health = accounting.get("durable_ledger_health")
    if isinstance(ledger_health, dict) and ledger_health.get("state") in {
            "PASS", "FAIL", "UNKNOWN", "NOT_CONFIGURED"}:
        ledger_verdict = ledger_health["state"]
        ledger_evidence = ledger_health.get("evidence")
        ledger_evidence = (ledger_evidence[:64] if isinstance(ledger_evidence, str)
                           else "unspecified")
        ledger_summary = {
            "PASS": "Durable ledger storage is configured and its bounded probe passed.",
            "FAIL": "Durable ledger storage is configured but its bounded probe failed.",
            "UNKNOWN": "Durable ledger health evidence is incomplete.",
            "NOT_CONFIGURED": "Durable ledger storage is not configured.",
        }[ledger_verdict]
    else:
        ledger_verdict = "UNKNOWN"
        ledger_evidence = "ledger_health_unavailable"
        ledger_summary = "Status does not expose a distinct durable ledger health receipt."

    identity = status.get("client_identity")
    identity = identity if isinstance(identity, dict) else {}
    environments = identity.get("environments")
    environments = environments if isinstance(environments, dict) else {}
    credential_counts = {
        str(name): int(value.get("configured_credential_count") or 0)
        for name, value in environments.items() if isinstance(value, dict)
        and isinstance(value.get("configured_credential_count"), int)
        and not isinstance(value.get("configured_credential_count"), bool)
    }
    if not environments or len(credential_counts) != len(environments):
        credential_verdict = "UNKNOWN"
    elif any(count > 0 for count in credential_counts.values()):
        credential_verdict = "UNKNOWN"
    else:
        credential_verdict = "NOT_CONFIGURED"

    operational_views = status.get("operational_views")
    if not isinstance(operational_views, dict):
        operational_views = receipt.get("operational_views")
    if isinstance(operational_views, dict) and operational_views.get("requested") is True:
        operational_verdict = ("PASS" if operational_views.get("active") is True else
                               "FAIL" if operational_views.get("active") is False else
                               "UNKNOWN")
        operational_summary = ("Requested operational health views are active."
                               if operational_verdict == "PASS" else
                               "Requested operational health views are unavailable."
                               if operational_verdict == "FAIL" else
                               "Operational health view state is incomplete.")
    elif isinstance(operational_views, dict) and operational_views.get("requested") is False:
        operational_verdict = "NOT_CONFIGURED"
        operational_summary = "Optional operational health views are not configured."
    else:
        operational_verdict = "UNKNOWN"
        operational_summary = "Operational health monitoring status is unavailable."

    broker = status.get("operator_broker")
    if not isinstance(broker, dict):
        broker_verdict = "UNKNOWN"
        broker_summary = "Status does not expose operator broker authorization evidence."
    else:
        broker_state = broker.get("state")
        broker_required = broker.get("required")
        broker_authorized = broker.get("authorized")
        identity_mode = broker.get("identity_mode")
        broker_instance = broker.get("authority_instance_id")
        broker_epoch = broker.get("authority_epoch")
        broker_identity_valid = (
            isinstance(broker_instance, str) and bool(broker_instance)
            and isinstance(broker_epoch, int) and not isinstance(broker_epoch, bool)
            and broker_epoch > 0)
        if (broker_state == "ready" and identity_mode in {
                    "single_identity", "split_identity"}
                and broker_required is True
                and broker_authorized is True and broker_identity_valid):
            broker_verdict = "PASS"
            broker_summary = "Operator broker authorization and authority identity are verified."
        elif (broker_state == "not_configured"
              and identity_mode == "single_identity"
              and broker_required is False and broker_authorized is None):
            broker_verdict = "NOT_CONFIGURED"
            broker_summary = "A separate operator broker is not required by the active mode."
        elif (broker_state == "not_selected" and broker_required is False
              and broker_authorized is None):
            broker_verdict = "NOT_CONFIGURED"
            broker_summary = "Go operator broker is not selected by the active authority."
        elif (broker_state in {"unavailable", "misconfigured", "unauthorized"}
              or broker_state == "not_configured" and (
                  identity_mode != "single_identity" or broker_required is not False)
              or (
                broker_state == "ready" and (
                    broker_required is not True or broker_authorized is not True
                    or identity_mode not in {"single_identity", "split_identity"}
                    or not broker_identity_valid))):
            broker_verdict = "FAIL"
            broker_summary = "Required operator broker authorization is unavailable or invalid."
        else:
            broker_verdict = "UNKNOWN"
            broker_summary = "Operator broker authorization evidence is incomplete."

    opencode_credentials = _opencode_credential_checks(
        status, managed_credentials or {})
    checks = {
        "security_profile": _doctor_check(
            security_verdict, security_summary,
            profile=(security_profile if isinstance(security_profile, str)
                     else "unknown"),
            client_identity_mode=(
                security_identity_mode
                if isinstance(security_identity_mode, str) else "unknown"),
            client_key_mode=(
                security_key_mode
                if isinstance(security_key_mode, str) else "unknown"),
            legacy_credential_passthrough=(
                legacy_passthrough if isinstance(legacy_passthrough, bool)
                else "unknown")),
        "source_artifact_alignment": _doctor_check(
            artifact_verdict,
            "Deployed artifact inventory is verified." if artifact_verdict == "PASS"
            else "Deployed artifact verification failed." if artifact_verdict == "FAIL"
            else "Deployed artifact verification is unavailable.", **artifact_evidence),
        "gateway_dashboard_artifact_alignment": _doctor_check(
            artifact_alignment_verdict, artifact_alignment_summary,
            gateway_artifact_identity=(artifact_identity or "unknown"),
            dashboard_artifact_identity=(dashboard_identity or "unknown")),
        "gateway_dashboard_alignment": _doctor_check(
            release_verdict, release_summary,
            cli_release=ids[0] or "unknown", gateway_release=ids[1] or "unknown",
            dashboard_release=ids[2] or "unknown"),
        "cli_gateway_alignment": _doctor_check(
            cli_gateway_verdict, cli_gateway_summary,
            cli_release=ids[0] or "unknown", gateway_release=ids[1] or "unknown"),
        "go_sidecar_reachability": _doctor_check(
            sidecar, sidecar_summary, **sidecar_evidence),
        "operator_broker_authorization": _doctor_check(
            broker_verdict, broker_summary,
            broker_state=(broker.get("state", "unknown")
                          if isinstance(broker, dict) else "unknown"),
            identity_mode=(broker.get("identity_mode", "unknown")
                           if isinstance(broker, dict) else "unknown"),
            authority_instance_id=(broker.get("authority_instance_id", "unknown")
                                   if isinstance(broker, dict) else "unknown"),
            authority_epoch=(broker.get("authority_epoch", "unknown")
                             if isinstance(broker, dict) else "unknown")),
        "durable_ledger_health": _doctor_check(
            ledger_verdict, ledger_summary, evidence=ledger_evidence),
        "recovery_gate": _doctor_check(
            "FAIL" if go_live.get("recovery_pending") is True else
            "PASS" if mode == "go" and go_live.get("recovery_pending") is False else
            "NOT_CONFIGURED" if mode in {"python", "shadow"} else "UNKNOWN",
            "Go authority recovery is pending." if go_live.get("recovery_pending") is True
            else "Go authority recovery gate is clear." if mode == "go" and
            go_live.get("recovery_pending") is False
            else "Go authority is not selected." if mode in {"python", "shadow"}
            else "Go recovery gate state is unavailable."),
        "route_readiness": _doctor_check(
            route_verdict, route_summary, route_count=len(controllers)),
        "credential_availability": _doctor_check(
            credential_verdict,
            "Credential configuration is present; usability was not tested."
            if credential_counts and any(credential_counts.values()) else
            "No credentials are configured in reported environments." if
            credential_verdict == "NOT_CONFIGURED" else
            "Credential availability evidence is incomplete.",
            configured_counts=credential_counts),
        "opencode_go_credentials": opencode_credentials["opencode_go"],
        "opencode_zen_credentials": opencode_credentials["opencode_zen"],
        "accounting_runtime_health": _doctor_check(
            runtime_accounting_verdict, runtime_accounting_summary,
            accounting_mode=accounting.get("accounting_mode", "unknown"),
            budget_mode=accounting.get("budget_mode", "unknown")),
        "accounting_policy": _doctor_check(
            accounting_policy_verdict, accounting_policy_summary,
            price_coverage=(price_coverage if isinstance(price_coverage, dict)
                            else "unknown")),
        "admission_readiness": _doctor_check(
            admission_verdict, admission_summary,
            global_draining=drain if isinstance(drain, bool) else "unknown",
            authority_draining=(authority_drain if isinstance(authority_drain, bool)
                                else "unknown")),
        "operational_health_monitoring": _doctor_check(
            operational_verdict, operational_summary),
        "cli_path_hygiene": _doctor_check(
            "FAIL" if (
                isinstance(cli_alignment, dict)
                and isinstance(cli_alignment.get("path_hygiene"), dict)
                and (
                    cli_alignment["path_hygiene"].get("shadowed_by_user_local") is True
                    or cli_alignment["path_hygiene"].get("protocol_compatible") is False
                )
            ) else "PASS",
            "; ".join(cli_alignment["path_hygiene"].get("warnings") or [])
            if (
                isinstance(cli_alignment, dict)
                and isinstance(cli_alignment.get("path_hygiene"), dict)
                and (
                    cli_alignment["path_hygiene"].get("shadowed_by_user_local") is True
                    or cli_alignment["path_hygiene"].get("protocol_compatible") is False
                )
            ) else "CLI PATH resolution has no detected user-local shadowing.",
            selected_executable=(
                cli_alignment.get("path_hygiene", {}).get("selected_executable")
                if isinstance(cli_alignment, dict) else None
            ),
            shadowed_by_user_local=(
                bool(cli_alignment.get("path_hygiene", {}).get("shadowed_by_user_local"))
                if isinstance(cli_alignment, dict) else False
            ),
        ),
        "live_provider_qualification": _doctor_check(
            "PASS" if (
                isinstance(status.get("feature_status"), dict)
                and isinstance(status["feature_status"].get("provider_qualification"), dict)
                and status["feature_status"]["provider_qualification"].get("live_qualification") in {"passed", "verified"}
            ) else "UNKNOWN",
            "Live-provider qualification verified." if (
                isinstance(status.get("feature_status"), dict)
                and isinstance(status["feature_status"].get("provider_qualification"), dict)
                and status["feature_status"]["provider_qualification"].get("live_qualification") in {"passed", "verified"}
            ) else (
                "Executable qualification runner ready; live-provider qualification is pending explicit authorization."
                if (
                    isinstance(status.get("feature_status"), dict)
                    and isinstance(status["feature_status"].get("provider_qualification"), dict)
                    and status["feature_status"]["provider_qualification"].get("implemented") is True
                )
                else "Status does not expose live-provider qualification evidence."
            ),
            feature_status=status.get("feature_status") if isinstance(status.get("feature_status"), dict) else {},
        ),
    }
    verdicts = {item["status"] for item in checks.values()}
    overall = "FAIL" if "FAIL" in verdicts else "UNKNOWN" if "UNKNOWN" in verdicts else "PASS"
    report = {"observed_at": str(observed_at), "overall": overall, "checks": checks}
    if isinstance(status.get("feature_status"), dict):
        report["feature_status"] = dict(status["feature_status"])
    return report
