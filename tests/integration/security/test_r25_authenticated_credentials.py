"""LOC-R25 tests: unified, provider-scoped, and hybrid authenticated credential workflows."""
from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace
import pytest

from gateway.admission_controller import AdmissionController
from gateway.config import GatewayConfig
from gateway.credentials.client_api_keys import ClientAPIKeyStore
from gateway.credentials.client_key_rotation import RotateApplicationKey
from gateway.runtime.client_key_admin import (
    ClientKeyAdministrationService,
    CreateApplicationKey,
    RevokeApplicationKey,
    build_client_config_guidance,
)
from gateway.runtime.client_key_migration import build_client_migration_plan


def _make_config(
    *,
    key_mode: str = "hybrid",
    identity_mode: str = "authenticated",
    permissions: dict | None = None,
    quotas: dict | None = None,
):
    return GatewayConfig(
        provider_id="openai",
        upstream="https://api.openai.com",
        upstreams={"anthropic": "https://api.anthropic.com"},
        environment_providers={"openai": "openai", "anthropic": "anthropic"},
        bind="127.0.0.1",
        port=18769,
        generation=3,
        client_identity_mode=identity_mode,
        client_key_mode=key_mode,
        production_environments=("openai", "anthropic"),
        client_permissions=permissions or {
            "app-unified": [
                "traffic:use",
                "provider:openai",
                "provider:anthropic",
                "account:openai",
                "account:anthropic",
                "model:gpt-4o",
                "model:claude-3-7-sonnet",
            ],
            "app-scoped-a": [
                "traffic:use",
                "provider:openai",
                "account:openai",
                "model:gpt-4o",
            ],
            "app-scoped-b": [
                "traffic:use",
                "provider:openai",
                "account:openai",
                "model:gpt-4o",
            ],
        },
        # Concurrency-only quotas: spending limits are NOT mandatory.
        client_quotas=quotas or {
            "app-unified": {"max_concurrent": 4},
            "app-scoped-a": {"max_concurrent": 2},
            "app-scoped-b": {"max_concurrent": 2},
        },
    )


def test_r25_unified_scoped_and_hybrid_workflows_share_one_authority(tmp_path: Path):
    store = ClientAPIKeyStore(str(tmp_path / "keys.sqlite3"))

    # 1. Unified mode: multi-provider key inherits full explicit grants, no narrower restrictions allowed.
    cfg_unified = _make_config(key_mode="unified")
    svc_unified = ClientKeyAdministrationService(cfg_unified, store)
    preview = svc_unified.preview_create(
        CreateApplicationKey(name="app-unified", environments=("openai", "anthropic"))
    )
    assert preview["valid"] is True
    assert preview["client_config_guidance"]["access_workflow"] == "unified"
    assert preview["client_config_guidance"]["base_url"] == "http://127.0.0.1:18769/v1"
    assert preview["client_config_guidance"]["authentication_requirements"]["spending_limits_mandatory"] is False
    assert "<LOCUS_API_KEY>" in preview["client_config_guidance"]["dialects"]["openai_compatible"]["auth_header"]

    k_unified, sec_unified = svc_unified.create(
        CreateApplicationKey(name="app-unified", environments=("openai", "anthropic"))
    )
    assert k_unified.principal_id == "app-unified"
    assert set(k_unified.environments) == {"openai", "anthropic"}

    # Narrower restriction in unified mode is rejected cleanly.
    with pytest.raises(ValueError, match="hybrid mode"):
        svc_unified.preview_create(
            CreateApplicationKey(name="app-unified", environments=("openai", "anthropic"), models=("gpt-4o",))
        )

    # 2. Provider-isolated mode: single-provider key persists exact provider/account restriction.
    cfg_iso = _make_config(key_mode="provider_isolated")
    svc_iso = ClientKeyAdministrationService(cfg_iso, store)
    k_iso, sec_iso = svc_iso.create(
        CreateApplicationKey(name="app-scoped-a", environments=("openai",))
    )
    assert k_iso.providers == ("openai",)
    assert k_iso.accounts == ("openai",)
    with pytest.raises(ValueError, match="exactly one provider"):
        svc_iso.create(
            CreateApplicationKey(name="app-unified", environments=("openai", "anthropic"), allow_multiple=True)
        )

    # 3. Hybrid mode: unified and narrowly scoped keys coexist in the same store/authority.
    cfg_hybrid = _make_config(key_mode="hybrid")
    svc_hybrid = ClientKeyAdministrationService(cfg_hybrid, store)
    k_narrow, sec_narrow = svc_hybrid.create(
        CreateApplicationKey(
            name="app-scoped-b",
            environments=("openai",),
            models=("gpt-4o",),
            providers=("openai",),
            accounts=("openai",),
        )
    )
    assert k_narrow.models == ("gpt-4o",)
    assert store.verify(sec_unified).principal_id == "app-unified"
    assert store.verify(sec_iso).principal_id == "app-scoped-a"
    assert store.verify(sec_narrow).principal_id == "app-scoped-b"

    # Independent rotation and revocation: revoking app-scoped-b leaves app-scoped-a and app-unified active.
    svc_hybrid.revoke(RevokeApplicationKey(name="app-scoped-b", key_id=k_narrow.key_id))
    assert store.verify(sec_narrow) is None
    assert store.verify(sec_iso) is not None
    assert store.verify(sec_unified) is not None

    # Rotation preserves principal_id and invalidates prior secret.
    rotated_key, rotated_sec = svc_hybrid.rotate(RotateApplicationKey(name="app-scoped-a", key_id=k_iso.key_id))
    assert rotated_key.principal_id == "app-scoped-a"
    assert store.verify(sec_iso) is None
    assert store.verify(rotated_sec).key_id == rotated_key.key_id


def test_r25_two_apps_sharing_provider_account_enforce_both_ceilings():
    # Physical provider-account ceiling = 3; each app independently limited to 2.
    cfg = GatewayConfig(
        provider_id="openai",
        max_concurrent_global=3,
        max_concurrent_per_client=2,
        max_queue_size=0,
        client_quotas={
            "app-scoped-a": {"max_concurrent": 2},
            "app-scoped-b": {"max_concurrent": 2},
        },
    )
    ctrl = AdmissionController(cfg, account="openai-shared")
    a1 = ctrl.request_admission(client="app-scoped-a", model="gpt-4o")
    a2 = ctrl.request_admission(client="app-scoped-a", model="gpt-4o")
    assert a1.is_set() and a2.is_set()

    # App A hits its own limit of 2 even though physical ceiling (3) has 1 slot free.
    a3 = ctrl.request_admission(client="app-scoped-a", model="gpt-4o")
    assert a3 is None

    # App B can take the 3rd physical slot, retaining independent identity.
    b1 = ctrl.request_admission(client="app-scoped-b", model="gpt-4o")
    assert b1.is_set()

    # App B is now blocked by the shared physical provider-account ceiling of 3.
    b2 = ctrl.request_admission(client="app-scoped-b", model="gpt-4o")
    assert b2 is None

    ctrl.release(a1)
    ctrl.release(a2)
    ctrl.release(b1)


def test_r25_client_config_guidance_never_leaks_secrets():
    cfg = _make_config(key_mode="hybrid")
    g_scoped = build_client_config_guidance(cfg, environments=("anthropic",), providers=("anthropic",))
    assert g_scoped["access_workflow"] == "provider_scoped"
    assert g_scoped["base_url"] == "http://127.0.0.1:18769/anthropic/v1"
    assert g_scoped["authentication_requirements"]["upstream_secrets_exposed"] is False
    assert "locus_" not in str(g_scoped)


def test_r25_controlled_migration_plan_is_read_only_and_staged():
    cfg = _make_config(key_mode="hybrid", identity_mode="cooperative")
    plan = build_client_migration_plan(
        cfg,
        existing_keys=[{"name": "app-unified", "principal_id": "app-unified", "revoked": False}],
        observed_applications=["legacy-cli"],
        verified_evidence_by_principal={"app-unified": {"isolated_request_verified": True}},
    )
    assert plan["simultaneous_cutover_allowed"] is False
    assert len(plan["stages"]) == 6
    assert plan["stages"][0]["id"] == "stage_1_inventory"
    assert plan["stages"][5]["status"] == "pending"  # cooperative still active
    by_app = {a["principal_id"]: a for a in plan["applications"]}
    assert by_app["app-unified"]["ready_for_authenticated_cutover"] is True
    assert by_app["app-unified"]["migration_state"] == "ISOLATED_REQUEST_VERIFIED"
    assert by_app["legacy-cli"]["ready_for_authenticated_cutover"] is False
    assert "usable_non_expired_key" in by_app["legacy-cli"]["missing_prerequisites"]
