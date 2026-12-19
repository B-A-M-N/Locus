from gateway.runtime.operator_status import (
    build_control_status,
    editable_settings_status,
)


def test_editable_settings_status_is_allowlisted_and_marks_restart_fields(tmp_path):
    class Config:
        def __getattr__(self, name):
            return None

    config = Config()
    config.max_concurrent_global = 7
    config.provider_limits = {"opencodego": {"max_concurrent": 2}}
    config.log_file = str(tmp_path / "gateway.log")
    config.provider_api_key = "must-not-leak"

    projected = editable_settings_status(
        config, {"max_concurrent_global", "provider_api_key"})

    assert projected["settings"]["max_concurrent_global"] == 7
    assert projected["settings"]["provider_limits"] == {
        "opencodego": {"max_concurrent": 2}}
    assert "provider_api_key" not in projected["settings"]
    assert projected["setting_mutability"]["max_concurrent_global"] == (
        "restart_required")
    assert "provider_api_key" not in projected["setting_mutability"]
    assert projected["restart_required_settings"] == [
        "max_concurrent_global", "provider_api_key"]
    assert projected["request_log_source"] == {
        "configured": True, "path": str(tmp_path / "gateway.log")}


def test_control_status_composes_existing_read_models_without_config_secrets():
    import json
    from types import SimpleNamespace

    class Config:
        def __getattr__(self, _name):
            return None

    config = Config()
    config.provider_id = "freeinference"
    config.upstreams = {}
    config.generation = 7
    config.security_profile = "hardened"
    config.client_identity_mode = "authenticated"
    config.provider_api_key = "must-not-leak"
    config.log_file = ""
    config.batch_enabled = False
    config.batch_provider_profiles = {}

    class Controller:
        shared_provider_id = "freeinference"

        @staticmethod
        def get_status():
            return {"environment": "freeinference", "queued": 2}

    controller = Controller()
    controller.config = config

    generation = SimpleNamespace(
        generation=7, config=config, accounting_service=None,
        health_service=None, operational_views=None,
        transport_allow_connection_reuse=False,
        transport_connection_reuse_providers=(),
    )
    from gateway.runtime.publication_results import PublicationEffectResult
    serving_runtime = SimpleNamespace(
        generation=generation,
        publication_failure=("route_set_synchronization",),
        publication_effects=(PublicationEffectResult(
            "route_set_synchronization", "failed", "readback_mismatch"),),
    )
    status = build_control_status(
        {"environment": "freeinference", "queued": 2},
        active_config=config,
        active_generation=generation,
        application=SimpleNamespace(runtime=serving_runtime),
        admission_controllers={"freeinference": controller},
        server=None,
        batch_service=None,
        restart_required_fields={"port"},
        health_service=None,
        operational_views=None,
        log_degraded=False,
        deployment_receipt={},
        runtime=serving_runtime,
    )

    assert status["generation"] == 7
    assert status["provider_ids"] == ["freeinference"]
    assert status["environments"]["freeinference"]["queued"] == 2
    assert "provider_api_key" not in status["settings"]
    assert "must-not-leak" not in json.dumps(status)
    assert status["runtime_publication"] == {
        "generation": 7,
        "ready": False,
        "failed_effects": ["route_set_synchronization"],
        "effects": [{
            "effect": "route_set_synchronization",
            "status": "failed",
            "failure_code": "readback_mismatch",
        }],
    }


def test_credential_status_projection_is_bounded_and_secret_free():
    import json

    from gateway.runtime.operator_status import credential_status_projection

    rows = [{
        "credential_id": "c" * 100, "provider": "opencode_go",
        "account": "primary", "version": True, "status": "surprise",
        "created_at": True, "expires_at": float("inf"),
        "expired_now": "yes", "fingerprint": "not-a-fingerprint",
        "inflight": -1, "secret_ref": "private-ref",
    }] + [{"credential_id": f"cred-{index}", "status": "active"}
         for index in range(128)]
    projected = credential_status_projection({"credentials": rows})

    assert projected["available"] is True
    assert projected["total"] == 129
    assert projected["truncated"] is True
    assert len(projected["credentials"]) == 128
    first = projected["credentials"][0]
    assert first == {
        "credential_id": "c" * 96, "provider": "opencode_go",
        "account": "primary", "version": None, "status": "unknown",
        "created_at": None, "expires_at": None, "expired_now": None,
        "fingerprint": None, "inflight": None,
    }
    assert "private-ref" not in json.dumps(projected)


def test_credential_status_projection_rejects_unavailable_shape():
    import pytest

    from gateway.runtime.operator_status import credential_status_projection

    with pytest.raises(ValueError, match="managed credential status is unavailable"):
        credential_status_projection({"credentials": None})
