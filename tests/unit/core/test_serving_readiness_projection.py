"""Pure composition tests for the final serving-readiness decision."""
from gateway.runtime.serving_readiness import project_serving_readiness
from gateway.runtime.publication_results import PublicationEffectResult


def _readiness(*, ready=False, status="unknown", admission="ready"):
    return {
        "ready": ready,
        "status": status,
        "admission": {"state": admission},
        "degraded_reasons": [],
    }


def _credential_health(*, blocks=False):
    return {"section": {"available": True, "degraded": blocks},
            "blocks_ready": blocks}


def test_unconfigured_provider_views_do_not_turn_unknown_into_503():
    readiness = _readiness()
    payload, status = project_serving_readiness(
        readiness, credential_health=_credential_health(),
        runtime_generation=7, publication_failure=(),
        go_authority={"blocking": False, "reasons": []},
        provider_views_configured=False)

    assert status == 200
    assert payload["ready"] is False
    assert payload["status"] == "unknown"
    assert payload["runtime_publication"] == {
        "generation": 7, "ready": True, "failed_effects": [],
        "effects": []}
    assert payload["degraded_reasons"] == ["provider_readiness_not_configured"]
    assert readiness["degraded_reasons"] == []


def test_genuine_serving_failure_blocks_even_without_provider_views():
    payload, status = project_serving_readiness(
        _readiness(), credential_health=_credential_health(),
        runtime_generation=7, publication_failure=(),
        go_authority={"blocking": True,
                      "reasons": ["go_authority_unavailable"]},
        provider_views_configured=False)

    assert status == 503
    assert payload["ready"] is False
    assert payload["status"] == "unready"
    assert payload["degraded_reasons"] == ["go_authority_unavailable"]


def test_configured_unhealthy_provider_views_remain_503():
    payload, status = project_serving_readiness(
        _readiness(ready=False, status="unready", admission="ready"),
        credential_health=_credential_health(), runtime_generation=7,
        publication_failure=(), go_authority={"blocking": False},
        provider_views_configured=True)

    assert status == 503
    assert payload["status"] == "unready"


def test_publication_failure_withdraws_readiness_without_provider_views():
    payload, status = project_serving_readiness(
        _readiness(), credential_health=_credential_health(),
        runtime_generation=7, publication_failure=("registry",),
        go_authority={"blocking": False},
        provider_views_configured=False)

    assert status == 503
    assert payload["runtime_publication"]["ready"] is False
    assert payload["degraded_reasons"] == ["runtime_publication_incomplete"]


def test_publication_status_projects_bounded_typed_effect_outcomes():
    effects = (
        PublicationEffectResult("go_policy_publication", "applied"),
        PublicationEffectResult(
            "route_set_synchronization", "failed", "readback_mismatch"),
    )
    payload, status = project_serving_readiness(
        _readiness(), credential_health=_credential_health(),
        runtime_generation=7,
        publication_failure=("route_set_synchronization",),
        publication_effects=effects,
        go_authority={"blocking": False},
        provider_views_configured=True)

    assert status == 503
    assert payload["runtime_publication"]["effects"] == [
        {"effect": "go_policy_publication", "status": "applied",
         "failure_code": None},
        {"effect": "route_set_synchronization", "status": "failed",
         "failure_code": "readback_mismatch"},
    ]


def test_credential_persistence_block_withdraws_readiness_without_provider_views():
    payload, status = project_serving_readiness(
        _readiness(), credential_health=_credential_health(blocks=True),
        runtime_generation=7, publication_failure=(),
        go_authority={"blocking": False},
        provider_views_configured=False)

    assert status == 503
    assert payload["credential_health_persistence"]["degraded"] is True
    assert payload["degraded_reasons"] == [
        "credential_health_persistence_degraded"]
