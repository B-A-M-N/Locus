import json

import pytest

from gateway.dashboard_credential_controller import (
    DashboardCredentialController,
)


def test_credentials_status_adds_schema_version_to_gateway_payload():
    calls = []
    controller = DashboardCredentialController(
        proxy=lambda *args: calls.append(args) or (200, b'{"available":true}'),
        audit=lambda *_args, **_kwargs: None,
        actor="operator")

    status, body = controller.get()

    assert status == 200
    assert json.loads(body) == {"available": True, "schema_version": 1}
    assert calls == [("GET", "/__locus_gateway_credentials")]


@pytest.mark.parametrize("outcome", ["verified", "failed"])
def test_reconcile_proxies_and_audits_gateway_outcome(outcome):
    calls = []
    audits = []
    body = json.dumps({"reconciled": True}).encode()
    controller = DashboardCredentialController(
        proxy=lambda *args: calls.append(args) or (204, body),
        audit=lambda *args, **kwargs: audits.append((args, kwargs)),
        actor="admin")

    response = controller.reconcile({
        "operation_id": "rotation-op-1", "outcome": outcome})

    assert response.status == 204
    assert response.body == body
    assert calls == [(
        "POST", "/__locus_gateway_credentials/reconcile",
        json.dumps({"operation_id": "rotation-op-1", "outcome": outcome},
                   separators=(",", ":")).encode())]
    assert audits == [(("credential_revocation_reconciliation",), {
        "actor": "admin", "outcome": "success",
        "target": "rotation-op-1"})]


@pytest.mark.parametrize("data", [
    {},
    {"operation_id": "x", "outcome": "unknown"},
    {"operation_id": "x", "outcome": "verified", "extra": 1},
    {"operation_id": 4, "outcome": "failed"},
])
def test_reconcile_rejects_invalid_payload_before_proxy_or_audit(data):
    controller = DashboardCredentialController(
        proxy=lambda *_args: pytest.fail("invalid request reached gateway"),
        audit=lambda *_args, **_kwargs: pytest.fail("invalid request audited"),
        actor="admin")

    with pytest.raises(ValueError, match="invalid provider revocation reconciliation"):
        controller.reconcile(data)
