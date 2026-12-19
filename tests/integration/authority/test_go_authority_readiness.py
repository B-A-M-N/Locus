"""C-5: Go-authoritative serving readiness.

In Go mode the sidecar is the physical admission authority. Serving
readiness must verify the SELECTED sidecar — reachability, installed
policy correspondence with the active runtime generation, recovery
state and drain — as a genuine serving gate, structurally distinct
from OPT-IN provider health. An unavailable authority withdraws
readiness (503) even when provider views are unconfigured; an
unhealthy provider never implies the authority is down.

Proved without a live gateway or provider traffic: section unit tests
against stub runtime/sidecar state, plus endpoint tests through the
real ``_handle_readiness`` handler path.
"""

import io
import json
from types import MappingProxyType, SimpleNamespace

from gateway.observability.health import go_authority_readiness
from gateway.runtime.capacity_authority import (
    configured_default_mode,
    go_authority_recovery_report,
    go_authority_snapshot,
)
from gateway.runtime.handler_control import GatewayControlMixin


def _live(**overrides):
    detail = {
        "authority_instance_id": "auth-1", "authority_epoch": 5,
        "policy_revision": 12, "policy_fingerprint": "fp-12",
        "recovery_pending": False, "draining": False,
        "retained": 0, "uncertain": 0,
    }
    detail.update(overrides)
    return SimpleNamespace(detail=dict(detail))


def _sidecar(detail=None, error=None, **overrides):
    merged = dict(detail or {})
    merged.update(overrides)

    class _Client:
        def snapshot(self):
            if error is not None:
                raise error
            return _live(**merged)
    return _Client()


def _runtime(revision=12, fingerprint="fp-12", epoch=5, generation=7):
    return SimpleNamespace(
        generation=SimpleNamespace(generation=generation),
        publication_failure=(),
        _go_policy_receipt={"runtime_generation": generation,
                            "policy_revision": revision,
                            "fingerprint": fingerprint, "dropped": 0,
                            "authority_epoch": epoch})


def _section(monkeypatch, runtime, mode="go", client=None):
    monkeypatch.setenv("LOCUS_CAPACITY_MODE", mode)
    # The runtime OWNS the authority client: the reader reads the
    # runtime's client, so the test attaches the client to the runtime
    # instead of patching a process-global lookup.
    if client is not None:
        runtime.go_capacity_client = client
    else:
        class _Boom:
            def snapshot(self):
                raise AssertionError("sidecar must not be contacted")
        runtime.go_capacity_client = _Boom()
    # The observability package does not import the runtime: the runtime
    # owns the authority client and hands the readers in.
    return go_authority_readiness(
        runtime,
        capacity_mode_fn=configured_default_mode,
        authority_snapshot_fn=go_authority_snapshot,
        authority_recovery_fn=go_authority_recovery_report,
    )


def test_python_mode_is_not_a_go_gate(monkeypatch):
    section = _section(monkeypatch, _runtime(), mode="python")
    assert section["serving"] is False
    assert section["blocking"] is False
    assert section["reasons"] == []


def test_go_matching_authority_is_serving(monkeypatch):
    section = _section(monkeypatch, _runtime(), client=_sidecar())
    assert section["serving"] is True
    assert section["available"] is True
    assert section["blocking"] is False
    assert section["reasons"] == []
    assert section["authority_instance_id"] == "auth-1"
    assert section["policy_revision"] == 12
    assert section["generation"] == 7


def test_go_epoch_drift_is_visible_but_not_an_outage(monkeypatch):
    # Same enforced policy, restarted sidecar identity: degraded, serving.
    section = _section(monkeypatch, _runtime(epoch=5),
                       client=_sidecar(authority_epoch=6))
    assert section["blocking"] is False
    assert section["reasons"] == ["go_authority_epoch_changed"]


def test_go_unpublished_policy_blocks(monkeypatch):
    runtime = _runtime()
    runtime._go_policy_receipt = None
    section = _section(monkeypatch, runtime, client=_sidecar())
    assert section["blocking"] is True
    assert section["reasons"] == ["go_policy_unpublished"]


def test_go_policy_mismatch_blocks(monkeypatch):
    section = _section(monkeypatch, _runtime(),
                       client=_sidecar(policy_revision=11,
                                       policy_fingerprint="fp-11"))
    assert section["blocking"] is True
    assert section["reasons"] == ["go_policy_mismatch"]


def test_go_unavailable_authority_blocks_with_code(monkeypatch):
    from gateway.runtime.capacity_authority import CapacityAuthorityError
    section = _section(
        monkeypatch, _runtime(),
        client=_sidecar(error=CapacityAuthorityError(
            "socket_down", "no sidecar")))
    assert section["available"] is False
    assert section["blocking"] is True
    assert section["reasons"] == ["go_authority_unavailable"]
    assert section["unavailable_code"] == "socket_down"


def test_go_recovery_pending_blocks_with_counts(monkeypatch):
    section = _section(monkeypatch, _runtime(),
                       client=_sidecar(recovery_pending=True,
                                       retained=2, uncertain=1))
    assert section["blocking"] is True
    assert section["reasons"] == ["go_authority_recovery_pending"]
    assert section["retained"] == 2
    assert section["uncertain"] == 1


def test_go_draining_blocks(monkeypatch):
    section = _section(monkeypatch, _runtime(),
                       client=_sidecar(draining=True))
    assert section["blocking"] is True
    assert section["reasons"] == ["go_authority_draining"]


def test_go_bogus_mode_fails_closed(monkeypatch):
    monkeypatch.setenv("LOCUS_CAPACITY_MODE", "bogus")
    section = go_authority_readiness(_runtime())
    assert section["blocking"] is True
    assert section["reasons"] == ["go_authority_mode_unknown"]


class _ServingController:
    def get_status(self):
        return {"draining": False, "shutting_down": False,
                "active_upstream": 0, "queued": 0}


class _EndpointHandler(GatewayControlMixin):
    def __init__(self, *, runtime):
        self.health_service = None  # views unconfigured
        self.admission_controllers = MappingProxyType(
            {"staging": _ServingController()})
        self.runtime = runtime
        self.server = SimpleNamespace(
            application=SimpleNamespace(runtime=runtime))
        self.wfile = io.BytesIO()
        self.status = None

    def send_response(self, status):
        self.status = status

    def send_header(self, *_args):
        pass

    def end_headers(self):
        pass

    def payload(self):
        return json.loads(self.wfile.getvalue())


def _get(monkeypatch, runtime, client):
    monkeypatch.setenv("LOCUS_CAPACITY_MODE", "go")
    # the runtime owns the client (no process-global lookup to patch)
    runtime.go_capacity_client = client
    handler = _EndpointHandler(runtime=runtime)
    handler._handle_readiness()
    return handler.status, handler.payload()


def test_endpoint_go_healthy_is_serving(monkeypatch):
    code, payload = _get(monkeypatch, _runtime(), _sidecar())
    assert code == 200
    assert payload["go_authority"]["blocking"] is False
    # Provider views are unconfigured, but the genuine gates are clean:
    # not an outage (pre-existing not-configured semantics preserved).
    assert "provider_readiness_not_configured" in payload.get(
        "degraded_reasons", [])


def test_endpoint_go_unavailable_is_503_without_views(monkeypatch):
    from gateway.runtime.capacity_authority import CapacityAuthorityError
    code, payload = _get(
        monkeypatch, _runtime(),
        _sidecar(error=CapacityAuthorityError("socket_down", "gone")))
    assert code == 503
    assert payload["ready"] is False
    assert payload["status"] == "unready"
    assert "go_authority_unavailable" in payload["degraded_reasons"]
    # Structurally distinct from provider health: the authority section
    # names the outage; no provider failure is implied.
    assert payload["go_authority"]["available"] is False
    assert payload["go_authority"]["unavailable_code"] == "socket_down"


def test_endpoint_go_mismatch_is_503_without_views(monkeypatch):
    code, payload = _get(
        monkeypatch, _runtime(),
        _sidecar(policy_revision=9, policy_fingerprint="fp-9"))
    assert code == 503
    assert "go_policy_mismatch" in payload["degraded_reasons"]


def test_endpoint_go_recovery_is_503_without_views(monkeypatch):
    code, payload = _get(
        monkeypatch, _runtime(),
        _sidecar(recovery_pending=True, retained=1))
    assert code == 503
    assert "go_authority_recovery_pending" in payload["degraded_reasons"]
    assert payload["go_authority"]["retained"] == 1


def test_endpoint_python_mode_unchanged(monkeypatch):
    monkeypatch.delenv("LOCUS_CAPACITY_MODE", raising=False)
    handler = _EndpointHandler(runtime=_runtime())
    handler._handle_readiness()
    payload = handler.payload()
    assert handler.status == 200
    assert payload["go_authority"]["serving"] is False
    assert payload["go_authority"]["blocking"] is False
