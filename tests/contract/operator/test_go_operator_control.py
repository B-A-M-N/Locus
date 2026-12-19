"""Gateway-brokered Go operator mutations (C-3a) + target-override fan-out (C-3b).

The gateway exposes its serving authority identity in authenticated
status and fans drain mutations out to the sidecar when Go is
authoritative. Proved against a real authenticated control socket
wired to stub handler state:

* status names mode + installed policy receipt + live sidecar state;
* an unreachable sidecar is reported unavailable, never fatal;
* drain in Go mode reaches the sidecar and returns its exact receipt;
* a sidecar fault keeps the response partial (fail-closed);
* python mode never resolves a sidecar client.

C-3b: capacity override/clear translate to sidecar TargetCaps policy
transactions (prepare/CAS/readback) while Python validation, audit,
and display bookkeeping still run first:

* override publishes the canonical target key with the validated limit;
* sidecar failure rolls the Python entry back (never half-applied);
* clear publishes the pruned policy (sidecar first, Python after);
* TTL expiry is swept promptly through the same transaction path;
* reload install layers unexpired record entries over the config snapshot.
"""

import json
import os
import socket
import threading
import time

import pytest

from gateway.runtime import operator_control


TOKEN = "opaque-test-token"

TARGET_COLON = "openai:test-acct:staging:test-model:v1"
TARGET_TI1 = 'ti1.["openai","test-acct","staging","test-model","v1"]'


def _test_config():
    from types import SimpleNamespace
    return SimpleNamespace(
        max_concurrent_global=8, foreground_reserve=1,
        max_concurrent_per_model=4, max_concurrent_per_credential=5,
        max_concurrent_per_client=6, provider_limits={},
        max_queue_size=16, max_queued_per_client=4,
        max_concurrent_background=None)


class _FakeController:
    def __init__(self):
        self.draining = False
        self.overrides = {}

    def set_draining(self, enabled):
        self.draining = bool(enabled)
        return self.draining

    def _prune(self):
        now = time.time()
        for key in list(self.overrides):
            if self.overrides[key].get("expires_at", 0.0) <= now:
                self.overrides.pop(key, None)

    def set_target_capacity_override(self, target_key, model, limit,
                                     ttl_seconds, reason=""):
        target_key = str(target_key or "").strip()
        duration = float(ttl_seconds)
        requested = int(limit)
        if not (duration > 0):
            raise ValueError("ttl_seconds must be greater than zero")
        if requested < 1:
            raise ValueError("limit must be positive")
        if not str(reason or "").strip():
            raise ValueError("reason is required")
        now = time.time()
        self.overrides[target_key] = {
            "model_key": str(model or ""), "limit": requested,
            "issued_at": now, "expires_at": now + duration,
            "reason": str(reason or "")[:256],
        }
        return {"target_key": target_key, "model": str(model or ""),
                "limit": requested, "expires_in_seconds": duration,
                "reason": str(reason or "")[:256]}

    def clear_target_capacity_override(self, target_key, reason=""):
        removed = self.overrides.pop(str(target_key or "").strip(), None)
        return {"cleared": removed is not None,
                "target_key": str(target_key or "").strip()}

    def target_capacity_override_snapshot(self, target_key):
        # Mirror of the real controller's read: a COPY of the stored
        # entry, or None; an expired entry is not restorable.
        override = self.overrides.get(str(target_key or "").strip())
        if override is None or override.get("expires_at", 0.0) <= time.time():
            return None
        return dict(override)

    def restore_target_capacity_override(self, target_key, entry):
        # Mirror of the real controller's rollback step: reinstate the
        # previous entry verbatim, including its original expiry.
        target_key = str(target_key or "").strip()
        restored = dict(entry or {})
        if not target_key or restored.get("expires_at", 0.0) <= time.time():
            return {"restored": False, "target_key": target_key}
        self.overrides[target_key] = restored
        return {"restored": True, "target_key": target_key}

    def get_status(self):
        self._prune()
        return {"draining": self.draining, "shutting_down": False,
                "health_state": "ok", "availability_state": "open",
                "active_upstream": 1, "queued": 0,
                "capacity_mutation_authority": "local",
                "adaptive_frozen": False, "model_capacity": {},
                "target_capacity_overrides": [
                    {"target_key": key, "limit": value["limit"],
                     "remaining_seconds": value["expires_at"] - time.time()}
                    for key, value in self.overrides.items()],
                "capacity_operator_audit": []}

    def capacity_inspection(self):
        """The controller's own read-only capacity facts."""
        return {
            "provider_id": "openai", "account_id": "test-acct",
            "environment": "staging", "endpoint": "v1",
            "adaptive": {"mode": "shadow", "frozen": False,
                         "mutation_authority": "none_shadow"},
            "targets": [{
                "target_key": TARGET_COLON, "scope": "test-model",
                "provider_id": "openai", "account_id": "test-acct",
                "environment": "staging", "endpoint": "v1",
                "model": "test-model", "configured_limit": 4,
                "configured_source": "model_ceiling", "model_ceiling": 4,
                "provider_ceiling": None, "gateway_ceiling": 8,
                "learned_limit": None, "effective_limit": 4,
                "active": 1, "queued": 0, "adjustment_reason": "",
                "recovery_state": "ready", "recovery_reason": "",
                "operator_override_limit": None,
                "operator_override_reason": "", "experiment": None,
            }],
        }


def _send(path, payload):
    client = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    client.settimeout(5.0)
    try:
        client.connect(path)
        client.sendall(json.dumps(payload).encode() + b"\n")
        chunks = bytearray()
        while True:
            block = client.recv(4096)
            if not block:
                break
            chunks.extend(block)
        return json.loads(bytes(chunks).decode())
    finally:
        client.close()


class _Sidecar:
    """Go client double: scripted SetDrain + stateful policy publish.

    Every successful ``publish_snapshot_policy`` CAS-activates a new
    revision (receipt and readback stay consistent, as a real sidecar
    would report after activation) and records the published snapshot,
    so tests prove the exact enforced TargetCaps per revision.
    """

    def __init__(self, detail=None, error=None, publish_error=None):
        self.drain_calls = []
        self.snapshots = []
        self._revision = 12
        self._detail = dict(detail if detail is not None else {
            "authority_instance_id": "auth-9", "authority_epoch": 6,
            "policy_revision": 12, "policy_fingerprint": "fp-12",
            "recovery_pending": False, "draining": False,
            "active": 0, "queued": 0,
            "retained": 0, "uncertain": 0})
        self._error = error
        self._publish_error = publish_error

    def set_drain(self, draining):
        self.drain_calls.append(bool(draining))
        if self._error is not None:
            raise self._error
        self._detail["draining"] = bool(draining)
        return {"draining": bool(draining)}

    def publish_snapshot_policy(self, snapshot):
        self.snapshots.append(dict(snapshot))
        if self._publish_error is not None:
            raise self._publish_error
        self._revision += 1
        fingerprint = "fp-%d" % self._revision
        self._detail["policy_revision"] = self._revision
        self._detail["policy_fingerprint"] = fingerprint
        return {"policy_revision": self._revision,
                "fingerprint": fingerprint, "dropped": 0}

    def snapshot(self):
        from types import SimpleNamespace
        if self._error is not None and not self.drain_calls:
            raise self._error
        return SimpleNamespace(detail=dict(self._detail))

    def capacity(self):
        """The authority's capacity view, as the sidecar reports it."""
        return {
            "installed_target_caps": {TARGET_COLON: 5},
            "installed_provider_caps": {"openai": 3},
            "installed_model_caps": {}, "installed_account_caps": {},
            "default_provider_cap": 0, "default_model_cap": 0,
            "gateway_capacity": 8,
            "policy_revision": self._revision,
            "authority_instance_id": "auth-9",
        }


def _attach(runtime, sidecar):
    """Give the runtime the authority client it serves with.

    The control plane receives the client from the runtime; there is no
    process-global lookup to patch any more.
    """
    runtime.go_capacity_client = sidecar
    runtime.go_operator_client = sidecar
    return sidecar


class _FakeAudit:
    def __init__(self):
        self.events = []

    def record(self, event, **kwargs):
        self.events.append((event, kwargs))
        return True


@pytest.fixture()
def gateway(tmp_path, monkeypatch):
    from types import SimpleNamespace
    sock = str(tmp_path / "control.sock")
    monkeypatch.setenv("LOCUS_CONTROL_SOCKET", sock)
    monkeypatch.setenv("LOCUS_STATUS_API_KEY", TOKEN)
    # These control-plane tests exercise the explicit one-identity fake
    # authority topology; production split-identity tests set split_identity.
    monkeypatch.setenv("LOCUS_OPERATOR_IDENTITY_MODE", "single_identity")
    controller = _FakeController()
    audit = _FakeAudit()
    runtime = SimpleNamespace(
        generation=SimpleNamespace(generation=7, config=_test_config(),
                                   controllers={"staging": controller}),
        audit_log=audit,
        _go_policy_receipt={"runtime_generation": 7, "policy_revision": 12,
                            "fingerprint": "fp-12", "dropped": 1,
                            "authority_epoch": 6},
        _go_target_overrides=None)
    server = SimpleNamespace(application=SimpleNamespace(runtime=runtime))
    handler = SimpleNamespace(
        _runtime_publication_lock=threading.RLock(),
        admission_controllers={"staging": controller},
        runtime=runtime, config=None,
        server=server,
        operational_audit_log=audit,
        deployment_receipt={"release_id": "test"})
    control = operator_control.start_operator_control(
        SimpleNamespace(status_api_key=TOKEN), handler, server,
        stop_receipt=lambda *a: {})
    try:
        yield sock, controller, runtime, handler
    finally:
        try:
            control.stop()
        except Exception:
            pass


def _status(sock, arguments=None):
    reply = _send(sock, {"token": TOKEN, "command": "status",
                         "arguments": arguments or {}})
    assert reply.get("ok") is True, reply
    return reply


def test_status_names_python_authority(gateway, monkeypatch):
    sock, _, _, _ = gateway
    monkeypatch.delenv("LOCUS_CAPACITY_MODE", raising=False)
    section = _status(sock)["capacity_authority"]
    assert section["mode"] == "python"
    assert section["runtime_generation"] == 7
    assert section["go"] is None


def test_authenticated_status_exposes_sanitized_shadow_counters(
        gateway, monkeypatch):
    import gateway.runtime.concurrency_mirror as concurrency_mirror

    sock, _controller, runtime, _handler = gateway
    runtime.generation.capacity_mode = "shadow"

    class MirrorStatus:
        enabled = True
        believed_epoch = 2
        believed_policy_revision = 8
        def parity_summary(self):
            return {
                "observed": 4, "matched": 3, "mismatched": 0,
                "unverified": 1, "policy_skew": 0,
                "state_incomparable": 1, "dropped_records": 2,
            }

    monkeypatch.setattr(concurrency_mirror, "_mirror_singleton", MirrorStatus())
    status = _status(sock)
    projection = status["shadow_comparison"]
    assert projection == {
        "execution_authority": "python",
        "shadow_enabled": True,
        "authority_epoch": 2,
        "authority_policy_revision": 8,
        "counter_snapshot": None,
        "qualification_window": None,
        "preview_integration_ready": False,
        "decision_parity_ready": False,
        "qualification_ready": False,
        "comparison": {
            "preview_responses": 0, "transport_failures": 0,
            "protocol_failures": 0, "comparable": 0,
            "observed": 4, "matched": 3, "mismatched": 0,
            "unverified": 1, "policy_skew": 0,
            "state_incomparable": 1, "observations_dropped": 0,
            "diagnostic_records_evicted": 2, "dropped_records": 2,
        },
    }
    assert status["capacity_authority"]["mode"] == "shadow"


def test_authenticated_status_computes_shadow_window_from_supplied_baseline(
        gateway, monkeypatch):
    import gateway.runtime.concurrency_mirror as concurrency_mirror

    sock, _controller, runtime, _handler = gateway
    runtime.generation.capacity_mode = "shadow"
    baseline = {"fixture": "caller-supplied"}

    class MirrorStatus:
        enabled = True
        believed_epoch = 2
        believed_policy_revision = 8
        seen = None

        def parity_summary(self):
            return {"observed": 1, "preview_responses": 1,
                    "transport_failures": 0, "protocol_failures": 0,
                    "comparable": 0, "state_incomparable": 1}

        def counter_snapshot(self):
            return {"mirror_instance_id": "fixture", "counters": {}}

        def qualification_window(self, value):
            self.seen = value
            return {"valid": True, "preview_integration_ready": True,
                    "decision_parity_ready": False}

    mirror = MirrorStatus()
    monkeypatch.setattr(concurrency_mirror, "_mirror_singleton", mirror)
    status = _status(sock, {
        "shadow_qualification_baseline": baseline,
    })
    projection = status["shadow_comparison"]
    assert mirror.seen == baseline
    assert projection["preview_integration_ready"] is True
    assert projection["decision_parity_ready"] is False
    assert projection["qualification_ready"] is False


def test_status_uses_installed_capacity_mode_not_process_environment(
        gateway, monkeypatch):
    from types import SimpleNamespace

    sock, _controller, runtime, handler = gateway
    runtime.generation.capacity_mode = "python"
    handler.admission_controllers = {"stale": object()}
    # The control socket receives the handler class. Its server application
    # is the runtime authority; a stale handler mirror must not win.
    handler.runtime = SimpleNamespace(generation=SimpleNamespace(
        generation=6, config=_test_config(), capacity_mode="go"))
    monkeypatch.setenv("LOCUS_CAPACITY_MODE", "go")

    section = _status(sock)["capacity_authority"]

    assert section["mode"] == "python"
    assert section["runtime_generation"] == 7
    assert section["go"] is None
    status = _status(sock)
    assert set(status["controllers"]) == {"staging"}


def test_capacity_authority_status_reads_overrides_from_serving_runtime(
        gateway):
    from types import SimpleNamespace

    _sock, _controller, runtime, handler = gateway
    runtime.generation.capacity_mode = "go"
    runtime.go_capacity_client = _Sidecar()
    runtime._go_policy_receipt = {
        "runtime_generation": 7, "policy_revision": 23,
        "fingerprint": "active-fingerprint", "authority_epoch": 9,
    }
    runtime._go_target_overrides = {
        "active-target": {
            "limit": 2, "target_key": "active-target", "model": "m",
            "reason": "active", "expires_at": time.time() + 60,
        }}
    handler.runtime = SimpleNamespace(
        generation=SimpleNamespace(generation=6, capacity_mode="python"),
        _go_policy_receipt={"runtime_generation": 6, "policy_revision": 6},
        go_capacity_client=SimpleNamespace(
            snapshot=lambda: (_ for _ in ()).throw(
                AssertionError("stale handler authority client was used"))),
        _go_target_overrides={"stale-target": {
            "limit": 9, "target_key": "stale-target", "model": "m",
            "reason": "stale", "expires_at": time.time() + 60,
        }})

    section = operator_control.capacity_authority_section(
        handler, 7, serving_runtime=runtime)

    assert section["mode"] == "go"
    assert section["go"]["receipt"]["policy_revision"] == 23
    assert section["go"]["live"]["authority_instance_id"] == "auth-9"
    assert set(section["go"]["target_overrides"]) == {"active-target"}


def test_attached_application_without_runtime_ignores_stale_handler_state(
        gateway):
    from types import SimpleNamespace

    sock, _controller, _runtime, handler = gateway
    reads = []
    stale_runtime = SimpleNamespace(
        generation=SimpleNamespace(
            generation=6, config=_test_config(), capacity_mode="go",
            controllers={"stale": _FakeController()}),
        _go_policy_receipt={"runtime_generation": 6, "policy_revision": 5},
        _go_target_overrides={"stale-target": {
            "limit": 9, "target_key": "stale-target", "model": "m",
            "reason": "stale", "expires_at": time.time() + 60,
        }},
        go_capacity_client=SimpleNamespace(snapshot=lambda: reads.append(True)),
    )
    handler.server.application.runtime = None
    handler.runtime = stale_runtime
    handler.config = _test_config()
    handler.admission_controllers = {
        "stale": stale_runtime.generation.controllers["stale"]}

    status = _status(sock)

    assert status["controllers"] == {}
    assert status["capacity_authority"] == {
        "mode": "unknown", "runtime_generation": None, "go": None}
    assert status["security"]["client_identity_mode"] == "unknown"
    assert operator_control._go_override_display(handler) == {}
    assert reads == []


def test_capacity_audit_does_not_read_handler_runtime_without_app_runtime():
    from types import SimpleNamespace

    class Handler:
        @property
        def runtime(self):
            raise AssertionError("stale handler runtime was read")

        @property
        def operational_audit_log(self):
            raise AssertionError("handler audit mirror was read")

    assert operator_control._durable_capacity_audit(
        Handler(), SimpleNamespace(runtime=None),
        "all_routes", {"generation": 7},
        phase="intent") is False


def test_capacity_audit_keeps_direct_fixture_fallback():
    from types import SimpleNamespace

    audit = _FakeAudit()
    handler = SimpleNamespace(runtime=None, operational_audit_log=audit)

    assert operator_control._durable_capacity_audit(
        handler, None, "all_routes", {"generation": 7},
        phase="intent") is True
    assert [event for event, _ in audit.events] == [
        "capacity.operator_intent"]


def test_operator_status_does_not_fall_back_for_empty_generation_controllers(
        gateway, monkeypatch):
    sock, _controller, runtime, handler = gateway
    runtime.generation.controllers = None
    handler.admission_controllers = {"stale": _FakeController()}
    monkeypatch.delenv("LOCUS_CAPACITY_MODE", raising=False)

    status = _status(sock)

    assert status["controllers"] == {}


def test_status_names_go_receipt_and_live(gateway, monkeypatch):
    sock, _, runtime, _ = gateway
    monkeypatch.setenv("LOCUS_CAPACITY_MODE", "go")
    sidecar = _Sidecar()
    _attach(runtime, sidecar)
    section = _status(sock)["capacity_authority"]
    assert section["mode"] == "go"
    assert section["go"]["receipt"]["policy_revision"] == 12
    assert section["go"]["live"]["authority_instance_id"] == "auth-9"
    assert section["go"]["live"]["policy_revision"] == 12
    assert section["go"]["live"]["draining"] is False
    assert section["go"]["live"]["active"] == 0
    assert section["go"]["live"]["queued"] == 0


def test_status_go_unavailable_is_not_fatal(gateway, monkeypatch):
    sock, _, runtime, _ = gateway
    monkeypatch.setenv("LOCUS_CAPACITY_MODE", "go")

    class _Down:
        def snapshot(self):
            from gateway.runtime.capacity_authority import (
                CapacityAuthorityError,
            )
            raise CapacityAuthorityError("socket_down", "no sidecar")

    _attach(runtime, _Down())
    section = _status(sock)["capacity_authority"]
    assert section["mode"] == "go"
    assert section["go"]["live"]["unavailable"] == "socket_down"
    assert section["go"]["receipt"]["policy_revision"] == 12


def test_drain_fans_out_to_sidecar_with_receipt(gateway, monkeypatch):
    from gateway import admission as admission_mod
    sock, controller, runtime, _ = gateway
    monkeypatch.setenv("LOCUS_CAPACITY_MODE", "go")
    sidecar = _Sidecar()
    _attach(runtime, sidecar)
    was_global = admission_mod.is_gateway_draining()
    try:
        reply = _send(sock, {"token": TOKEN, "command": "drain",
                             "arguments": {}})
        assert reply.get("ok") is True, reply
        assert reply.get("partial_success") is False, reply
        go = reply.get("go_authority")
        assert go["accepted"] is True, go
        assert go["draining"] is True, go
        assert go["authority_instance_id"] == "auth-9", go
        assert go["policy_revision"] == 12, go
        assert sidecar.drain_calls == [True]
        assert controller.draining is True
    finally:
        try:
            admission_mod.set_gateway_draining(was_global)
        except Exception:
            pass


def test_drain_uses_serving_generation_controllers_not_handler_mirror(
        gateway, monkeypatch):
    from gateway import admission as admission_mod
    sock, active_controller, runtime, handler = gateway
    stale_controller = _FakeController()
    handler.admission_controllers = {"stale": stale_controller}
    runtime.generation.controllers = {"active": active_controller}
    was_global = admission_mod.is_gateway_draining()
    try:
        reply = _send(sock, {"token": TOKEN, "command": "drain",
                             "arguments": {}})
        assert reply.get("ok") is True, reply
        assert reply["partial_success"] is False, reply
        assert set(reply["controllers"]) == {"active"}, reply
        assert active_controller.draining is True
        assert stale_controller.draining is False
    finally:
        try:
            admission_mod.set_gateway_draining(was_global)
        except Exception:
            pass


def test_drain_sidecar_fault_stays_partial(gateway, monkeypatch):
    from gateway import admission as admission_mod
    from gateway.runtime.capacity_authority import CapacityAuthorityError
    sock, _, runtime, _ = gateway
    monkeypatch.setenv("LOCUS_CAPACITY_MODE", "go")
    _attach(runtime, _Sidecar(
        error=CapacityAuthorityError("socket_down", "no sidecar")))
    was_global = admission_mod.is_gateway_draining()
    try:
        reply = _send(sock, {"token": TOKEN, "command": "drain",
                             "arguments": {}})
        assert reply.get("ok") is True, reply
        assert reply.get("partial_success") is True, reply
        assert reply["go_authority"]["error"] == "socket_down", reply
    finally:
        try:
            admission_mod.set_gateway_draining(was_global)
        except Exception:
            pass


def test_python_drain_never_resolves_sidecar(gateway, monkeypatch):
    from gateway import admission as admission_mod
    sock, _, runtime, _ = gateway
    monkeypatch.delenv("LOCUS_CAPACITY_MODE", raising=False)

    class _Boom:
        def snapshot(self):
            raise AssertionError("python mode must not resolve a sidecar")

    _attach(runtime, _Boom())
    was_global = admission_mod.is_gateway_draining()
    try:
        reply = _send(sock, {"token": TOKEN, "command": "drain",
                             "arguments": {}})
        assert reply.get("ok") is True, reply
        assert reply.get("go_authority") is None, reply
    finally:
        try:
            admission_mod.set_gateway_draining(was_global)
        except Exception:
            pass


def _use_sidecar(monkeypatch, runtime, sidecar):
    monkeypatch.setenv("LOCUS_CAPACITY_MODE", "go")
    return _attach(runtime, sidecar)


def _override(sock, target_key, limit=3, ttl=60.0, model="test-model",
              reason="probe"):
    return _send(sock, {"token": TOKEN, "command": "capacity_override",
                        "arguments": {
                            "target_key": target_key, "model": model,
                            "limit": limit, "ttl_seconds": ttl,
                            "reason": reason, "expected_generation": 7}})


def _clear(sock, target_key, reason="done"):
    return _send(sock, {"token": TOKEN,
                        "command": "capacity_override_clear",
                        "arguments": {"target_key": target_key,
                                      "reason": reason,
                                      "expected_generation": 7}})


def test_override_publishes_canonical_target_cap(gateway, monkeypatch):
    sock, controller, runtime, _handler = gateway
    sidecar = _use_sidecar(monkeypatch, runtime, _Sidecar())
    # Equivalent non-canonical form: the sidecar must enforce the
    # canonical serialized identity the admission path checks.
    reply = _override(sock, TARGET_TI1)
    assert reply.get("ok") is True, reply
    assert reply["go_policy"]["policy_revision"] == 13, reply
    assert reply["go_policy"]["fingerprint"] == "fp-13", reply
    assert len(sidecar.snapshots) == 1
    assert sidecar.snapshots[0]["target_caps"] == {TARGET_COLON: 3}, \
        sidecar.snapshots[0]["target_caps"]
    # Python validation + bookkeeping still ran (verbatim key display).
    assert controller.overrides[TARGET_TI1]["limit"] == 3
    record = runtime._go_target_overrides
    assert record[TARGET_COLON]["limit"] == 3
    assert record[TARGET_COLON]["expires_at"] > time.time()
    # Status exposes the applied override for C-5 readiness.
    section = _status(sock)["capacity_authority"]
    applied = section["go"]["target_overrides"][TARGET_COLON]
    assert applied["limit"] == 3
    assert applied["expires_in_seconds"] > 0


def test_override_replacement_failure_restores_the_previous_override(
        gateway, monkeypatch):
    """F02: a failed REPLACEMENT restores the replaced value, verbatim.

    set_target_capacity_override REPLACES an existing entry. Rolling a
    failed Go publication back with clear() therefore destroyed an
    override the operator never asked to remove: the target fell back
    to its configured limit while the operator believed 3 was in force.
    The previous committed value must be snapshotted and reinstated.
    """
    from gateway.runtime.capacity_authority import CapacityAuthorityError
    sock, controller, runtime, _handler = gateway
    good = _use_sidecar(monkeypatch, runtime, _Sidecar())
    assert _override(sock, TARGET_COLON, limit=3).get("ok") is True
    assert controller.overrides[TARGET_COLON]["limit"] == 3

    good._publish_error = CapacityAuthorityError("socket_down", "no sidecar")
    reply = _override(sock, TARGET_COLON, limit=5)
    assert reply.get("ok") is False, reply
    # The PREVIOUS override (3) remains everywhere: Python entry, the
    # runtime record the next publication layers over, and the status
    # projection -- not cleared back to the configured limit.
    assert controller.overrides[TARGET_COLON]["limit"] == 3, controller.overrides
    record = runtime._go_target_overrides or {}
    assert record.get(TARGET_COLON, {}).get("limit") == 3, record
    section = _status(sock)["capacity_authority"]
    applied = section["go"]["target_overrides"][TARGET_COLON]
    assert applied["limit"] == 3


def test_override_replacement_failure_restores_the_durable_record(
        gateway, monkeypatch, tmp_path):
    """F02: the durable intent survives a failed replacement intact.

    The merged intent is persisted BEFORE the sidecar publish. A failed
    publication used to leave the NEW (never applied) intent on disk, so
    a restart would republish a cap the sidecar had already rejected.
    The previous durable record must be restored when publication fails.
    """
    from gateway.runtime.capacity_authority import CapacityAuthorityError
    from gateway.runtime.capacity_overrides import (
        OVERRIDE_STORE_ENV, load_operator_overrides)
    store_path = str(tmp_path / "overrides.json")
    monkeypatch.setenv(OVERRIDE_STORE_ENV, store_path)
    sock, controller, runtime, _handler = gateway
    good = _use_sidecar(monkeypatch, runtime, _Sidecar())
    assert _override(sock, TARGET_COLON, limit=3).get("ok") is True
    before = load_operator_overrides()
    assert before.get(TARGET_COLON, {}).get("limit") == 3

    good._publish_error = CapacityAuthorityError("socket_down", "no sidecar")
    reply = _override(sock, TARGET_COLON, limit=5)
    assert reply.get("ok") is False, reply
    # Disk still describes the override that is ACTUALLY in force.
    after = load_operator_overrides()
    assert after.get(TARGET_COLON, {}).get("limit") == 3, after
    assert after == before, after


def test_failed_clear_publication_keeps_the_override_durable(
        gateway, monkeypatch, tmp_path):
    """F02: a failed CLEAR leaves the durable override in force.

    The clear path prunes the target from the merged record and
    persists it BEFORE the sidecar publish. A failed publication used
    to leave the pruned record on disk: the override stayed enforced
    live but a restart would silently drop it. The previous durable
    record must be restored.
    """
    from gateway.runtime.capacity_authority import CapacityAuthorityError
    from gateway.runtime.capacity_overrides import (
        OVERRIDE_STORE_ENV, load_operator_overrides)
    store_path = str(tmp_path / "overrides.json")
    monkeypatch.setenv(OVERRIDE_STORE_ENV, store_path)
    sock, controller, runtime, _handler = gateway
    good = _use_sidecar(monkeypatch, runtime, _Sidecar())
    assert _override(sock, TARGET_COLON, limit=3).get("ok") is True
    durable = load_operator_overrides()
    assert durable.get(TARGET_COLON, {}).get("limit") == 3

    good._publish_error = CapacityAuthorityError("socket_down", "no sidecar")
    reply = _clear(sock, TARGET_COLON)
    assert reply.get("ok") is False, reply
    # Both the live entry AND the durable record still carry the cap.
    assert controller.overrides[TARGET_COLON]["limit"] == 3
    assert load_operator_overrides().get(TARGET_COLON, {}).get("limit") == 3


def test_override_sidecar_failure_rolls_back_python(gateway, monkeypatch):
    from gateway.runtime.capacity_authority import CapacityAuthorityError
    sock, controller, runtime, _handler = gateway
    sidecar = _use_sidecar(
        monkeypatch, runtime, _Sidecar(publish_error=CapacityAuthorityError(
            "socket_down", "no sidecar")))
    reply = _override(sock, TARGET_COLON)
    assert reply.get("ok") is False, reply
    assert reply.get("error") == "socket_down", reply
    # Never half-applied: no Python entry, no record, no timer effect.
    # (The recorded snapshot proves the rejected publish ATTEMPT
    # carried the cap; the sidecar refused it.)
    assert controller.overrides == {}
    assert (runtime._go_target_overrides or {}) == {}
    assert sidecar.snapshots[0]["target_caps"] == {TARGET_COLON: 3}


def test_override_clear_revokes_sidecar_cap(gateway, monkeypatch):
    sock, controller, runtime, _handler = gateway
    sidecar = _use_sidecar(monkeypatch, runtime, _Sidecar())
    assert _override(sock, TARGET_COLON).get("ok") is True
    assert len(sidecar.snapshots) == 1
    reply = _clear(sock, TARGET_COLON)
    assert reply.get("ok") is True, reply
    assert reply["go_policy"]["policy_revision"] == 14, reply
    assert len(sidecar.snapshots) == 2
    assert sidecar.snapshots[1]["target_caps"] == {}, \
        sidecar.snapshots[1]["target_caps"]
    assert controller.overrides == {}
    assert (runtime._go_target_overrides or {}) == {}


def test_override_clear_cancels_ttl_sweeper(gateway, monkeypatch):
    sock, controller, runtime, _handler = gateway
    sidecar = _use_sidecar(monkeypatch, runtime, _Sidecar())
    assert _override(sock, TARGET_COLON, ttl=0.3).get("ok") is True
    assert _clear(sock, TARGET_COLON).get("ok") is True
    published = len(sidecar.snapshots)
    time.sleep(0.7)
    # A cancelled sweeper must not publish again after its TTL.
    assert len(sidecar.snapshots) == published
    assert (runtime._go_target_overrides or {}) == {}


def test_override_ttl_expiry_sweeper_removes_cap(gateway, monkeypatch):
    sock, controller, runtime, _handler = gateway
    sidecar = _use_sidecar(monkeypatch, runtime, _Sidecar())
    assert _override(sock, TARGET_COLON, ttl=0.2).get("ok") is True
    assert len(sidecar.snapshots) == 1
    deadline = time.time() + 5.0
    while len(sidecar.snapshots) < 2 and time.time() < deadline:
        time.sleep(0.05)
    assert len(sidecar.snapshots) == 2, "TTL sweeper did not publish"
    assert sidecar.snapshots[1]["target_caps"] == {}
    assert (runtime._go_target_overrides or {}) == {}
    assert runtime._go_policy_receipt["policy_revision"] == 14


def test_python_override_never_touches_sidecar(gateway, monkeypatch):
    sock, controller, runtime, _handler = gateway
    monkeypatch.delenv("LOCUS_CAPACITY_MODE", raising=False)

    class _Boom:
        def snapshot(self):
            raise AssertionError("python mode must not resolve a sidecar")

    _attach(runtime, _Boom())
    reply = _override(sock, TARGET_COLON)
    assert reply.get("ok") is True, reply
    assert reply.get("go_policy") is None, reply
    assert controller.overrides[TARGET_COLON]["limit"] == 3


def test_canonical_target_id_unit():
    assert operator_control._canonical_target_id(TARGET_COLON) \
        == TARGET_COLON
    assert operator_control._canonical_target_id(TARGET_TI1) \
        == TARGET_COLON
    with pytest.raises(ValueError):
        operator_control._canonical_target_id("not-a-target")
    with pytest.raises(ValueError):
        operator_control._canonical_target_id("")


def test_prune_expired_go_overrides_unit():
    now = time.time()
    record = {
        "live": {"limit": 2, "expires_at": now + 60},
        "dead": {"limit": 2, "expires_at": now - 1},
        "odd": "not-a-dict",
    }
    dropped = operator_control.prune_expired_go_overrides(record, now)
    assert dropped == ["dead"]
    assert set(record) == {"live", "odd"}


def test_capacity_inspect_reads_the_authority_view_in_go_mode(gateway, monkeypatch):
    sock, _controller, runtime, _ = gateway
    monkeypatch.setenv("LOCUS_CAPACITY_MODE", "go")
    _attach(runtime, _Sidecar())
    reply = _send(sock, {"token": TOKEN, "command": "capacity_inspect",
                         "arguments": {}})
    assert reply.get("ok") is True, reply
    assert reply["authority_mode"] == "go"
    row = reply["targets"][0]
    assert row["target_key"] == TARGET_COLON
    # The QUALIFIED limit is the cap the authority installed for the
    # target; the EFFECTIVE limit is the narrowest cap it ENFORCES.
    assert row["qualified_limit"] == 5
    assert row["qualified_source"] == "authority_installed_target_cap"
    assert row["effective_limit"] == 3
    assert row["effective_source"] == "provider_cap"
    assert "provider_cap" in row["adjustment_reason"]
    assert reply["authority"]["gateway_capacity"] == 8


def test_capacity_inspect_in_python_mode_is_read_only(gateway, monkeypatch):
    sock, controller, _runtime, _ = gateway
    monkeypatch.delenv("LOCUS_CAPACITY_MODE", raising=False)
    reply = _send(sock, {"token": TOKEN, "command": "capacity_inspect",
                         "arguments": {}})
    assert reply.get("ok") is True, reply
    assert reply["authority_mode"] == "python"
    assert reply["summary"]["targets"] == 1
    row = reply["targets"][0]
    assert row["configured_limit"] == 4
    assert row["effective_limit"] == 4
    assert row["qualified_limit"] == 4
    assert row["recovery_state"] == "ready"
    # READ-ONLY: nothing was overridden, frozen or drained.
    assert controller.overrides == {}
    assert controller.draining is False


def test_capacity_inspect_survives_an_unreachable_authority(gateway, monkeypatch):
    sock, _controller, runtime, _ = gateway
    monkeypatch.setenv("LOCUS_CAPACITY_MODE", "go")

    class _Down:
        def capacity(self):
            return {}

    _attach(runtime, _Down())
    reply = _send(sock, {"token": TOKEN, "command": "capacity_inspect",
                         "arguments": {}})
    assert reply.get("ok") is True, reply
    row = reply["targets"][0]
    # An authority that did not report proves nothing.
    assert row["effective_limit"] is None
    assert row["effective_source"] == "authority_unavailable"
    assert reply["authority"]["unavailable"]
