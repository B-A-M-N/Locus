"""Fail-closed resolution of the serving process's operator broker."""

from gateway.runtime import composition_go


def test_missing_identity_mode_fails_closed_without_socket_configuration(monkeypatch):
    monkeypatch.delenv("LOCUS_OPERATOR_BROKER_SOCKET", raising=False)
    monkeypatch.delenv("LOCUS_CAPACITY_OPERATOR_SOCKET", raising=False)
    monkeypatch.delenv("LOCUS_OPERATOR_IDENTITY_MODE", raising=False)

    outcome = composition_go._operator_broker_client()

    assert outcome.state is composition_go.OperatorBrokerState.MISCONFIGURED
    assert outcome.identity_mode == "unknown"
    try:
        composition_go._operator_broker_client_or_none()
    except RuntimeError as exc:
        assert "misconfigured" in str(exc)
    else:
        raise AssertionError("an unspecified identity mode enabled direct publication")


def test_unknown_identity_mode_fails_closed(monkeypatch):
    monkeypatch.setenv("LOCUS_OPERATOR_IDENTITY_MODE", "automatic")
    monkeypatch.delenv("LOCUS_OPERATOR_BROKER_SOCKET", raising=False)
    monkeypatch.delenv("LOCUS_CAPACITY_OPERATOR_SOCKET", raising=False)

    outcome = composition_go._operator_broker_client()

    assert outcome.state is composition_go.OperatorBrokerState.MISCONFIGURED
    assert outcome.identity_mode == "unknown"


def test_explicit_single_identity_mode_allows_direct_operator_configuration(monkeypatch):
    monkeypatch.delenv("LOCUS_OPERATOR_BROKER_SOCKET", raising=False)
    monkeypatch.delenv("LOCUS_CAPACITY_OPERATOR_SOCKET", raising=False)
    monkeypatch.setenv("LOCUS_OPERATOR_IDENTITY_MODE", "single_identity")

    outcome = composition_go._operator_broker_client()

    assert outcome.state is composition_go.OperatorBrokerState.NOT_CONFIGURED
    assert outcome.identity_mode == "single_identity"
    assert composition_go._operator_broker_client_or_none() is None


def test_split_identity_mode_requires_broker(monkeypatch):
    monkeypatch.delenv("LOCUS_OPERATOR_BROKER_SOCKET", raising=False)
    monkeypatch.delenv("LOCUS_CAPACITY_OPERATOR_SOCKET", raising=False)
    monkeypatch.setenv("LOCUS_OPERATOR_IDENTITY_MODE", "split_identity")

    outcome = composition_go._operator_broker_client()

    assert outcome.state is composition_go.OperatorBrokerState.MISCONFIGURED
    assert outcome.identity_mode == "split_identity"


def test_single_identity_mode_rejects_separate_operator_socket(monkeypatch):
    monkeypatch.delenv("LOCUS_OPERATOR_BROKER_SOCKET", raising=False)
    monkeypatch.setenv(
        "LOCUS_CAPACITY_OPERATOR_SOCKET", "/run/locus-concurrency/operator.sock")
    monkeypatch.setenv("LOCUS_OPERATOR_IDENTITY_MODE", "single_identity")

    outcome = composition_go._operator_broker_client()

    assert outcome.state is composition_go.OperatorBrokerState.MISCONFIGURED
    assert outcome.identity_mode == "single_identity"


def test_separate_operator_socket_requires_the_broker(monkeypatch):
    monkeypatch.delenv("LOCUS_OPERATOR_BROKER_SOCKET", raising=False)
    monkeypatch.setenv("LOCUS_OPERATOR_IDENTITY_MODE", "split_identity")
    monkeypatch.setenv(
        "LOCUS_CAPACITY_OPERATOR_SOCKET", "/run/locus-concurrency/operator.sock")

    outcome = composition_go._operator_broker_client()

    assert outcome.state is composition_go.OperatorBrokerState.MISCONFIGURED
    try:
        composition_go._operator_broker_client_or_none()
    except RuntimeError as exc:
        assert "misconfigured" in str(exc)
    else:
        raise AssertionError("separate operator identity fell back to direct mode")


def test_configured_unreachable_broker_never_becomes_direct_mode(monkeypatch):
    monkeypatch.setenv(
        "LOCUS_OPERATOR_BROKER_SOCKET", "/tmp/locus-no-such-broker.sock")
    monkeypatch.setenv("LOCUS_OPERATOR_IDENTITY_MODE", "split_identity")

    outcome = composition_go._operator_broker_client()

    assert outcome.state is composition_go.OperatorBrokerState.UNAVAILABLE
    try:
        composition_go._operator_broker_client_or_none()
    except RuntimeError as exc:
        assert "unavailable" in str(exc)
    else:
        raise AssertionError("unavailable broker fell back to direct mode")


def test_broker_peer_refusal_is_typed_unauthorized(monkeypatch):
    class RefusedClient:
        def __init__(self, path, timeout_s=10.0):
            pass

        def configured(self):
            return True

        def authority_snapshot(self):
            raise PermissionError("refused")

    monkeypatch.setenv("LOCUS_OPERATOR_BROKER_SOCKET", "/run/locus/broker.sock")
    monkeypatch.setenv("LOCUS_OPERATOR_IDENTITY_MODE", "split_identity")
    monkeypatch.setattr(
        "gateway.runtime.operator_broker.OperatorBrokerClient", RefusedClient)

    outcome = composition_go._operator_broker_client()

    assert outcome.state is composition_go.OperatorBrokerState.UNAUTHORIZED
    try:
        composition_go._operator_broker_client_or_none()
    except RuntimeError as exc:
        assert "unauthorized" in str(exc)
    else:
        raise AssertionError("unauthorized broker fell back to direct mode")


def test_broker_health_rejects_mismatched_authority_identity(monkeypatch):
    from gateway.runtime.operator_broker import OperatorBrokerClient

    client = OperatorBrokerClient("/run/locus/broker.sock")
    monkeypatch.setattr(client, "request", lambda _operation: {
        "ok": True,
        "authority": {"authority_instance_id": "instance-a",
                      "authority_epoch": 2},
        "detail": {"authority_instance_id": "instance-b",
                   "authority_epoch": 2},
    })

    try:
        client.authority_snapshot()
    except ValueError as exc:
        assert "identity" in str(exc)
    else:
        raise AssertionError("mismatched authority identity passed readiness")


def test_live_broker_resolution_requires_readable_matching_authority(tmp_path,
                                                                    monkeypatch):
    from gateway.runtime.operator_broker import OperatorBroker

    class Authority:
        def snapshot(self):
            return type("Snapshot", (), {"detail": {
                "authority_instance_id": "authority-8",
                "authority_epoch": 4,
                "policy_revision": 2,
                "policy_fingerprint": "policy-fp",
            }})()

    socket_path = str(tmp_path / "broker.sock")
    broker = OperatorBroker(socket_path, Authority())
    broker.start()
    monkeypatch.setenv("LOCUS_OPERATOR_BROKER_SOCKET", socket_path)
    monkeypatch.setenv("LOCUS_OPERATOR_IDENTITY_MODE", "split_identity")
    monkeypatch.delenv("LOCUS_CAPACITY_OPERATOR_SOCKET", raising=False)
    try:
        outcome = composition_go._operator_broker_client()
        assert outcome.state is composition_go.OperatorBrokerState.READY
        assert outcome.client.socket_path == socket_path
    finally:
        broker.stop()


def test_operator_status_projects_effective_identity_mode(monkeypatch):
    from gateway.runtime.operator_control import operator_broker_status_section

    monkeypatch.setenv("LOCUS_OPERATOR_IDENTITY_MODE", "single_identity")
    monkeypatch.delenv("LOCUS_OPERATOR_BROKER_SOCKET", raising=False)
    monkeypatch.delenv("LOCUS_CAPACITY_OPERATOR_SOCKET", raising=False)

    status = operator_broker_status_section("go")

    assert status == {
        "state": "not_configured", "required": False,
        "identity_mode": "single_identity", "authorized": None,
    }
