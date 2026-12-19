"""Tests for ops/qualify_system_go.py (LOC-D05 and LOC-D07)."""
from __future__ import annotations

import json
from pathlib import Path
import pytest

from ops import qualify_system_go as qsg


def test_private_socket_binding_rejects_installed_sockets_loc_d05():
    with pytest.raises(qsg.QualificationError, match="refused installed socket binding"):
        qsg.validate_private_socket_binding({
            "LOCUS_CAPACITY_SOCKET": "/run/locus-concurrency/concurrency.sock",
            "LOCUS_CAPACITY_OPERATOR_SOCKET": "/run/private/operator.sock",
            "LOCUS_OPERATOR_BROKER_SOCKET": "/run/private/broker.sock",
        })
    with pytest.raises(qsg.QualificationError, match="refused installed socket binding"):
        qsg.validate_private_socket_binding({
            "LOCUS_CAPACITY_SOCKET": "/run/private/concurrency.sock",
            "LOCUS_CAPACITY_OPERATOR_SOCKET": "/run/private/operator.sock",
            "LOCUS_OPERATOR_BROKER_SOCKET": "/run/locus-operator-broker/broker.sock",
        })
    # Distinct private sockets pass.
    validated = qsg.validate_private_socket_binding({
        "LOCUS_CAPACITY_SOCKET": "/run/locus-qual-1/concurrency.sock",
        "LOCUS_CAPACITY_OPERATOR_SOCKET": "/run/locus-qual-1/operator.sock",
        "LOCUS_OPERATOR_BROKER_SOCKET": "/run/locus-qual-1/broker.sock",
    })
    assert validated["LOCUS_CAPACITY_SOCKET"] == "/run/locus-qual-1/concurrency.sock"


def test_installed_authority_readiness_verifies_without_hardcoded_policy_loc_d07(tmp_path):
    rel = tmp_path / "release"
    (rel / "bin").mkdir(parents=True)
    (rel / "bin" / "concurrencyd").write_bytes(b"ELF-fake-binary")
    (rel / "release_manifest.json").write_text(json.dumps({"release_id": "a765673bf9fa100d"}))

    state = tmp_path / "state"
    state.mkdir()
    (state / "initialized").write_text("ok\n")
    (state / "authority.wal").write_bytes(b"wal")

    policy_fp = "a" * 64
    receipt_file = tmp_path / "approved-policy.json"
    receipt_file.write_text(json.dumps({"policy_fingerprint": policy_fp, "approved_at": "2026-12-01"}))
    approved = qsg.load_approved_policy_receipt(receipt_file)

    health = {
        "ok": True,
        "authority_instance_id": "auth-inst-1",
        "epoch": 4,
        "policy_revision": 10,
        "policy_fingerprint": policy_fp,
        "recovery_pending": False,
        "draining": False,
        "active": 0,
        "queued": 0,
        "retained": 0,
        "uncertain": 0,
    }
    broker = {"detail": {"authority_instance_id": "auth-inst-1", "epoch": 4, "policy_revision": 10, "policy_fingerprint": policy_fp}}

    res = qsg.verify_installed_authority_readiness(
        release_dir=rel,
        state_dir=state,
        authority_health=health,
        broker_snapshot=broker,
        expected_policy_receipt=approved,
    )
    assert res["ready"] is True
    assert res["approved_policy_matched"] is True
    assert res["broker_agreed"] is True

    # Non-zero liabilities fail readiness.
    bad_health = dict(health, retained=1)
    with pytest.raises(qsg.QualificationError, match="non-zero liabilities"):
        qsg.verify_installed_authority_readiness(
            release_dir=rel, state_dir=state, authority_health=bad_health,
            broker_snapshot=broker, expected_policy_receipt=approved,
        )

    # Broker disagreement fails readiness.
    bad_broker = {"detail": {"policy_revision": 9, "policy_fingerprint": policy_fp}}
    with pytest.raises(qsg.QualificationError, match="operator broker disagrees"):
        qsg.verify_installed_authority_readiness(
            release_dir=rel, state_dir=state, authority_health=health,
            broker_snapshot=bad_broker, expected_policy_receipt=approved,
        )

    # Policy fingerprint mismatch against approved receipt fails readiness.
    wrong_receipt = {"policy_fingerprint": "b" * 64}
    with pytest.raises(qsg.QualificationError, match="does not match approved policy receipt"):
        qsg.verify_installed_authority_readiness(
            release_dir=rel, state_dir=state, authority_health=health,
            broker_snapshot=broker, expected_policy_receipt=wrong_receipt,
        )


def test_qualify_system_go_has_no_installed_policy_restoration():
    src = (Path(__file__).resolve().parents[3] / "ops" / "qualify_system_go.py").read_text()
    assert "_restore_accidental_policy" not in src
    assert "publish_policy" not in src
    assert "2147ff7aba308ead6b30263bce6fbdd91ff56042291ffd59301242143db63146" not in src
