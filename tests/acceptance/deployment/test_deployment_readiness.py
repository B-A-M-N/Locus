import pytest

from gateway.deployment.readiness import PausedReleaseVerifier


PID = 241
RELEASE = {
    "release_id": "release-current",
    "commit": "a" * 40,
    "artifact_digest": "b" * 64,
    "release_root": "/releases/current",
    "verified": True,
}


def _status():
    return {
        "control_peer_pid": PID,
        "runtime_generation": 12,
        "deployment_receipt": {
            "artifact_state": "verified",
            "release_id": RELEASE["release_id"],
            "deployed_commit": RELEASE["commit"],
            "artifact_identity": RELEASE["artifact_digest"],
        },
        "global_admission_draining": True,
        "controllers": {
            "primary": {
                "draining": True,
                "active_upstream": 0,
                "queued": 0,
            },
        },
        "capacity_authority": {"mode": "python"},
    }


class Reader:
    def __init__(self, status=None, manifest=None):
        self.status = _status() if status is None else status
        self.manifest = {
            "verified": True,
            "release_id": RELEASE["release_id"],
            "source_commit": RELEASE["commit"],
            "artifact_identity": RELEASE["artifact_digest"],
        } if manifest is None else manifest
        self.requested_pids = []
        self.verified_roots = []

    def read_status(self, expected_pid):
        self.requested_pids.append(expected_pid)
        return self.status

    def verify_release(self, release_root):
        self.verified_roots.append(release_root)
        return self.manifest


def _verify(reader=None, *, unit_evidence_reader=None):
    active_reader = reader or Reader()
    verifier = PausedReleaseVerifier(
        active_reader, unit_evidence_reader=unit_evidence_reader)
    return active_reader, verifier.verify_paused_release(RELEASE, PID)


def test_verified_paused_release_is_pinned_to_pid_receipt_and_manifest():
    reader, evidence = _verify()

    assert reader.requested_pids == [PID]
    assert reader.verified_roots == [RELEASE["release_root"]]
    assert evidence == {
        "verified": True,
        "release_identity": RELEASE,
        "evidence_id": "paused_pid_241_gen_12",
        "active": 0,
        "queued": 0,
    }


def test_unit_evidence_is_returned_only_when_explicitly_supplied():
    reader = Reader()
    verifier = PausedReleaseVerifier(reader)
    evidence = verifier.verify_paused_release(RELEASE, PID)
    assert "unit_identities" not in evidence
    assert "effective_commands" not in evidence

    units = {"fi-gateway.service": {
        "unit": "fi-gateway.service", "scope": "user", "user": "locus",
        "main_pid": PID, "active_state": "active",
        "daemon_reload_required": False,
    }}
    commands = {"fi-gateway.service": [
        "/releases/current/venv/bin/python", "ops/launch_locus.py",
    ]}
    verifier = PausedReleaseVerifier(reader, unit_evidence_reader=lambda pid: {
        "unit_identities": units, "effective_commands": commands,
    })
    evidence = verifier.verify_paused_release(RELEASE, PID)
    assert evidence["unit_identities"] == units
    assert evidence["effective_commands"] == commands


def test_wrong_control_peer_pid_fails_closed():
    status = _status()
    status["control_peer_pid"] = PID + 1
    with pytest.raises(ValueError, match="expected gateway PID"):
        _verify(Reader(status=status))


@pytest.mark.parametrize("field,value", [
    ("release_id", "other-release"),
    ("deployed_commit", "c" * 40),
    ("artifact_identity", "d" * 64),
    ("artifact_state", "unknown"),
])
def test_receipt_release_mismatch_fails_closed(field, value):
    status = _status()
    status["deployment_receipt"][field] = value
    with pytest.raises(ValueError, match="receipt does not match"):
        _verify(Reader(status=status))


@pytest.mark.parametrize("manifest", [
    {"verified": False},
    {"verified": True, "release_id": "other-release",
     "source_commit": RELEASE["commit"],
     "artifact_identity": RELEASE["artifact_digest"]},
])
def test_missing_or_mismatched_manifest_proof_fails_closed(manifest):
    with pytest.raises(ValueError, match="manifest"):
        _verify(Reader(manifest=manifest))


def test_unverified_expected_release_is_rejected():
    reader = Reader()
    verifier = PausedReleaseVerifier(reader)
    with pytest.raises(ValueError, match="incomplete or unverified"):
        verifier.verify_paused_release({**RELEASE, "verified": False}, PID)


@pytest.mark.parametrize("mutation", [
    lambda status: status.update(global_admission_draining=False),
    lambda status: status["controllers"]["primary"].update(draining=False),
    lambda status: status["controllers"]["primary"].update(active_upstream=1),
    lambda status: status["controllers"]["primary"].update(queued=1),
    lambda status: status["controllers"]["primary"].pop("queued"),
])
def test_open_unknown_or_active_admission_fails_closed(mutation):
    status = _status()
    mutation(status)
    with pytest.raises(ValueError, match="paused admission"):
        _verify(Reader(status=status))


def test_stale_explicit_unit_pid_does_not_enter_evidence():
    reader = Reader()
    units = {"fi-gateway.service": {
        "unit": "fi-gateway.service", "scope": "user", "user": "locus",
        "main_pid": PID + 1, "active_state": "active",
        "daemon_reload_required": False,
    }}
    commands = {"fi-gateway.service": ["/releases/current/gateway"]}
    verifier = PausedReleaseVerifier(reader, unit_evidence_reader=lambda _pid: {
        "unit_identities": units, "effective_commands": commands,
    })
    with pytest.raises(ValueError, match="unit evidence"):
        verifier.verify_paused_release(RELEASE, PID)
