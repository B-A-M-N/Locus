"""Read-only deployment host preflight evidence binding."""

import pytest

from gateway.deployment.host_preflight import (
    GO_SYSTEM_UNITS,
    USER_UNITS,
    HostPreflight,
    SystemdHostEvidenceReader,
)
from gateway.deployment.journal import create_transaction, load_transaction


class Reader:
    def __init__(self, *, go=False, dashboard_release="active-1", status=None):
        self.go = go
        self.dashboard_release = dashboard_release
        self.status = status
        self.read_units = []
        self.process_reads = []

    def read_unit(self, scope, unit):
        self.read_units.append((scope, unit))
        pid = {
            "fi-gateway.service": 101,
            "locus-dashboard.service": 102,
            "locus-concurrencyd.service": 201,
            "locus-operator-broker.service": 202,
        }[unit]
        release = (self.dashboard_release if unit == "locus-dashboard.service"
                   else "active-1")
        root = "/srv/locus/releases/" + release
        if unit in GO_SYSTEM_UNITS:
            root = "/usr/local/share/locus/current"
        return {
            "active_state": "active",
            "daemon_reload_required": False,
            "main_pid": pid,
            "user": "locus-gateway" if scope == "user" else "locus-operator",
            "group": "locus-gateway",
            "fragment_path": "/etc/systemd/system/" + unit,
            "release_root": root,
            "effective_command": [root + "/venv/bin/python", "ops/launch_locus.py"],
        }

    def read_process(self, pid):
        self.process_reads.append(pid)
        return {"pid": pid, "argv": ["/srv/locus/python", "launch"]}

    def read_status(self, expected_pid):
        if self.status is not None:
            return self.status
        return {
            "control_peer_pid": expected_pid,
            "runtime_generation": 7,
            "deployment_receipt": {
                "release_id": "active-1",
                "deployed_commit": "a" * 40,
                "artifact_identity": "b" * 64,
                "artifact_state": "verified",
            },
            "global_admission_draining": False,
            "controllers": {"primary": {"draining": False,
                                          "health_state": "healthy"}},
            "capacity_authority": {"mode": "go" if self.go else "python",
                                   "go": {"live": {
                "authority_instance_id": "authority-1", "authority_epoch": 3,
                "policy_revision": 4, "policy_fingerprint": "policy-4",
                "active": 0, "queued": 0,
                "draining": False, "recovery_pending": False,
            }}},
        }

    def verify_release(self, release_root):
        release_id = release_root.rsplit("/", 1)[-1]
        if release_id == "current":
            release_id = "go-bundle"
        if release_id == "dashboard-old":
            return {
                "verified": True,
                "release_id": "dashboard-old",
                "source_commit": "e" * 40,
                "artifact_identity": "f" * 64,
            }
        if release_id == "active-1" or release_id == "go-bundle":
            return {
                "verified": True,
                "release_id": "active-1",
                "source_commit": "a" * 40,
                "artifact_identity": "b" * 64,
            }
        return {"verified": False}

    def credential_presence(self):
        return {"gateway_status_authentication_verified": True}


def _candidate():
    return {
        "release_id": "candidate-2",
        "commit": "c" * 40,
        "artifact_digest": "d" * 64,
        "release_root": "/srv/locus/releases/candidate-2",
        "verified": False,
    }


def test_host_preflight_binds_pid_receipt_manifest_and_unit_evidence(tmp_path):
    reader = Reader()
    evidence = HostPreflight(
        reader, candidate_release_identity=_candidate(),
        authority_mode="python").collect()

    assert evidence["previous_active_release"] == {
        "release_id": "active-1", "commit": "a" * 40,
        "artifact_digest": "b" * 64,
        "release_root": "/srv/locus/releases/active-1", "verified": True,
    }
    assert set(evidence["unit_identities"]) == set(USER_UNITS)
    assert all(evidence["unit_identities"][unit]["scope"] == "user"
               for unit in USER_UNITS)
    assert evidence["configuration_checks"]["admission_open"] == "PASS"
    assert evidence["preflight_runtime_evidence"] == {
        "evidence_version": 1, "runtime_generation": 7,
        "serving_authority": "python", "authority_instance_id": None,
        "authority_epoch": None, "policy_revision": None,
        "policy_fingerprint": None,
    }
    journal = tmp_path / "deployment.json"
    create_transaction(journal, **evidence)
    record = load_transaction(journal)
    assert record["state"] == "PREFLIGHT"
    assert record["unit_identities"]["fi-gateway.service"]["main_pid"] == 101


def test_host_preflight_allows_artifact_digest_to_be_pinned_after_staging():
    candidate = _candidate()
    candidate.pop("artifact_digest")

    evidence = HostPreflight(
        Reader(), candidate_release_identity=candidate,
        authority_mode="python").collect()

    assert evidence["candidate_release_identity"] == candidate


def test_host_preflight_rejects_status_from_a_replaced_gateway_pid():
    reader = Reader(status={
        "control_peer_pid": 999,
        "deployment_receipt": {},
    })

    with pytest.raises(ValueError, match="MainPID"):
        HostPreflight(reader, candidate_release_identity=_candidate(),
                      authority_mode="python").collect()


@pytest.mark.parametrize(("requested", "observed"), [
    ("python", "go"), ("go", "python"), ("shadow", "python"),
])
def test_host_preflight_rejects_authority_mode_mismatch(requested, observed):
    reader = Reader(status={
        "control_peer_pid": 101,
        "runtime_generation": 7,
        "capacity_authority": {"mode": observed},
    })

    with pytest.raises(ValueError, match="authority"):
        HostPreflight(reader, candidate_release_identity=_candidate(),
                      authority_mode=requested).collect()


def test_host_preflight_requires_dashboard_to_match_verified_gateway():
    reader = Reader(dashboard_release="dashboard-old")

    with pytest.raises(ValueError, match="dashboard"):
        HostPreflight(reader, candidate_release_identity=_candidate(),
                      authority_mode="python").collect()


def test_go_preflight_requires_system_units_and_open_recovered_authority():
    reader = Reader(go=True)
    evidence = HostPreflight(
        reader, candidate_release_identity=_candidate(),
        authority_mode="go").collect()
    assert set(GO_SYSTEM_UNITS).issubset(evidence["unit_identities"])
    assert all(evidence["unit_identities"][unit]["scope"] == "system"
               for unit in GO_SYSTEM_UNITS)
    assert all(scope == "system" for scope, unit in reader.read_units
               if unit in GO_SYSTEM_UNITS)
    assert evidence["preflight_runtime_evidence"] == {
        "evidence_version": 1, "runtime_generation": 7,
        "serving_authority": "go", "authority_instance_id": "authority-1",
        "authority_epoch": 3, "policy_revision": 4,
        "policy_fingerprint": "policy-4",
    }

    reader.status = {
        "control_peer_pid": 101,
        "deployment_receipt": {
            "release_id": "active-1", "deployed_commit": "a" * 40,
            "artifact_identity": "b" * 64, "artifact_state": "verified",
        },
        "global_admission_draining": False,
        "controllers": {"primary": {"draining": False,
                                      "health_state": "healthy"}},
        "capacity_authority": {"mode": "go", "go": {"live": {
            "authority_instance_id": "authority-1", "authority_epoch": 3,
            "policy_revision": 4, "policy_fingerprint": "policy-4",
            "active": 0, "queued": 0,
            "draining": True, "recovery_pending": False,
        }}},
    }
    with pytest.raises(ValueError, match="Go authority"):
        HostPreflight(reader, candidate_release_identity=_candidate(),
                      authority_mode="go").collect()


def test_host_preflight_journal_redacts_effective_command_credentials(tmp_path):
    reader = Reader()
    original = reader.read_unit

    def read_unit(scope, unit):
        value = dict(original(scope, unit))
        value["effective_command"] = [
            "/srv/locus/python", "--status-key", "never-store-this",
        ]
        return value

    reader.read_unit = read_unit
    evidence = HostPreflight(
        reader, candidate_release_identity=_candidate(),
        authority_mode="python").collect()
    journal = tmp_path / "deployment.json"
    create_transaction(journal, **evidence)
    assert "never-store-this" not in journal.read_text(encoding="utf-8")


def test_systemd_reader_uses_explicit_scope_and_keeps_observations_read_only():
    calls = []

    def run(args, **kwargs):
        calls.append((args, kwargs))
        return type("Result", (), {"stdout": (
            "MainPID=303\nActiveState=active\n"
            "FragmentPath=/etc/systemd/system/fi-gateway.service\n"
            "NeedDaemonReload=no\n")})()

    reader = SystemdHostEvidenceReader(
        run=run,
        process_reader=lambda pid: {
            "pid": pid,
            "argv": ["/srv/locus/releases/r1/venv/bin/python",
                     "ops/launch_locus.py"],
            "user": "locus-gateway",
            "group": "locus-gateway",
            "release_root": "/srv/locus/releases/r1",
        },
    )
    observed = reader.read_unit("user", "fi-gateway.service")

    assert calls[0][0][:3] == ["systemctl", "--user", "show"]
    assert calls[0][1]["check"] is True
    assert observed["main_pid"] == 303
    assert observed["daemon_reload_required"] is False
    assert observed["effective_command"][1] == "ops/launch_locus.py"
    assert observed["release_root"] == "/srv/locus/releases/r1"


@pytest.mark.parametrize("value", ["YES", "unknown", ""])
def test_systemd_reader_rejects_invalid_daemon_reload_state(value):
    reader = SystemdHostEvidenceReader(
        run=lambda *args, **kwargs: type("Result", (), {"stdout": (
            "MainPID=303\nActiveState=active\n"
            "FragmentPath=/etc/systemd/system/fi-gateway.service\n"
            f"NeedDaemonReload={value}\n")})(),
        process_reader=lambda pid: {
            "pid": pid,
            "argv": ["/srv/locus/releases/r1/venv/bin/python", "launch"],
            "user": "locus-gateway", "group": "locus-gateway",
            "release_root": "/srv/locus/releases/r1",
        },
    )

    with pytest.raises(ValueError, match="NeedDaemonReload"):
        reader.read_unit("user", "fi-gateway.service")


def test_host_preflight_refuses_unit_definition_pending_daemon_reload():
    reader = Reader()
    original = reader.read_unit

    def read_unit(scope, unit):
        evidence = dict(original(scope, unit))
        if unit == "locus-dashboard.service":
            evidence["daemon_reload_required"] = True
        return evidence

    reader.read_unit = read_unit

    with pytest.raises(ValueError, match="needs systemd daemon-reload"):
        HostPreflight(reader, candidate_release_identity=_candidate(),
                      authority_mode="python").collect()
