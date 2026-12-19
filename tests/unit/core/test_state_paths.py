from __future__ import annotations

import pytest

def test_system_state_override_is_shared_by_enabled_state_owners(
        tmp_path, monkeypatch):
    state = tmp_path / "private" / "locus"
    config = tmp_path / "config" / "locus"
    runtime = tmp_path / "runtime" / "locus"
    monkeypatch.setenv("HOME", "/nonexistent")
    monkeypatch.setenv("LOCUS_STATE_DIR", str(state))
    monkeypatch.setenv("LOCUS_CONFIG_DIR", str(config))
    monkeypatch.setenv("LOCUS_RUNTIME_DIR", str(runtime))
    monkeypatch.delenv("XDG_STATE_HOME", raising=False)
    monkeypatch.delenv("XDG_CONFIG_HOME", raising=False)
    monkeypatch.delenv("XDG_RUNTIME_DIR", raising=False)

    from gateway.state_paths import locus_state_paths
    from gateway.credentials.runtime_store import _default_store_directory
    from gateway.batch.store import default_job_store_path
    from gateway.control.admin_accounts import default_admin_path
    from gateway.control.handlers import default_socket_path
    from gateway.dashboard_index import default_index_path, default_log_path
    from gateway.observability.audit import OperationalAuditLog
    from gateway.runtime.entrypoint_policies import default_request_log_path

    paths = locus_state_paths()
    assert paths.state_dir == state
    assert paths.config_dir == config
    assert paths.runtime_dir == runtime
    assert _default_store_directory() == state / "credentials"
    assert default_job_store_path() == str(state / "batch-jobs.sqlite3")
    assert default_admin_path() == str(state / "dashboard-admin.json")
    assert default_index_path() == str(state / "dashboard-telemetry.sqlite3")
    assert default_log_path() == str(state / "gateway-requests.jsonl")
    assert default_request_log_path() == str(state / "gateway-requests.jsonl")
    assert default_socket_path() == str(runtime / "control.sock")
    assert OperationalAuditLog().path == str(state / "operational-audit.jsonl")
    assert not (tmp_path / "private" / ".local" / "state" / "locus").exists()


def test_status_credentials_resolve_from_configured_state_with_missing_home(
        tmp_path, monkeypatch):
    state = tmp_path / "private" / "locus"
    state.mkdir(parents=True)
    key_file = state / "status_secret"
    key_file.write_text("synthetic-status-value\n")
    key_file.chmod(0o600)
    monkeypatch.setenv("HOME", "/nonexistent")
    monkeypatch.setenv("LOCUS_STATE_DIR", str(state))
    monkeypatch.delenv("LOCUS_STATUS_API_KEY", raising=False)

    from gateway.dashboard import _local_status_key
    from gateway.runtime.operator_cli import _status_key

    assert _local_status_key() == "synthetic-status-value"
    assert _status_key() == "synthetic-status-value"


def test_explicit_store_paths_keep_precedence_over_shared_state(
        tmp_path, monkeypatch):
    state = tmp_path / "state"
    monkeypatch.setenv("LOCUS_STATE_DIR", str(state))
    batch = tmp_path / "batch.sqlite3"
    admin = tmp_path / "admin.json"
    telemetry = tmp_path / "telemetry.sqlite3"
    log = tmp_path / "requests.jsonl"
    monkeypatch.setenv("LOCUS_BATCH_JOB_STORE_PATH", str(batch))
    monkeypatch.setenv("LOCUS_DASHBOARD_ADMIN_FILE", str(admin))
    monkeypatch.setenv("LOCUS_DASHBOARD_INDEX_PATH", str(telemetry))
    monkeypatch.setenv("LOCUS_LOG_FILE", str(log))

    from gateway.batch.store import default_job_store_path
    from gateway.control.admin_accounts import default_admin_path
    from gateway.dashboard_index import default_index_path, default_log_path

    assert default_job_store_path() == str(batch)
    assert default_admin_path() == str(admin)
    assert default_index_path() == str(telemetry)
    assert default_log_path() == str(log)


def test_interactive_path_defaults_and_xdg_opt_in_are_preserved(
        tmp_path, monkeypatch):
    home = tmp_path / "interactive-home"
    xdg_state = tmp_path / "xdg-state"
    xdg_config = tmp_path / "xdg-config"
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.setenv("XDG_STATE_HOME", str(xdg_state))
    monkeypatch.setenv("XDG_CONFIG_HOME", str(xdg_config))
    for key in ("LOCUS_STATE_DIR", "LOCUS_CONFIG_DIR", "LOCUS_RUNTIME_DIR"):
        monkeypatch.delenv(key, raising=False)

    from gateway.state_paths import locus_state_paths

    ordinary = locus_state_paths()
    xdg_aware = locus_state_paths(use_xdg_state=True)
    assert ordinary.state_dir == home / ".local" / "state" / "locus"
    assert xdg_aware.state_dir == xdg_state / "locus"
    assert ordinary.config_dir == xdg_config / "locus"
    assert ordinary.runtime_dir == ordinary.state_dir


def test_service_paths_must_be_absolute(tmp_path, monkeypatch):
    from gateway.state_paths import locus_state_paths

    for key in ("LOCUS_STATE_DIR", "LOCUS_CONFIG_DIR", "LOCUS_RUNTIME_DIR"):
        monkeypatch.setenv(key, "relative/path")
        with pytest.raises(ValueError, match="must be an absolute path"):
            locus_state_paths()
        monkeypatch.delenv(key)


def test_service_paths_reject_tilde_expansion_as_not_explicitly_absolute(monkeypatch):
    from gateway.state_paths import locus_state_paths

    monkeypatch.setenv("HOME", "/home/service")
    monkeypatch.setenv("LOCUS_STATE_DIR", "~/var/locus")
    with pytest.raises(ValueError, match="must be an absolute path"):
        locus_state_paths()
