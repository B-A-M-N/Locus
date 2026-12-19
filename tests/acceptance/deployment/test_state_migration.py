from __future__ import annotations

import json
import os
import sqlite3
import subprocess
import sys
from pathlib import Path

import pytest

from gateway.deployment.state_migration import (
    StateMigrationError,
    apply_state_snapshot,
    inventory_state_sources,
    prepare_state_snapshot,
    restore_state_snapshot,
    verify_state_snapshot,
)


def _database(path, rows):
    connection = sqlite3.connect(path)
    connection.execute("PRAGMA journal_mode=WAL")
    connection.execute("CREATE TABLE records (id INTEGER PRIMARY KEY, value TEXT)")
    connection.executemany(
        "INSERT INTO records(value) VALUES (?)", [(row,) for row in rows])
    connection.commit()
    return connection


def test_sqlite_snapshot_includes_committed_wal_rows_and_applies_atomically(tmp_path):
    source = tmp_path / "source.sqlite3"
    writer = _database(source, ["one", "two"])
    inventory = [{
        "domain": "accounting", "kind": "sqlite", "source": str(source),
        "relative_path": "ledger.sqlite3",
    }]
    snapshot = tmp_path / "prepared"

    try:
        manifest = prepare_state_snapshot(
            inventory, snapshot, writers_quiesced=False)
    finally:
        writer.close()
    assert manifest["artifacts"][0]["sqlite"]["tables"] == {"records": 2}
    assert verify_state_snapshot(snapshot) == manifest

    destination = tmp_path / "system-state"
    applied = apply_state_snapshot(
        snapshot, destination, writers_quiesced=True,
        owner=(os.getuid(), os.getgid()))
    assert (destination.stat().st_uid, destination.stat().st_gid) == (
        os.getuid(), os.getgid())
    migrated_db = destination / "accounting" / "ledger.sqlite3"
    assert (migrated_db.stat().st_uid, migrated_db.stat().st_gid) == (
        os.getuid(), os.getgid())
    copied = sqlite3.connect(migrated_db)
    try:
        assert copied.execute("SELECT value FROM records ORDER BY id").fetchall() == [
            ("one",), ("two",)]
        copied.execute("INSERT INTO records(value) VALUES ('candidate-write')")
        copied.commit()
    finally:
        copied.close()
    assert applied == destination
    # The original copy remains verified even after the candidate writes to
    # its new state, so it can restore to a third path without overwriting
    # either the candidate state or its new accounting entry.
    assert snapshot.is_dir()
    assert verify_state_snapshot(snapshot) == manifest
    restored = tmp_path / "restored-original"
    restore_state_snapshot(snapshot, restored, writers_quiesced=True)
    original = sqlite3.connect(
        restored / "accounting" / "ledger.sqlite3")
    try:
        assert original.execute(
            "SELECT value FROM records ORDER BY id").fetchall() == [
                ("one",), ("two",)]
    finally:
        original.close()


def test_file_snapshot_requires_quiescence_and_restore_never_overwrites(tmp_path):
    source = tmp_path / "status-secret"
    source.write_text("synthetic-only\n")
    inventory = [{
        "domain": "operator", "kind": "file", "source": str(source),
        "relative_path": "status_secret",
    }]
    with pytest.raises(StateMigrationError, match="quiesced writers"):
        prepare_state_snapshot(inventory, tmp_path / "unsafe", writers_quiesced=False)

    snapshot = tmp_path / "prepared"
    prepare_state_snapshot(inventory, snapshot, writers_quiesced=True)
    restore = tmp_path / "restore"
    restore_state_snapshot(snapshot, restore, writers_quiesced=True)
    assert (restore / "operator" / "status_secret").read_text() == "synthetic-only\n"

    existing = tmp_path / "existing"
    existing.mkdir()
    with pytest.raises(StateMigrationError, match="already exists"):
        apply_state_snapshot(snapshot, existing, writers_quiesced=True)
    assert source.read_text() == "synthetic-only\n"


def test_snapshot_verification_rejects_tampering_and_unmanifested_files(tmp_path):
    source = tmp_path / "status-secret"
    source.write_text("synthetic-only\n")
    snapshot = tmp_path / "prepared"
    prepare_state_snapshot([{
        "domain": "operator", "kind": "file", "source": str(source),
        "relative_path": "status_secret",
    }], snapshot, writers_quiesced=True)

    artifact = snapshot / "operator" / "status_secret"
    artifact.write_text("changed\n")
    with pytest.raises(StateMigrationError, match="identity verification"):
        verify_state_snapshot(snapshot)

    artifact.write_text("synthetic-only\n")
    (snapshot / "operator" / "extra").write_text("unexpected\n")
    with pytest.raises(StateMigrationError, match="unmanifested"):
        verify_state_snapshot(snapshot)


def test_snapshot_apply_and_restore_reject_symlinked_artifacts(tmp_path):
    source = tmp_path / "source"
    source.write_text("synthetic-only\n")
    snapshot = tmp_path / "prepared"
    prepare_state_snapshot([{
        "domain": "operator", "kind": "file", "source": str(source),
        "relative_path": "status_secret",
    }], snapshot, writers_quiesced=True)
    artifact = snapshot / "operator" / "status_secret"
    artifact.unlink()
    artifact.symlink_to(source)

    with pytest.raises(StateMigrationError, match="symbolic link"):
        apply_state_snapshot(
            snapshot, tmp_path / "candidate", writers_quiesced=True)
    with pytest.raises(StateMigrationError, match="symbolic link"):
        restore_state_snapshot(
            snapshot, tmp_path / "restored", writers_quiesced=True)
    assert not (tmp_path / "candidate").exists()
    assert not (tmp_path / "restored").exists()


def test_inventory_rejects_paths_that_escape_snapshot_root(tmp_path):
    source = tmp_path / "source"
    source.write_text("synthetic-only")
    with pytest.raises(StateMigrationError, match="normalized and relative"):
        inventory_state_sources([{
            "domain": "operator", "kind": "file", "source": str(source),
            "relative_path": "../status_secret",
        }])


def test_discovered_inventory_covers_enabled_state_owners_without_values(
        tmp_path, monkeypatch):
    from gateway.deployment.state_migration import discover_state_sources

    state = tmp_path / "state"
    config = tmp_path / "gateway.toml"
    config.write_text("[gateway]\nport = 18769\n")
    (state / "deployment-transaction.json.history").mkdir(
        parents=True)
    files = {
        state / "status_secret": "synthetic-status-never-print",
        state / "deployment-transaction.json": "synthetic-journal",
        state / "deployment-transaction.json.history" / "old.json": "archived",
        state / "operational-audit.jsonl": "synthetic-audit",
        state / "batch-jobs.sqlite3": "synthetic-batch",
        state / "dashboard-admin.json": "synthetic-admin",
        state / "dashboard-admin.json.audit.jsonl": "synthetic-admin-audit",
        state / "dashboard-telemetry.sqlite3": "synthetic-index",
        state / "gateway-requests.jsonl": "synthetic-log",
    }
    sqlite_sources = {
        state / "batch-jobs.sqlite3",
        state / "dashboard-telemetry.sqlite3",
    }
    for path, value in files.items():
        path.parent.mkdir(parents=True, exist_ok=True)
        if path in sqlite_sources:
            connection = sqlite3.connect(path)
            connection.execute("CREATE TABLE records (value TEXT)")
            connection.execute("INSERT INTO records(value) VALUES (?)", (value,))
            connection.commit()
            connection.close()
        else:
            path.write_text(value)

    credential_dir = tmp_path / "credential-store"
    credential_dir.mkdir()
    credential_database = credential_dir / "credentials.sqlite3"
    credential_connection = sqlite3.connect(credential_database)
    credential_connection.execute("PRAGMA journal_mode=WAL")
    credential_connection.execute(
        "CREATE TABLE metadata (value TEXT)")
    credential_connection.execute(
        "INSERT INTO metadata(value) VALUES (?)", ("synthetic-row",))
    credential_connection.commit()
    (credential_dir / "sealed-credential.bin").write_bytes(b"ciphertext")
    key_store = tmp_path / "application-keys.sqlite3"
    connection = sqlite3.connect(key_store)
    connection.execute("CREATE TABLE keys (verifier TEXT)")
    connection.execute("INSERT INTO keys(verifier) VALUES (?)", ("opaque-verifier",))
    connection.commit()
    connection.close()
    Path(str(key_store) + ".revocations").write_text("opaque-revocations")
    ledger = tmp_path / "spend-ledger.sqlite3"
    connection = sqlite3.connect(ledger)
    connection.execute("CREATE TABLE ledger (record TEXT)")
    connection.execute("INSERT INTO ledger(record) VALUES (?)", ("synthetic-entry",))
    connection.commit()
    connection.close()
    health = tmp_path / "credential-health.json"
    health.write_text("synthetic-health")

    for name in (
            "LOCUS_LEDGER_PATH", "LOCUS_CREDENTIAL_HEALTH_FILE",
            "LOCUS_CREDENTIAL_STORE_DIR", "LOCUS_CLIENT_KEY_STORE",
            "LOCUS_BATCH_JOB_STORE_PATH", "LOCUS_DASHBOARD_ADMIN_FILE",
            "LOCUS_DASHBOARD_INDEX_PATH", "LOCUS_LOG_FILE",
            "LOCUS_CREDENTIAL_MANAGER", "XDG_STATE_HOME", "XDG_CONFIG_HOME"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("HOME", str(tmp_path / "home"))
    monkeypatch.setenv("LOCUS_STATE_DIR", str(state))
    monkeypatch.setenv("LOCUS_CONFIG_FILE", str(config))
    monkeypatch.setenv("LOCUS_CLIENT_KEY_STORE", str(key_store))
    monkeypatch.setenv("LOCUS_LEDGER_PATH", str(ledger))
    monkeypatch.setenv("LOCUS_CREDENTIAL_HEALTH_FILE", str(health))
    monkeypatch.setenv("LOCUS_CREDENTIAL_MANAGER", "1")
    monkeypatch.setenv("LOCUS_CREDENTIAL_STORE_DIR", str(credential_dir))

    rows = discover_state_sources()
    domains = {row["domain"] for row in rows}
    assert {
        "gateway_config", "operator", "deployment", "batch",
        "dashboard_admin", "dashboard_telemetry", "request_log",
        "accounting", "credential_health", "client_keys",
        "client_key_revocations", "credential_store",
    } <= domains
    serialized = json.dumps(rows, sort_keys=True)
    assert "synthetic-status-never-print" not in serialized
    assert "opaque-verifier" not in serialized
    assert "ciphertext" not in serialized
    assert any(row["relative_path"] == "old.json" for row in rows)
    assert not any(row["relative_path"].endswith(("-wal", "-shm"))
                   for row in rows)
    credential_connection.close()
    snapshot = tmp_path / "complete-snapshot"
    manifest = prepare_state_snapshot(
        rows, snapshot, writers_quiesced=True)
    assert len(manifest["artifacts"]) == len(rows)
    assert verify_state_snapshot(snapshot) == manifest


def test_discovered_inventory_refuses_missing_configured_durable_state(
        tmp_path, monkeypatch):
    from gateway.deployment.state_migration import discover_state_sources

    monkeypatch.setenv("HOME", str(tmp_path / "home"))
    monkeypatch.setenv("LOCUS_STATE_DIR", str(tmp_path / "state"))
    monkeypatch.setenv("LOCUS_LEDGER_PATH", str(tmp_path / "missing-ledger.sqlite3"))
    with pytest.raises(StateMigrationError,
                       match="configured durable state source is missing"):
        discover_state_sources()


def test_migration_cli_owner_parser_requires_numeric_uid_gid():
    from ops.migrate_locus_state import _parse_owner

    assert _parse_owner(None) is None
    assert _parse_owner("997:997") == (997, 997)
    with pytest.raises(StateMigrationError, match="numeric UID:GID"):
        _parse_owner("locus-gateway:locus-gateway")


def test_inventory_cli_discovery_emits_paths_without_file_contents(
        tmp_path, monkeypatch, capsys):
    from ops.migrate_locus_state import main

    state = tmp_path / "state"
    state.mkdir()
    secret = "synthetic-status-never-print"
    (state / "status_secret").write_text(secret + "\n")
    monkeypatch.setenv("HOME", str(tmp_path / "home"))
    monkeypatch.setenv("LOCUS_STATE_DIR", str(state))
    for name in (
            "LOCUS_CONFIG_FILE", "LOCUS_LEDGER_PATH",
            "LOCUS_CREDENTIAL_HEALTH_FILE", "LOCUS_CLIENT_KEY_STORE",
            "LOCUS_CREDENTIAL_MANAGER", "LOCUS_BATCH_JOB_STORE_PATH",
            "LOCUS_DASHBOARD_ADMIN_FILE", "LOCUS_DASHBOARD_INDEX_PATH",
            "LOCUS_LOG_FILE"):
        monkeypatch.delenv(name, raising=False)

    assert main(["inventory", "--discover"]) == 0
    output = capsys.readouterr().out
    assert secret not in output
    rows = json.loads(output)
    assert any(row["relative_path"] == "status_secret" for row in rows)
    assert all(set(row) == {
        "domain", "kind", "source", "relative_path"} for row in rows)
    from ops.migrate_locus_state import _read_inventory
    inventory_file = tmp_path / "discovered-inventory.json"
    inventory_file.write_text(output)
    assert _read_inventory(str(inventory_file)) == rows


def test_discovered_inventory_follows_launcher_legacy_state_selection(
        tmp_path, monkeypatch):
    from gateway.deployment.state_migration import discover_state_sources

    home = tmp_path / "home"
    legacy = home / ".fi-gateway"
    legacy.mkdir(parents=True)
    (legacy / "client_secret").write_text("synthetic-client-credential\n")
    monkeypatch.setenv("HOME", str(home))
    for name in (
            "LOCUS_STATE_DIR", "LOCUS_CONFIG_FILE", "LOCUS_LEDGER_PATH",
            "LOCUS_CREDENTIAL_HEALTH_FILE", "LOCUS_CLIENT_KEY_STORE",
            "LOCUS_CREDENTIAL_MANAGER", "LOCUS_BATCH_JOB_STORE_PATH",
            "LOCUS_DASHBOARD_ADMIN_FILE", "LOCUS_DASHBOARD_INDEX_PATH",
            "LOCUS_LOG_FILE", "XDG_STATE_HOME", "XDG_CONFIG_HOME"):
        monkeypatch.delenv(name, raising=False)

    rows = discover_state_sources()
    credential = next(row for row in rows
                      if row["domain"] == "client_credentials")
    assert credential["source"] == str(legacy / "client_secret")
    assert str(home / ".local" / "state" / "locus") not in {
        row["source"] for row in rows
    }


def test_migration_manifest_never_contains_source_file_contents(tmp_path):
    source = tmp_path / "source"
    source.write_text("SYNTHETIC_SECRET_VALUE_DO_NOT_PRINT")
    snapshot = tmp_path / "prepared"
    manifest = prepare_state_snapshot([{
        "domain": "credentials", "kind": "file", "source": str(source),
        "relative_path": "opaque-store.bin",
    }], snapshot, writers_quiesced=True)
    encoded = json.dumps(manifest)
    assert "SYNTHETIC_SECRET_VALUE_DO_NOT_PRINT" not in encoded
    assert "sha256" in encoded


def test_full_synthetic_durable_state_inventory_round_trips_all_domains(tmp_path):
    domains = {
        "accounting": {"ledger.sqlite3": "sqlite"},
        "client_keys": {
            "application-keys.sqlite3": "sqlite",
            "application-keys.sqlite3.revocations": "file",
        },
        "credential_versions": {"credentials.sqlite3": "sqlite"},
        "credential_health": {"health.json": "file"},
        "batch": {"batch-jobs.sqlite3": "sqlite"},
        "configuration": {"gateway.toml": "file"},
        "administrator": {"dashboard-admin.json": "file"},
        "status": {"status_secret": "file"},
        "deployment": {"transaction.json": "file"},
    }
    inventory = []
    connections = []
    for domain, artifacts in domains.items():
        for filename, kind in artifacts.items():
            source = tmp_path / "source" / domain / filename
            source.parent.mkdir(parents=True, exist_ok=True)
            if kind == "sqlite":
                connections.append(_database(source, [domain + "-row"]))
            else:
                source.write_text("synthetic fixture for " + domain + "\n")
            inventory.append({
                "domain": domain,
                "kind": kind,
                "source": str(source),
                "relative_path": filename,
            })

    snapshot = tmp_path / "full-snapshot"
    try:
        manifest = prepare_state_snapshot(
            inventory, snapshot, writers_quiesced=True)
    finally:
        for connection in connections:
            connection.close()
    assert len(manifest["artifacts"]) == 10
    assert {item["domain"] for item in manifest["artifacts"]} == set(domains)
    applied = apply_state_snapshot(
        snapshot, tmp_path / "candidate-state", writers_quiesced=True)
    assert snapshot.is_dir()
    assert len(verify_state_snapshot(applied)["artifacts"]) == 10
    restored = restore_state_snapshot(
        snapshot, tmp_path / "recovered-state", writers_quiesced=True)
    assert verify_state_snapshot(restored) == manifest
    assert (restored / "client_keys" /
            "application-keys.sqlite3.revocations").read_text() == (
                "synthetic fixture for client_keys\n")


def test_migration_cli_inventory_rehearse_apply_and_restore(tmp_path):
    source = tmp_path / "status_secret"
    source.write_text("SYNTHETIC_SECRET_VALUE_DO_NOT_PRINT")
    inventory = tmp_path / "inventory.json"
    inventory.write_text(json.dumps([{
        "domain": "operator", "kind": "file", "source": str(source),
        "relative_path": "status_secret",
    }]))
    journal = tmp_path / "transaction.json"
    journal.write_text("synthetic fixture only\n")
    script = (Path(__file__).resolve().parents[3] / "ops" /
              "migrate_locus_state.py")

    def run(*arguments):
        return subprocess.run(
            [sys.executable, str(script), *arguments], capture_output=True,
            text=True, check=False)

    listed = run("inventory", "--inventory", str(inventory))
    assert listed.returncode == 0, listed.stderr
    assert "SYNTHETIC_SECRET_VALUE_DO_NOT_PRINT" not in listed.stdout

    snapshot = tmp_path / "snapshot"
    rehearsed = run(
        "rehearse", "--inventory", str(inventory), "--snapshot",
        str(snapshot), "--journal", str(journal), "--writers-quiesced")
    assert rehearsed.returncode == 0, rehearsed.stderr
    assert "SYNTHETIC_SECRET_VALUE_DO_NOT_PRINT" not in rehearsed.stdout

    destination = tmp_path / "applied"
    applied = run(
        "apply", "--snapshot", str(snapshot), "--destination",
        str(destination), "--journal", str(journal), "--writers-quiesced")
    assert applied.returncode == 0, applied.stderr
    restored = run(
        "restore", "--snapshot", str(destination), "--destination",
        str(tmp_path / "restored"), "--journal", str(journal),
        "--writers-quiesced")
    assert restored.returncode == 0, restored.stderr
    assert "SYNTHETIC_SECRET_VALUE_DO_NOT_PRINT" not in (
        rehearsed.stdout + applied.stdout + restored.stdout)


def test_destination_mapping_publishes_canonical_service_paths_loc_d08(tmp_path):
    """LOC-D08: map domain-grouped snapshots to canonical service locations."""
    from gateway.deployment.state_migration import (
        apply_state_to_destinations,
        build_destination_plan,
        build_quiescence_receipt,
        prepare_state_snapshot,
        verify_state_snapshot,
    )

    src = tmp_path / "source"
    src.mkdir(mode=0o700)
    status_secret = src / "status_secret"
    status_secret.write_text("synthetic-status-key\n")
    client_secret = src / "client_secret"
    client_secret.write_text("synthetic-client-key\n")
    models_toml = src / "models.toml"
    models_toml.write_text("[models]\n")
    admin_json = src / "dashboard-admin.json"
    admin_json.write_text('{"accounts":[]}\n')
    req_log = src / "gateway-requests.jsonl"
    req_log.write_text('{"event":"req"}\n')
    ledger = src / "ledger.sqlite3"
    conn = sqlite3.connect(ledger)
    conn.execute("CREATE TABLE usage_events (id INTEGER PRIMARY KEY, cost REAL)")
    conn.execute("INSERT INTO usage_events (cost) VALUES (1.25)")
    conn.commit()
    conn.close()

    sources = [
        {"domain": "operator", "kind": "file", "source": str(status_secret), "relative_path": "status_secret"},
        {"domain": "client_credentials", "kind": "file", "source": str(client_secret), "relative_path": "client_secret"},
        {"domain": "gateway_config", "kind": "file", "source": str(models_toml), "relative_path": "models.toml"},
        {"domain": "accounting", "kind": "sqlite", "source": str(ledger), "relative_path": "ledger.sqlite3"},
        {"domain": "dashboard_admin", "kind": "file", "source": str(admin_json), "relative_path": "dashboard-admin.json"},
        {"domain": "request_log", "kind": "file", "source": str(req_log), "relative_path": "gateway-requests.jsonl"},
    ]
    journal_hash = "a" * 64
    receipt = build_quiescence_receipt(
        journal_sha256=journal_hash,
        expected_pids=[1408, 1423],
        live_writer_pids=[],
        ingress_fenced=True,
        active_requests=0,
        queued_requests=0,
        background_workers_stopped=True,
    )
    snapshot = tmp_path / "snapshot"
    manifest = prepare_state_snapshot(
        sources, snapshot,
        quiescence_receipt=receipt,
        require_quiescence_receipt=True,
        expected_journal_sha256=journal_hash,
    )

    gw_state = tmp_path / "var_lib_locus_gateway"
    dash_state = tmp_path / "var_lib_locus_dashboard"
    cfg_dir = tmp_path / "etc_locus"
    log_dir = tmp_path / "var_log_locus"
    custom_ledger = gw_state / "custom-ledger.sqlite3"

    plan = build_destination_plan(
        manifest,
        gateway_state_dir=gw_state,
        dashboard_state_dir=dash_state,
        config_dir=cfg_dir,
        log_dir=log_dir,
        ledger_path=custom_ledger,
    )
    by_domain = {item["domain"]: item for item in plan}
    assert by_domain["operator"]["destination"] == str(gw_state / "status_secret")
    assert by_domain["client_credentials"]["destination"] == str(gw_state / "client_secret")
    assert by_domain["gateway_config"]["destination"] == str(cfg_dir / "gateway.toml")
    assert by_domain["accounting"]["destination"] == str(custom_ledger)
    assert by_domain["dashboard_admin"]["destination"] == str(dash_state / "dashboard-admin.json")
    assert by_domain["request_log"]["destination"] == str(log_dir / "gateway-requests.jsonl")
    assert by_domain["request_log"]["owner_group"] == "locus-logs"
    assert by_domain["request_log"]["mode"] == 0o640

    applied = apply_state_to_destinations(
        snapshot, plan,
        quiescence_receipt=receipt,
        require_quiescence_receipt=True,
        expected_journal_sha256=journal_hash,
    )
    assert applied["snapshot_preserved"] is True
    assert applied["applied_count"] == 6
    assert (gw_state / "status_secret").read_text() == "synthetic-status-key\n"
    assert (cfg_dir / "gateway.toml").read_text() == "[models]\n"
    assert (dash_state / "dashboard-admin.json").read_text() == '{"accounts":[]}\n'
    assert (log_dir / "gateway-requests.jsonl").read_text() == '{"event":"req"}\n'
    assert custom_ledger.is_file()
    # Original snapshot remains untouched as independent rollback evidence.
    verify_state_snapshot(snapshot)

    # Idempotent re-apply reuses identical destinations.
    reapplied = apply_state_to_destinations(
        snapshot, plan,
        quiescence_receipt=receipt,
        require_quiescence_receipt=True,
        expected_journal_sha256=journal_hash,
    )
    assert all(row["action"] == "reused" for row in reapplied["destinations"])

    # Conflicting destination is refused.
    (cfg_dir / "gateway.toml").write_text("[models]\nchanged = true\n")
    with pytest.raises(StateMigrationError, match="conflicting state file"):
        apply_state_to_destinations(
            snapshot, plan,
            quiescence_receipt=receipt,
            require_quiescence_receipt=True,
            expected_journal_sha256=journal_hash,
        )


def test_quiescence_receipt_required_and_validated_loc_d09(tmp_path):
    """LOC-D09: production migration requires verified transaction-bound quiescence."""
    from gateway.deployment.state_migration import (
        build_quiescence_receipt,
        prepare_state_snapshot,
        verify_quiescence_receipt,
    )

    f = tmp_path / "status_secret"
    f.write_text("synthetic\n")
    sources = [{"domain": "operator", "kind": "file", "source": str(f), "relative_path": "status_secret"}]

    # Bare writers_quiesced=True is refused when receipt is required.
    with pytest.raises(StateMigrationError, match="quiescence receipt"):
        prepare_state_snapshot(
            sources, tmp_path / "snap1",
            writers_quiesced=True,
            require_quiescence_receipt=True,
        )

    # Live writer PIDs, unfenced ingress, or nonzero requests are rejected.
    with pytest.raises(StateMigrationError, match="writers are not verified stopped"):
        build_quiescence_receipt(
            journal_sha256="b" * 64, expected_pids=[100], live_writer_pids=[100],
            ingress_fenced=True, active_requests=0, queued_requests=0,
            background_workers_stopped=True,
        )
    with pytest.raises(StateMigrationError, match="active requests"):
        build_quiescence_receipt(
            journal_sha256="b" * 64, expected_pids=[100], live_writer_pids=[],
            ingress_fenced=True, active_requests=1, queued_requests=0,
            background_workers_stopped=True,
        )
    valid = build_quiescence_receipt(
        journal_sha256="b" * 64, expected_pids=[100], live_writer_pids=[],
        ingress_fenced=True, active_requests=0, queued_requests=0,
        background_workers_stopped=True,
    )
    with pytest.raises(StateMigrationError, match="does not match deployment journal"):
        verify_quiescence_receipt(valid, expected_journal_sha256="c" * 64)


def test_rollback_preserves_new_candidate_writes_loc_d10(tmp_path):
    """LOC-D10: 6-step rollback sequence preserves new durable candidate writes."""
    from gateway.deployment.state_migration import (
        apply_state_to_destinations,
        build_destination_plan,
        build_quiescence_receipt,
        execute_state_preserving_rollback,
        prepare_state_snapshot,
        verify_state_snapshot,
    )

    # 1. Existing pre-cutover state (accounting ledger + client keys + revocations).
    legacy_dir = tmp_path / "legacy"
    legacy_dir.mkdir(mode=0o700)
    legacy_ledger = legacy_dir / "ledger.sqlite3"
    conn = sqlite3.connect(legacy_ledger)
    conn.execute("CREATE TABLE usage_events (id INTEGER PRIMARY KEY, request_id TEXT, cost REAL)")
    conn.execute("INSERT INTO usage_events (request_id, cost) VALUES ('req-pre-1', 0.10)")
    conn.commit()
    conn.close()
    legacy_keys = legacy_dir / "client_keys.sqlite3"
    kconn = sqlite3.connect(legacy_keys)
    kconn.execute("CREATE TABLE client_keys (key_id TEXT PRIMARY KEY, status TEXT)")
    kconn.execute("INSERT INTO client_keys (key_id, status) VALUES ('key-1', 'active')")
    kconn.commit()
    kconn.close()
    legacy_rev = legacy_dir / "client_keys.sqlite3.revocations"
    legacy_rev.write_text('{"revoked":["key-0"]}\n')

    journal_hash = "d" * 64
    quiescence_1 = build_quiescence_receipt(
        journal_sha256=journal_hash, expected_pids=[1408], live_writer_pids=[],
        ingress_fenced=True, active_requests=0, queued_requests=0,
        background_workers_stopped=True,
    )
    pre_snapshot = tmp_path / "pre_cutover_snapshot"
    pre_manifest = prepare_state_snapshot(
        [
            {"domain": "accounting", "kind": "sqlite", "source": str(legacy_ledger), "relative_path": "ledger.sqlite3"},
            {"domain": "client_keys", "kind": "sqlite", "source": str(legacy_keys), "relative_path": "client_keys.sqlite3"},
            {"domain": "client_key_revocations", "kind": "file", "source": str(legacy_rev), "relative_path": "client_keys.sqlite3.revocations"},
        ],
        pre_snapshot,
        quiescence_receipt=quiescence_1,
        require_quiescence_receipt=True,
        expected_journal_sha256=journal_hash,
    )

    # 2. Migrate to candidate destinations.
    cand_gw = tmp_path / "candidate_gw"
    cand_plan = build_destination_plan(pre_manifest, gateway_state_dir=cand_gw)
    apply_state_to_destinations(
        pre_snapshot, cand_plan,
        quiescence_receipt=quiescence_1,
        require_quiescence_receipt=True,
        expected_journal_sha256=journal_hash,
    )

    # 3. Candidate accepts requests and writes NEW accounting, key, and revocation state.
    cand_ledger = cand_gw / "ledger.sqlite3"
    conn = sqlite3.connect(cand_ledger)
    conn.execute("INSERT INTO usage_events (request_id, cost) VALUES ('req-cand-2', 0.42)")
    conn.commit()
    conn.close()
    cand_keys = cand_gw / "client_keys.sqlite3"
    kconn = sqlite3.connect(cand_keys)
    kconn.execute("INSERT INTO client_keys (key_id, status) VALUES ('key-2', 'active')")
    kconn.commit()
    kconn.close()
    cand_rev = cand_gw / "client_keys.sqlite3.revocations"
    cand_rev.write_text('{"revoked":["key-0","key-1"]}\n')

    # 4 & 5. Stop/drain candidate and roll back to rollback release destinations.
    quiescence_2 = build_quiescence_receipt(
        journal_sha256=journal_hash, expected_pids=[9999], live_writer_pids=[],
        ingress_fenced=True, active_requests=0, queued_requests=0,
        background_workers_stopped=True,
    )
    rollback_gw = tmp_path / "rollback_gw"
    rollback_receipt = execute_state_preserving_rollback(
        candidate_state_sources=[
            {"domain": "accounting", "kind": "sqlite", "source": str(cand_ledger), "relative_path": "ledger.sqlite3"},
            {"domain": "client_keys", "kind": "sqlite", "source": str(cand_keys), "relative_path": "client_keys.sqlite3"},
            {"domain": "client_key_revocations", "kind": "file", "source": str(cand_rev), "relative_path": "client_keys.sqlite3.revocations"},
        ],
        rollback_snapshot_path=tmp_path / "post_candidate_snapshot",
        rollback_destination_plan_factory=lambda m: build_destination_plan(
            m, gateway_state_dir=rollback_gw),
        pre_cutover_snapshot_path=pre_snapshot,
        quiescence_receipt=quiescence_2,
        expected_journal_sha256=journal_hash,
    )

    # 6. Verify all new durable records survive in the rollback release!
    assert rollback_receipt["pre_cutover_snapshot_preserved"] is True
    assert rollback_receipt["preserved_sqlite_deltas"]["accounting/ledger.sqlite3"]["usage_events"]["preserved_new_rows"] == 1
    assert rollback_receipt["preserved_sqlite_deltas"]["client_keys/client_keys.sqlite3"]["client_keys"]["preserved_new_rows"] == 1

    rconn = sqlite3.connect(rollback_gw / "ledger.sqlite3")
    rows = rconn.execute("SELECT request_id FROM usage_events ORDER BY id").fetchall()
    rconn.close()
    assert rows == [("req-pre-1",), ("req-cand-2",)]

    rkconn = sqlite3.connect(rollback_gw / "client_keys.sqlite3")
    krows = rkconn.execute("SELECT key_id FROM client_keys ORDER BY key_id").fetchall()
    rkconn.close()
    assert krows == [("key-1",), ("key-2",)]
    assert (rollback_gw / "client_keys.sqlite3.revocations").read_text() == '{"revoked":["key-0","key-1"]}\n'
    # Pre-cutover snapshot remains intact as archive evidence.
    verify_state_snapshot(pre_snapshot)


def test_discover_state_sources_uses_effective_env_file_loc_d11(tmp_path, monkeypatch):
    """LOC-D11: inventory derives paths from serving env file, not operator shell."""
    from gateway.deployment.state_migration import discover_state_sources

    # Clear operator shell env so discovery MUST come from the serving env file.
    for key in ("LOCUS_LEDGER_PATH", "LOCUS_CONFIG_FILE", "LOCUS_PRICES_PATH",
                "LOCUS_STATE_DIR", "LOCUS_LOG_FILE"):
        monkeypatch.delenv(key, raising=False)

    svc_state = tmp_path / "svc_state"
    svc_state.mkdir(mode=0o700)
    svc_cfg = tmp_path / "svc_cfg"
    svc_cfg.mkdir(mode=0o700)

    models_toml = svc_cfg / "models.toml"
    models_toml.write_text("[gateway]\nport = 18769\n")
    prices_json = svc_cfg / "prices.json"
    prices_json.write_text("{}\n")
    ledger = svc_state / "ledger.sqlite3"
    sqlite3.connect(ledger).close()
    req_log = svc_state / "gateway-requests.jsonl"
    req_log.write_text("")
    status_secret = svc_state / "status_secret"
    status_secret.write_text("synthetic\n")

    env_file = svc_cfg / "gateway.env"
    env_file.write_text(
        f"LOCUS_STATE_DIR={svc_state}\n"
        f"LOCUS_CONFIG_FILE={models_toml}\n"
        f"LOCUS_PRICES_PATH={prices_json}\n"
        f"LOCUS_LEDGER_PATH={ledger}\n"
        f"LOCUS_LOG_FILE={req_log}\n"
        "LOCUS_API_KEY=DO_NOT_READ_OR_EXPOSE\n"
    )

    rows = discover_state_sources(env_file=env_file)
    sources = {row["source"] for row in rows}
    assert str(models_toml) in sources
    assert str(prices_json) in sources
    assert str(ledger) in sources
    assert str(req_log) in sources
    assert str(status_secret) in sources
    assert "DO_NOT_READ_OR_EXPOSE" not in json.dumps(rows)

    # Configured-but-missing ledger path is refused instead of silently omitted.
    ledger.unlink()
    with pytest.raises(StateMigrationError, match="configured durable state source is missing"):
        discover_state_sources(env_file=env_file)
