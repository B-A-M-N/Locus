import os
import json
import shutil
import sqlite3
from contextlib import contextmanager

import pytest

from gateway.credentials.client_api_keys import (
    ClientAPIKeyStore, ClientAPIKeyStoreCommitUncertain,
    ClientAPIKeyStoreUnavailable, client_api_key_store,
)
import gateway.credentials.client_api_keys as client_api_keys
import gateway.credentials.sqlite_client_api_keys as sqlite_api_keys
from gateway.credentials.sqlite_client_api_keys import (
    SqliteClientAPIKeyStore, migrate_json_client_api_key_store,
)


def test_sqlite_store_create_verify_rotate_and_revoke(tmp_path):
    path = tmp_path / "keys.sqlite3"
    store = client_api_key_store(str(path))
    assert isinstance(store, SqliteClientAPIKeyStore)
    record, secret = store.create(
        "client-a", ["prod"], ["prod"], max_age_seconds=3600)
    assert store.verify(secret).key_id == record.key_id
    assert secret.encode() not in path.read_bytes()

    restarted = SqliteClientAPIKeyStore(path)
    staged, candidate = restarted.stage_rotation(
        "client-a", ["prod"], record.key_id)
    assert restarted.verify(secret) is not None
    assert restarted.verify(candidate).key_id == staged.key_id
    revoked = restarted.revoke("client-a", staged.key_id)
    assert revoked.revoked_at is not None
    assert SqliteClientAPIKeyStore(path).verify(candidate) is None


def test_sqlite_post_commit_hardening_failure_preserves_one_time_key(
        tmp_path, monkeypatch):
    path = tmp_path / "keys.sqlite3"
    store = SqliteClientAPIKeyStore(path)
    monkeypatch.setattr(
        sqlite_api_keys, "secure_sqlite_companions",
        lambda _path: (_ for _ in ()).throw(OSError("injected hardening failure")),
    )

    with pytest.raises(ClientAPIKeyStoreCommitUncertain) as raised:
        store.create("client-a", ["prod"], ["prod"])

    error = raised.value
    assert error.key is not None
    assert error.secret
    assert error.secret not in str(error)
    assert error.secret not in repr(error)
    monkeypatch.undo()
    recovered = SqliteClientAPIKeyStore(path)
    assert recovered.verify(error.secret).key_id == error.key.key_id


def test_sqlite_commit_error_preserves_one_time_key_for_reconciliation(
        tmp_path, monkeypatch):
    path = tmp_path / "keys.sqlite3"
    store = SqliteClientAPIKeyStore(path)
    real_connection = store._connection

    class CommitThenRaise:
        def __init__(self, connection):
            self._connection = connection

        def __getattr__(self, name):
            return getattr(self._connection, name)

        def commit(self):
            self._connection.commit()
            raise sqlite3.OperationalError("injected lost commit acknowledgement")

    @contextmanager
    def ambiguous_commit():
        with real_connection() as connection:
            yield CommitThenRaise(connection)

    monkeypatch.setattr(store, "_connection", ambiguous_commit)
    with pytest.raises(ClientAPIKeyStoreCommitUncertain) as raised:
        store.create("client-a", ["prod"], ["prod"])

    error = raised.value
    assert error.key is not None
    assert error.secret
    assert error.secret not in str(error)
    assert error.secret not in repr(error)
    monkeypatch.undo()
    recovered = SqliteClientAPIKeyStore(path)
    assert recovered.verify(error.secret).key_id == error.key.key_id


def test_sqlite_immediate_rotation_persists_successor_before_retirement_journal(
        tmp_path, monkeypatch):
    path = tmp_path / "keys.sqlite3"
    store = SqliteClientAPIKeyStore(path)
    predecessor, old_secret = store.create("client-a", ["prod"], ["prod"])
    real_connection = store._connection
    calls = 0

    @contextmanager
    def fail_retirement_database_write_after_journal():
        nonlocal calls
        calls += 1
        # Staging reads once and writes twice; retirement reads once, reads
        # the generation once, then appends its journal before this write.
        if calls == 6:
            raise sqlite3.OperationalError("injected retirement write failure")
        with real_connection() as connection:
            yield connection

    monkeypatch.setattr(store, "_connection",
                        fail_retirement_database_write_after_journal)
    with pytest.raises(ClientAPIKeyStoreCommitUncertain) as raised:
        store.rotate("client-a", ["prod"], key_id=predecessor.key_id)

    error = raised.value
    assert error.key is not None
    assert error.secret
    assert error.secret not in str(error)
    assert error.secret not in repr(error)
    monkeypatch.undo()

    recovered = SqliteClientAPIKeyStore(path)
    assert recovered.verify(old_secret) is None
    assert recovered.verify(error.secret).key_id == error.key.key_id
    lineage = {item.key_id: item for item in recovered.list_keys()}
    assert lineage[predecessor.key_id].successor_key_id == error.key.key_id
    assert lineage[error.key.key_id].predecessor_key_id == predecessor.key_id


def test_sqlite_immediate_rotation_surfaces_candidate_after_lost_retirement_ack(
        tmp_path, monkeypatch):
    path = tmp_path / "keys.sqlite3"
    store = SqliteClientAPIKeyStore(path)
    predecessor, old_secret = store.create("client-a", ["prod"], ["prod"])
    real_connection = store._connection
    calls = 0

    class CommitThenRaise:
        def __init__(self, connection):
            self._connection = connection

        def __getattr__(self, name):
            return getattr(self._connection, name)

        def commit(self):
            self._connection.commit()
            raise sqlite3.OperationalError("injected lost retirement acknowledgement")

    @contextmanager
    def lose_retirement_commit_ack():
        nonlocal calls
        calls += 1
        with real_connection() as connection:
            if calls == 6:
                yield CommitThenRaise(connection)
            else:
                yield connection

    monkeypatch.setattr(store, "_connection", lose_retirement_commit_ack)
    with pytest.raises(ClientAPIKeyStoreCommitUncertain) as raised:
        store.rotate("client-a", ["prod"], key_id=predecessor.key_id)

    error = raised.value
    assert error.key is not None
    assert error.secret
    assert error.secret not in str(error)
    assert error.secret not in repr(error)
    monkeypatch.undo()

    recovered = SqliteClientAPIKeyStore(path)
    assert recovered.verify(old_secret) is None
    assert recovered.verify(error.secret).key_id == error.key.key_id


def test_sqlite_revocation_tombstone_rejects_stale_active_record(tmp_path):
    path = tmp_path / "keys.sqlite3"
    store = SqliteClientAPIKeyStore(path)
    key, secret = store.create("client-a", ["prod"], ["prod"])
    stale = {key.key_id: key}
    store.revoke("client-a", key.key_id)

    store._write(stale)

    assert SqliteClientAPIKeyStore(path).verify(secret) is None
    assert SqliteClientAPIKeyStore(path).list_keys()[0].revoked_at is not None


def test_stale_database_restore_cannot_reactivate_revoked_key(tmp_path):
    path = tmp_path / "keys.sqlite3"
    backup = tmp_path / "before-revoke.sqlite3"
    store = SqliteClientAPIKeyStore(path)
    key, secret = store.create("client-a", ["prod"], ["prod"])
    source = sqlite3.connect(path)
    target = sqlite3.connect(backup)
    try:
        source.backup(target)
    finally:
        source.close()
        target.close()

    store.revoke("client-a", key.key_id)
    for suffix in ("-wal", "-shm"):
        try:
            os.unlink(str(path) + suffix)
        except FileNotFoundError:
            pass
    shutil.copyfile(backup, path)

    restored = SqliteClientAPIKeyStore(path)
    assert restored.verify(secret) is None
    assert restored.list_keys()[0].revoked_at is not None


def test_rolled_back_revocation_journal_rejects_newer_database(tmp_path):
    path = tmp_path / "keys.sqlite3"
    store = SqliteClientAPIKeyStore(path)
    key, _secret = store.create("client-a", ["prod"], ["prod"])
    stale_journal = store.revocation_path.read_bytes()

    store.revoke("client-a", key.key_id)
    store.revocation_path.write_bytes(stale_journal)

    with pytest.raises(ClientAPIKeyStoreUnavailable):
        SqliteClientAPIKeyStore(path)


def test_rotation_journal_binds_successor_and_rejects_stale_pre_stage_database(
        tmp_path):
    path = tmp_path / "keys.sqlite3"
    backup = tmp_path / "before-stage.sqlite3"
    store = SqliteClientAPIKeyStore(path)
    predecessor, old_secret = store.create("client-a", ["prod"], ["prod"])
    source = sqlite3.connect(path)
    target = sqlite3.connect(backup)
    try:
        source.backup(target)
    finally:
        source.close()
        target.close()

    successor, new_secret = store.stage_rotation(
        "client-a", ["prod"], key_id=predecessor.key_id)
    store.retire_rotation("client-a", predecessor.key_id, new_secret)
    rotation_records = [
        json.loads(line) for line in store.revocation_path.read_text().splitlines()
        if line and json.loads(line).get("revoked_by") == "rotation"
    ]
    assert rotation_records[-1]["successor_key_id"] == successor.key_id

    for suffix in ("-wal", "-shm"):
        try:
            os.unlink(str(path) + suffix)
        except FileNotFoundError:
            pass
    shutil.copyfile(backup, path)

    restored = SqliteClientAPIKeyStore(path)
    with pytest.raises(ClientAPIKeyStoreUnavailable):
        restored.verify(old_secret)
    with pytest.raises(ClientAPIKeyStoreUnavailable):
        restored.list_keys()


def test_legacy_rotation_journal_without_successor_id_uses_valid_database_lineage(
        tmp_path):
    path = tmp_path / "keys.sqlite3"
    store = SqliteClientAPIKeyStore(path)
    predecessor, _old_secret = store.create("client-a", ["prod"], ["prod"])
    successor, new_secret = store.stage_rotation(
        "client-a", ["prod"], key_id=predecessor.key_id)
    store.retire_rotation("client-a", predecessor.key_id, new_secret)

    entries = [json.loads(line) for line in store.revocation_path.read_text().splitlines()]
    for entry in entries:
        if entry.get("kind") == "revocation" and entry.get("revoked_by") == "rotation":
            entry.pop("successor_key_id", None)
    store.revocation_path.write_text("".join(
        json.dumps(entry, sort_keys=True, separators=(",", ":")) + "\n"
        for entry in entries))

    recovered = SqliteClientAPIKeyStore(path)
    assert recovered.verify(new_secret).key_id == successor.key_id


def test_rotation_reconciliation_does_not_infer_order_from_wall_clock(
        tmp_path, monkeypatch):
    path = tmp_path / "keys.sqlite3"
    store = SqliteClientAPIKeyStore(path)
    predecessor, _old_secret = store.create("client-a", ["prod"], ["prod"])
    successor, new_secret = store.stage_rotation(
        "client-a", ["prod"], key_id=predecessor.key_id)

    # The clock may step backward after staging; reciprocal committed lineage
    # and operation order, not wall-clock ordering, establish the rotation.
    monkeypatch.setattr(client_api_keys.time, "time",
                        lambda: successor.created_at - 10.0)
    store.retire_rotation("client-a", predecessor.key_id, new_secret)
    monkeypatch.undo()

    assert SqliteClientAPIKeyStore(path).verify(new_secret).key_id == successor.key_id


def test_rotation_uses_one_timestamp_for_successor_expiry_and_retirement(
        tmp_path, monkeypatch):
    path = tmp_path / "keys.sqlite3"
    store = SqliteClientAPIKeyStore(path)
    predecessor, _old_secret = store.create("client-a", ["prod"], ["prod"])
    successor, new_secret = store.stage_rotation(
        "client-a", ["prod"], key_id=predecessor.key_id,
        max_age_seconds=60)
    before_expiry = successor.expires_at - 0.001
    after_expiry = successor.expires_at + 0.001
    values = iter((before_expiry, after_expiry))
    monkeypatch.setattr(client_api_keys.time, "time", lambda: next(values))

    retired = store.retire_rotation("client-a", predecessor.key_id, new_secret)
    monkeypatch.undo()

    assert retired.revoked_at == before_expiry
    assert SqliteClientAPIKeyStore(path).verify(new_secret).key_id == successor.key_id


def test_json_to_sqlite_migration_preserves_verifiers_only(tmp_path):
    source = tmp_path / "legacy.json"
    target = tmp_path / "migrated.sqlite3"
    original = ClientAPIKeyStore(source)
    key, secret = original.create("client-a", ["prod"], ["prod"])
    child, child_secret = original.stage_rotation(
        "client-a", ["prod"], key_id=key.key_id)

    assert migrate_json_client_api_key_store(str(source), str(target)) == 2

    migrated = SqliteClientAPIKeyStore(target)
    assert migrated.verify(secret).key_id == key.key_id
    assert migrated.verify(child_secret).key_id == child.key_id
    migrated_records = {item.key_id: item for item in migrated.list_keys()}
    assert migrated_records[key.key_id].successor_key_id == child.key_id
    assert migrated_records[child.key_id].key_family_id == key.key_family_id
    assert migrated_records[child.key_id].rotation_id == child.rotation_id
    assert secret.encode() not in target.read_bytes()
    with pytest.raises(ClientAPIKeyStoreUnavailable, match="target is not empty"):
        migrate_json_client_api_key_store(str(source), str(target))


def test_sqlite_additively_migrates_pre_lineage_key_table(tmp_path):
    path = tmp_path / "legacy.sqlite3"
    key_id = "1" * 32
    connection = sqlite3.connect(path)
    connection.execute("""
        CREATE TABLE client_keys (
            key_id TEXT PRIMARY KEY, name TEXT NOT NULL,
            verifier TEXT NOT NULL, environments TEXT NOT NULL,
            created_at REAL NOT NULL, expires_at REAL,
            rotation_due_at REAL, revoked_at REAL,
            created_by TEXT NOT NULL, revoked_by TEXT,
            applications TEXT NOT NULL, models TEXT NOT NULL,
            providers TEXT NOT NULL, accounts TEXT NOT NULL
        )
    """)
    connection.execute("""
        INSERT INTO client_keys VALUES(
            ?,?,?,?,?,?,?,?,?,?,?,?,?,?)
    """, (
        key_id, "client-a", "a" * 128, '["prod"]', 1.0,
        None, None, None, "dashboard", None, '["client-a"]',
        "[]", "[]", "[]",
    ))
    connection.commit()
    connection.close()

    migrated = SqliteClientAPIKeyStore(path)
    key = migrated.list_keys()[0]
    assert key.key_id == key_id
    assert key.key_family_id == key_id
    assert key.predecessor_key_id is None
    assert key.successor_key_id is None
    assert key.principal_id == "client-a"
    assert key.rotation_id is None


def test_sqlite_retirement_journal_failure_keeps_staged_successor_usable(
        tmp_path, monkeypatch):
    path = tmp_path / "keys.sqlite3"
    store = SqliteClientAPIKeyStore(path)
    predecessor, old_secret = store.create("client-a", ["prod"], ["prod"])
    successor, new_secret = store.stage_rotation(
        "client-a", ["prod"], key_id=predecessor.key_id)
    real_connection = store._connection
    calls = 0

    @contextmanager
    def fail_database_commit_after_journal():
        nonlocal calls
        calls += 1
        if calls == 3:
            raise sqlite3.OperationalError("injected database failure")
        with real_connection() as connection:
            yield connection

    monkeypatch.setattr(store, "_connection", fail_database_commit_after_journal)
    with pytest.raises(ClientAPIKeyStoreUnavailable):
        store.retire_rotation("client-a", predecessor.key_id, new_secret)

    recovered = SqliteClientAPIKeyStore(path)
    assert recovered.verify(old_secret) is None
    assert recovered.verify(new_secret).key_id == successor.key_id
    lineage = {key.key_id: key for key in recovered.list_keys()}
    assert lineage[predecessor.key_id].successor_key_id == successor.key_id


def test_sqlite_cancel_journal_replay_allows_retrying_rotation(
        tmp_path, monkeypatch):
    path = tmp_path / "keys.sqlite3"
    store = SqliteClientAPIKeyStore(path)
    predecessor, old_secret = store.create("client-a", ["prod"], ["prod"])
    cancelled, cancelled_secret = store.stage_rotation(
        "client-a", ["prod"], key_id=predecessor.key_id)
    real_connection = store._connection
    calls = 0

    @contextmanager
    def fail_database_commit_after_journal():
        nonlocal calls
        calls += 1
        if calls == 3:
            raise sqlite3.OperationalError("injected database failure")
        with real_connection() as connection:
            yield connection

    monkeypatch.setattr(store, "_connection", fail_database_commit_after_journal)
    with pytest.raises(ClientAPIKeyStoreUnavailable):
        store.revoke("client-a", key_id=cancelled.key_id)

    recovered = SqliteClientAPIKeyStore(path)
    assert recovered.verify(old_secret).key_id == predecessor.key_id
    assert recovered.verify(cancelled_secret) is None
    replacement, replacement_secret = recovered.stage_rotation(
        "client-a", ["prod"], key_id=predecessor.key_id)
    assert recovered.verify(replacement_secret).key_id == replacement.key_id


@pytest.mark.parametrize(
    ("partial_generation", "old_key_survives"),
    [(False, True), (True, False)],
)
def test_sqlite_recovers_only_torn_final_journal_record(
        tmp_path, monkeypatch, partial_generation, old_key_survives):
    path = tmp_path / "keys.sqlite3"
    store = SqliteClientAPIKeyStore(path)
    predecessor, old_secret = store.create("client-a", ["prod"], ["prod"])
    successor, new_secret = store.stage_rotation(
        "client-a", ["prod"], key_id=predecessor.key_id)
    real_write = os.write
    journal_path = str(store.revocation_path)

    def short_final_record(fd, payload):
        target = os.readlink(f"/proc/self/fd/{fd}")
        is_journal = target == journal_path
        is_generation = b'"kind":"generation"' in payload
        should_tear = is_journal and (not partial_generation or is_generation)
        if should_tear:
            return real_write(fd, payload[:max(1, len(payload) // 2)])
        return real_write(fd, payload)

    monkeypatch.setattr(os, "write", short_final_record)
    with pytest.raises(ClientAPIKeyStoreUnavailable):
        store.retire_rotation("client-a", predecessor.key_id, new_secret)
    monkeypatch.undo()

    recovered = SqliteClientAPIKeyStore(path)
    assert (recovered.verify(old_secret) is not None) is old_key_survives
    assert recovered.verify(new_secret).key_id == successor.key_id
    assert store.revocation_path.read_bytes().endswith(b"\n")
    recovered_records = {key.key_id: key for key in recovered.list_keys()}
    retired = recovered_records[predecessor.key_id]
    assert (retired.revoked_by == "rotation") is (not old_key_survives)


def test_sqlite_does_not_repair_bad_complete_line_before_torn_suffix(tmp_path):
    path = tmp_path / "keys.sqlite3"
    store = SqliteClientAPIKeyStore(path)
    with store.revocation_path.open("ab") as journal:
        journal.write(b"{bad complete record}\npartial")

    before = store.revocation_path.read_bytes()
    with pytest.raises(ClientAPIKeyStoreUnavailable):
        SqliteClientAPIKeyStore(path)
    assert store.revocation_path.read_bytes() == before


def test_sqlite_preserves_torn_tail_when_database_is_ahead(tmp_path):
    path = tmp_path / "keys.sqlite3"
    store = SqliteClientAPIKeyStore(path)
    store.create("client-a", ["prod"], ["prod"])
    with sqlite3.connect(path) as connection:
        connection.execute(
            "UPDATE store_state SET generation=99 WHERE singleton=1")
    with store.revocation_path.open("ab") as journal:
        journal.write(b"partial")

    before = store.revocation_path.read_bytes()
    with pytest.raises(ClientAPIKeyStoreUnavailable):
        SqliteClientAPIKeyStore(path)
    assert store.revocation_path.read_bytes() == before


def test_json_key_store_paths_keep_legacy_backend(tmp_path):
    path = tmp_path / "keys.json"
    store = client_api_key_store(str(path))
    assert isinstance(store, ClientAPIKeyStore)
    assert not isinstance(store, SqliteClientAPIKeyStore)
