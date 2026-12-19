"""F-05 regression: durable spend-ledger filesystem privacy."""

from __future__ import annotations

import os
import sqlite3
import stat
import threading
import time
from decimal import Decimal

import pytest

from gateway.accounting import SpendQuery, SqliteSpendLedger
from gateway.security.private_files import PrivateFileError
from tests.unit.accounting.test_gateway_runtime_accounting import make_obs


def _mode(path):
    return stat.S_IMODE(os.lstat(path).st_mode)


@pytest.fixture()
def umask():
    old = os.umask(0o022)
    yield lambda value: os.umask(value)
    os.umask(old)


@pytest.mark.parametrize("mask", [0o000, 0o022, 0o077])
def test_new_ledger_private_under_any_umask(tmp_path, umask, mask):
    umask(mask)
    path = tmp_path / "a" / "b" / "ledger.db"
    ledger = SqliteSpendLedger(str(path))
    try:
        ledger.record_observation(make_obs(), Decimal("0.10"), "2026-03")
        assert _mode(path) == 0o600
        assert _mode(path.parent) == 0o700
        wal = str(path) + "-wal"
        assert os.path.exists(wal), "WAL companion should exist while open"
        assert _mode(wal) == 0o600
        shm = str(path) + "-shm"
        if os.path.exists(shm):
            assert _mode(shm) == 0o600
    finally:
        ledger.close()


def test_existing_permissive_file_is_migrated_and_data_preserved(tmp_path, umask):
    umask(0o022)
    path = tmp_path / "ledger.db"
    first = SqliteSpendLedger(str(path))
    first.record_observation(make_obs(), Decimal("0.10"), "2026-03")
    first.close()
    os.chmod(path, 0o644)
    reopened = SqliteSpendLedger(str(path))
    try:
        assert _mode(path) == 0o600
        assert reopened.sum_spend(SpendQuery()) == Decimal("0.10")
    finally:
        reopened.close()


def test_existing_shared_parent_is_not_chmodded(tmp_path):
    parent = tmp_path / "shared"
    parent.mkdir()
    os.chmod(parent, 0o755)
    ledger = SqliteSpendLedger(str(parent / "ledger.db"))
    ledger.close()
    assert _mode(parent) == 0o755
    assert _mode(parent / "ledger.db") == 0o600


def test_symlink_target_refused(tmp_path):
    real = tmp_path / "real.db"
    real.write_bytes(b"")
    link = tmp_path / "ledger.db"
    link.symlink_to(real)
    with pytest.raises(PrivateFileError):
        SqliteSpendLedger(str(link))


def test_dangling_symlink_not_followed(tmp_path):
    link = tmp_path / "ledger.db"
    link.symlink_to(tmp_path / "victim.db")
    with pytest.raises(OSError):
        SqliteSpendLedger(str(link))
    assert not (tmp_path / "victim.db").exists()


def test_world_writable_parent_without_sticky_refused(tmp_path):
    parent = tmp_path / "open"
    parent.mkdir()
    os.chmod(parent, 0o777)
    with pytest.raises(PrivateFileError):
        SqliteSpendLedger(str(parent / "ledger.db"))


def test_non_regular_file_refused(tmp_path):
    directory = tmp_path / "ledger.db"
    directory.mkdir()
    with pytest.raises(OSError):
        SqliteSpendLedger(str(directory))


def test_concurrent_opens_and_restart_keep_reservations(tmp_path, umask):
    umask(0o022)
    path = str(tmp_path / "p" / "ledger.db")
    errors = []
    ledgers = []

    def open_one():
        try:
            ledgers.append(SqliteSpendLedger(path))
        except Exception as exc:  # pragma: no cover
            errors.append(exc)

    threads = [threading.Thread(target=open_one) for _ in range(6)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert not errors
    ledgers[0].note_dispatch("attempt-1", provider="p", account="a")
    for ledger in ledgers:
        ledger.close()
    assert _mode(path) == 0o600
    restarted = SqliteSpendLedger(path)
    try:
        assert "attempt-1" in restarted.reconcile_unsettled()
        assert restarted.attempt_state("attempt-1") == "uncertain"
    finally:
        restarted.close()


def test_wal_setup_waits_for_transient_database_lock(tmp_path):
    path = str(tmp_path / "ledger.db")
    blocker = sqlite3.connect(path)
    blocker.execute("CREATE TABLE lock_probe (value INTEGER)")
    blocker.commit()
    blocker.execute("BEGIN IMMEDIATE")
    opened = []
    errors = []
    started = threading.Event()

    def open_ledger():
        started.set()
        try:
            opened.append(SqliteSpendLedger(path))
        except Exception as exc:
            errors.append(exc)

    thread = threading.Thread(target=open_ledger)
    try:
        thread.start()
        assert started.wait(1)
        time.sleep(0.1)
        assert thread.is_alive()
    finally:
        blocker.rollback()
        blocker.close()
        thread.join(6)
    assert not thread.is_alive()
    assert not errors
    assert len(opened) == 1
    opened[0].close()


def test_in_memory_unaffected():
    ledger = SqliteSpendLedger(in_memory=True)
    ledger.close()
