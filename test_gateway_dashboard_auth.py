"""Security contract tests for local dashboard administrator auth."""
from concurrent.futures import ThreadPoolExecutor
import json
import os
from pathlib import Path
import stat
import tempfile

import pytest

from gateway.dashboard_auth import (
    AdminAccountStore,
    LoginLimiter,
    SessionStore,
    validate_password,
)


PASSWORD = "Cedar7!bridge-lantern-Quartz"


def test_admin_password_is_scrypt_verifier_in_private_atomic_file():
    with tempfile.TemporaryDirectory() as tmp:
        path = Path(tmp) / "state" / "admin.json"
        store = AdminAccountStore(str(path))
        store.create("operator", PASSWORD)
        info = path.stat()
        data = path.read_text(encoding="utf-8")
        record = json.loads(data)
        assert stat.S_IMODE(info.st_mode) == 0o600
        assert stat.S_IMODE(path.parent.stat().st_mode) == 0o700
        assert record["scrypt_n"] == 1 << 14
        assert record["scrypt_r"] == 8
        assert PASSWORD not in data
        assert store.authenticate("operator", PASSWORD)[0] is True
        assert store.authenticate("Operator", PASSWORD)[0] is True
        assert store.authenticate("other", PASSWORD)[0] is False
        assert store.authenticate("operator", "incorrect password") == (False, "")
        with pytest.raises(FileExistsError):
            store.create("second", PASSWORD)


def test_password_change_rotates_revision_and_invalidates_server_session():
    with tempfile.TemporaryDirectory() as tmp:
        store = AdminAccountStore(str(Path(tmp) / "admin.json"))
        store.create("operator", PASSWORD)
        accepted, revision = store.authenticate("operator", PASSWORD)
        assert accepted
        sessions = SessionStore()
        token = sessions.create(revision, "operator")
        assert sessions.actor(token, revision) == "operator"
        assert sessions.validate(token, store.current_revision())
        store.change_password("operator", "Marble9!quiet-valley-October")
        assert not sessions.validate(token, store.current_revision())
        assert store.authenticate("operator", PASSWORD)[0] is False
        assert store.authenticate(
            "operator", "Marble9!quiet-valley-October")[0] is True


def test_admin_enrollment_is_single_winner_across_store_instances():
    with tempfile.TemporaryDirectory() as tmp:
        path = str(Path(tmp) / "admin.json")
        stores = [AdminAccountStore(path), AdminAccountStore(path)]

        def create(index):
            try:
                stores[index].create("operator", PASSWORD)
                return "created"
            except FileExistsError:
                return "already_exists"

        with ThreadPoolExecutor(max_workers=2) as pool:
            outcomes = list(pool.map(create, range(2)))
        assert sorted(outcomes) == ["already_exists", "created"]


def test_password_policy_and_symlink_refusal():
    for password in ("short", "alllowercasepassword", "               "):
        with pytest.raises(ValueError):
            validate_password(password)
    with tempfile.TemporaryDirectory() as tmp:
        target = Path(tmp) / "target"
        target.write_text("{}", encoding="utf-8")
        path = Path(tmp) / "admin.json"
        path.symlink_to(target)
        store = AdminAccountStore(str(path))
        assert store.authenticate("operator", PASSWORD)[0] is False


def test_session_absolute_and_idle_expiration_and_revocation():
    now = [100.0]
    sessions = SessionStore(clock=lambda: now[0])
    token = sessions.create("revision")
    assert sessions.validate(token, "revision")
    now[0] += 29 * 60
    assert sessions.validate(token, "revision")
    now[0] += 31 * 60
    assert not sessions.validate(token, "revision")
    token = sessions.create("revision")
    sessions.revoke(token)
    assert not sessions.validate(token, "revision")
    token = sessions.create("revision")
    sessions.revoke_all()
    assert not sessions.validate(token, "revision")


def test_dashboard_audit_is_private_and_secret_free():
    with tempfile.TemporaryDirectory() as tmp:
        path = Path(tmp) / "admin.json"
        store = AdminAccountStore(str(path))
        store.create("operator", PASSWORD)
        store.record_audit("login_success", actor="operator")
        store.record_audit("login_failure", outcome="failure")
        for action in ("client_api_key_create", "client_api_key_rotate",
                       "client_api_key_revoke", "credential_creation",
                       "batch_cancel"):
            store.record_audit(action, actor="operator")
        audit_path = Path(str(path) + ".audit.jsonl")
        assert stat.S_IMODE(audit_path.stat().st_mode) == 0o600
        records = [json.loads(line) for line in audit_path.read_text().splitlines()]
        assert [record["action"] for record in records] == [
            "login_success", "login_failure", "client_api_key_create",
            "client_api_key_rotate", "client_api_key_revoke",
            "credential_creation", "batch_cancel"]
        assert records[0]["actor"] == "operator"
        assert records[1]["actor"] == "anonymous"
        assert PASSWORD not in audit_path.read_text()
        assert all("token" not in record and "password" not in record
                   for record in records)
def test_login_limiter_bounds_failures_per_peer_and_expires_lockout():
    now = [0.0]
    limiter = LoginLimiter(clock=lambda: now[0])
    key = "127.0.0.1:operator"
    for _ in range(4):
        assert limiter.failure(key) == 0
    assert limiter.failure(key) > 0
    assert limiter.blocked_for(key) > 0
    now[0] += 61
    assert limiter.blocked_for(key) == 0
    limiter.success(key)
    assert limiter.failure(key) == 0
