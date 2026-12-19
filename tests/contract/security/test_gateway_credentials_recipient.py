"""SeqPass recipient socket and managed credential rotation coverage."""

from __future__ import annotations

import json
import os
import stat
import socket
import subprocess
import threading
from pathlib import Path

import pytest

from gateway.credentials.manager import CredentialManager
from gateway.credentials.recipient import CredentialRecipient
from gateway.credentials.store import MemoryCredentialStore
from gateway.credentials import runtime_store


pytestmark = pytest.mark.skipif(not hasattr(socket, "AF_UNIX"), reason="requires Unix sockets")


@pytest.fixture
def tmp_path():
    """Trusted parent for credential-recipient socket tests.

    Production _validate_parent fails closed when any parent component is
    group/other writable. The Hermes scratch TMPDIR ancestor
    (~/.hermes/cache, 0775) violates that contract, so default pytest tmp
    dirs fail for environmental reasons, not product defects. Build the
    fixture under /tmp (1777 sticky-safe) with an euid-owned 0700 root so
    every parent is trusted. Untrusted-parent rejection is still tested
    explicitly by the P1-06 mode-downgrade/symlink-swap cases.
    """
    import shutil
    import tempfile

    root = Path(tempfile.mkdtemp(prefix="locus-test-", dir="/tmp"))
    os.chmod(root, 0o700)
    try:
        yield root
    finally:
        shutil.rmtree(root, ignore_errors=True)



def _request(path: str, payload: dict) -> dict:
    client = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    client.settimeout(3)
    try:
        client.connect(path)
        client.sendall(json.dumps(payload).encode("utf-8") + b"\n")
        chunks = bytearray()
        while not chunks.endswith(b"\n"):
            block = client.recv(4096)
            if not block:
                break
            chunks.extend(block)
        return json.loads(chunks.decode("utf-8"))
    finally:
        client.close()


def _raw_request(path: str, data: bytes) -> bytes:
    """Send raw bytes and return the raw response line (P1-06 probes)."""
    client = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    client.settimeout(3)
    try:
        client.connect(path)
        client.sendall(data)
        chunks = bytearray()
        while not chunks.endswith(b"\n"):
            block = client.recv(4096)
            if not block:
                break
            chunks.extend(block)
        return bytes(chunks)
    finally:
        client.close()


def _bind_hook(monkeypatch, callback):
    """Run `callback` inside socket.bind (i.e. between validation and bind)."""
    real_bind = socket.socket.bind

    def hooked(self, address):
        callback()
        return real_bind(self, address)

    monkeypatch.setattr(socket.socket, "bind", hooked)


def test_seqpass_apply_rotate_retry_and_readonly_reconcile(tmp_path):
    manager = CredentialManager(MemoryCredentialStore())
    path = str(tmp_path / "recipient.sock")
    try:
        receiver = CredentialRecipient(manager, path, {os.geteuid()})
    except PermissionError as exc:
        pytest.skip(f"sandbox blocks local Unix socket bind: {exc}")
    try:
        first = {
            "op": "apply", "operation_id": "handoff-1",
            "provider": "openrouter", "account": "primary",
            "credential": "synthetic-key-one",
        }
        applied = _request(path, first)
        assert applied["ok"] is True
        assert applied["applied"] is True
        assert applied["changed"] is True
        assert applied["version"] == 1

        duplicate = _request(path, first)
        assert duplicate["ok"] is True
        assert duplicate["changed"] is False
        assert duplicate["credential_id"] == applied["credential_id"]

        other_account = _request(path, {
            **first, "operation_id": "handoff-other-account",
            "account": "production", "credential": "synthetic-production-key",
        })
        assert other_account["credential_id"] != applied["credential_id"]
        other_provider = _request(path, {
            **first, "operation_id": "handoff-other-provider",
            "provider": "anthropic", "credential": "synthetic-anthropic-key",
        })
        assert other_provider["credential_id"] != applied["credential_id"]

        check_old = _request(path, {**first, "op": "reconcile"})
        assert check_old["applied"] is True
        assert check_old["changed"] is False

        rotated = _request(path, {
            **first, "operation_id": "handoff-2", "credential": "synthetic-key-two",
        })
        assert rotated["applied"] is True
        assert rotated["changed"] is True
        assert rotated["credential_id"] == applied["credential_id"]
        assert rotated["version"] == 2

        stale = _request(path, {**first, "op": "reconcile"})
        assert stale["applied"] is False
        assert stale["credential_id"] == rotated["credential_id"]
        assert manager.select("openrouter", "primary").version == 2
        assert manager.select("openrouter", "production") is not None
        assert manager.select("anthropic", "primary") is not None
        assert "synthetic-key" not in json.dumps(applied)
    finally:
        receiver.close()


def test_seqpass_hardened_policy_blocks_unverified_credential_change(tmp_path):
    manager = CredentialManager(MemoryCredentialStore())
    path = str(tmp_path / "recipient.sock")
    receiver = CredentialRecipient(
        manager, path, {os.geteuid()},
        require_provider_validation=lambda: True,
    )
    try:
        blocked = _request(path, {
            "op": "apply", "operation_id": "hardened-apply-1",
            "provider": "openrouter", "account": "primary",
            "credential": "synthetic-hardened-key",
        })
        assert blocked == {"ok": False,
                           "error": "provider_validation_required"}
        assert manager.select("openrouter", "primary") is None

        # Reconciliation is read-only and remains available.
        reconcile = _request(path, {
            "op": "reconcile", "operation_id": "hardened-apply-1",
            "provider": "openrouter", "account": "primary",
            "credential": "synthetic-hardened-key",
        })
        assert reconcile["ok"] is True
        assert reconcile["applied"] is False
    finally:
        receiver.close()


def test_native_dashboard_rotation_uses_recipient_socket_and_returns_metadata(tmp_path):
    from gateway.credentials.providers import (
        ProviderCredentialAdapter, ProviderRegistry, ValidationOutcome,
    )

    class ValidatingAdapter(ProviderCredentialAdapter):
        provider_id = "test-provider"

        def supports_validate(self):
            return True

        def validate(self, record, secret):
            assert secret is not None and secret.reveal() in {
                "synthetic-new-key", "synthetic-initial-key"}
            return ValidationOutcome(True, True, "provider confirmed key")

    registry = ProviderRegistry()
    registry.register_adapter(ValidatingAdapter())
    manager = CredentialManager(MemoryCredentialStore(), registry)
    manager.register("test-provider", "primary", "synthetic-old-key")
    from gateway.credentials.rotation_policy import RotationPolicy
    path = str(tmp_path / "recipient.sock")
    receiver = CredentialRecipient(
        manager, path, {os.geteuid()},
        require_provider_validation=lambda: True,
        rotation_policy_for=lambda provider, account: RotationPolicy(
            max_age_seconds=3600, renew_before_expiry_seconds=300,
            validation_timeout_seconds=3, drain_timeout_seconds=0),
    )
    try:
        result = _request(path, {
            "op": "rotate", "provider": "test-provider", "account": "primary",
            "credential": "synthetic-new-key",
        })
        assert result["ok"] is True
        assert result["success"] is True
        assert result["validation_performed"] is True
        assert result["credential"]["version"] == 2
        assert result["credential"]["expires_at"] is not None
        assert "synthetic-new-key" not in json.dumps(result)
        assert manager.select("test-provider", "primary").version == 2
        initial = _request(path, {
            "op": "rotate", "provider": "test-provider", "account": "secondary",
            "credential": "synthetic-initial-key",
        })
        assert initial["success"] is True
        assert initial["credential"]["version"] == 1
        assert manager.select("test-provider", "secondary").version == 1
    finally:
        receiver.close()


def test_seqpass_replay_reports_replayed_flag(tmp_path):
    manager = CredentialManager(MemoryCredentialStore())
    path = str(tmp_path / "recipient.sock")
    try:
        receiver = CredentialRecipient(manager, path, {os.geteuid()})
    except PermissionError as exc:
        pytest.skip(f"sandbox blocks local Unix socket bind: {exc}")
    try:
        first = {
            "op": "apply", "operation_id": "replay-1",
            "provider": "openrouter", "account": "primary",
            "credential": "synthetic-key-one",
        }
        applied = _request(path, first)
        assert applied["ok"] is True
        assert applied["replayed"] is False
        assert applied["version"] == 1

        duplicate = _request(path, first)
        assert duplicate["ok"] is True
        assert duplicate["applied"] is True
        assert duplicate["changed"] is False
        assert duplicate["replayed"] is True
        assert duplicate["version"] == 1
        assert duplicate["credential_id"] == applied["credential_id"]
        assert manager.select("openrouter", "primary").version == 1
    finally:
        receiver.close()


def test_seqpass_conflicting_operation_id_is_rejected(tmp_path):
    manager = CredentialManager(MemoryCredentialStore())
    path = str(tmp_path / "recipient.sock")
    try:
        receiver = CredentialRecipient(manager, path, {os.geteuid()})
    except PermissionError as exc:
        pytest.skip(f"sandbox blocks local Unix socket bind: {exc}")
    try:
        first = {
            "op": "apply", "operation_id": "conflict-1",
            "provider": "openrouter", "account": "primary",
            "credential": "synthetic-key-one",
        }
        applied = _request(path, first)
        assert applied["ok"] is True

        # Same operation id, different credential: a conflicting replay,
        # never a silent rotation.
        clash = _request(path, {**first, "credential": "synthetic-key-EVIL"})
        assert clash["ok"] is False
        assert clash["error"] == "conflicting_operation"
        assert manager.select("openrouter", "primary").version == 1

        # Same id, different destination: also a conflict.
        moved = _request(path, {
            **first, "account": "production",
            "credential": "synthetic-key-one",
        })
        assert moved["ok"] is False
        assert moved["error"] == "conflicting_operation"
        assert manager.select("openrouter", "production") is None

        # The original operation still replays cleanly afterwards.
        again = _request(path, first)
        assert again["ok"] is True
        assert again["replayed"] is True
        assert again["version"] == 1
    finally:
        receiver.close()


def test_seqpass_reconcile_returns_durable_outcome_without_mutation(tmp_path):
    manager = CredentialManager(MemoryCredentialStore())
    path = str(tmp_path / "recipient.sock")
    try:
        receiver = CredentialRecipient(manager, path, {os.geteuid()})
    except PermissionError as exc:
        pytest.skip(f"sandbox blocks local Unix socket bind: {exc}")
    try:
        base = {"provider": "openrouter", "account": "primary"}
        one = _request(path, {
            "op": "apply", "operation_id": "rec-1",
            "credential": "synthetic-key-one", **base})
        assert one["applied"] is True
        two = _request(path, {
            "op": "apply", "operation_id": "rec-2",
            "credential": "synthetic-key-two", **base})
        assert two["version"] == 2

        stale = _request(path, {
            "op": "reconcile", "operation_id": "rec-1",
            "credential": "synthetic-key-one", **base})
        assert stale["applied"] is False
        assert stale["credential_id"] == two["credential_id"]
        assert stale["version"] == 2
        current = _request(path, {
            "op": "reconcile", "operation_id": "rec-2",
            "credential": "synthetic-key-two", **base})
        assert current["applied"] is True
        assert current["changed"] is False
        # Reconcile never mutates: still exactly version 2.
        assert manager.select("openrouter", "primary").version == 2
    finally:
        receiver.close()


def test_seqpass_concurrent_conflicting_operations_serialize(tmp_path):
    import threading
    manager = CredentialManager(MemoryCredentialStore())
    path = str(tmp_path / "recipient.sock")
    try:
        receiver = CredentialRecipient(manager, path, {os.geteuid()})
    except PermissionError as exc:
        pytest.skip(f"sandbox blocks local Unix socket bind: {exc}")
    try:
        base = {"op": "apply", "operation_id": "race-1",
                "provider": "openrouter", "account": "primary"}
        results = {}
        barrier = threading.Barrier(2)

        def send(tag, credential):
            barrier.wait()
            results[tag] = _request(
                path, {**base, "credential": credential})

        threads = [
            threading.Thread(target=send, args=("a", "synthetic-key-A")),
            threading.Thread(target=send, args=("b", "synthetic-key-B")),
        ]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        oks = [tag for tag, res in results.items() if res["ok"] is True]
        conflicts = [tag for tag, res in results.items()
                     if res.get("error") == "conflicting_operation"]
        # Exactly one payload wins the slot; the other is a conflict.
        assert len(oks) == 1 and len(conflicts) == 1
        record = manager.select("openrouter", "primary")
        assert record is not None and record.version == 1
    finally:
        receiver.close()


def test_seqpass_failed_promotion_retries_cleanly(tmp_path, monkeypatch):
    manager = CredentialManager(MemoryCredentialStore())
    path = str(tmp_path / "recipient.sock")
    try:
        receiver = CredentialRecipient(manager, path, {os.geteuid()})
    except PermissionError as exc:
        pytest.skip(f"sandbox blocks local Unix socket bind: {exc}")
    try:
        payload = {
            "op": "apply", "operation_id": "crash-1",
            "provider": "openrouter", "account": "primary",
            "credential": "synthetic-key-one",
        }
        real_stage = manager.stage_candidate
        calls = []

        def fail_once(*args, **kwargs):
            calls.append(1)
            if len(calls) == 1:
                raise IOError("store unavailable mid-promotion")
            return real_stage(*args, **kwargs)

        monkeypatch.setattr(manager, "stage_candidate", fail_once)
        failed = _request(path, payload)
        assert failed["ok"] is False
        # Nothing was recorded: the retry applies exactly one version.
        retried = _request(path, payload)
        assert retried["ok"] is True
        assert retried["applied"] is True
        assert retried["changed"] is True
        assert retried["version"] == 1
        assert manager.select("openrouter", "primary").version == 1
    finally:
        receiver.close()


def test_seqpass_unauthorized_destination_rejected(tmp_path):
    manager = CredentialManager(MemoryCredentialStore())
    path = str(tmp_path / "recipient.sock")
    try:
        receiver = CredentialRecipient(
            manager, path, {os.geteuid()},
            allowed_targets={("openrouter", "primary")})
    except PermissionError as exc:
        pytest.skip(f"sandbox blocks local Unix socket bind: {exc}")
    try:
        ok = _request(path, {
            "op": "apply", "operation_id": "dst-1",
            "provider": "openrouter", "account": "primary",
            "credential": "synthetic-key-one",
        })
        assert ok["ok"] is True
        denied = _request(path, {
            "op": "apply", "operation_id": "dst-2",
            "provider": "openrouter", "account": "production",
            "credential": "synthetic-key-other",
        })
        assert denied == {"ok": False, "error": "unauthorized_destination"}
        assert manager.select("openrouter", "production") is None
    finally:
        receiver.close()


def test_seqpass_targets_parser():
    from gateway.credentials.recipient import allowed_targets_from_env
    assert allowed_targets_from_env({}) is None
    assert allowed_targets_from_env({"FI_GW_CREDENTIAL_TARGETS": "  "}) is None
    assert allowed_targets_from_env(
        {"FI_GW_CREDENTIAL_TARGETS": "openrouter:primary, anthropic:main"}
    ) == frozenset({("openrouter", "primary"), ("anthropic", "main")})
    for malformed in ("openrouter", "openrouter:", ":primary",
                      "openrouter:primary,anthropic", "openrouter:,:x"):
        try:
            allowed_targets_from_env({"FI_GW_CREDENTIAL_TARGETS": malformed})
        except ValueError:
            pass
        else:
            raise AssertionError(f"malformed targets accepted: {malformed!r}")


def test_seqpass_duplicate_apply_after_restart(tmp_path):
    from gateway.credentials.store import (
        CompositeCredentialStore,
        MemorySecretStore,
        SqliteMetadataStore,
    )
    db = str(tmp_path / "credentials.sqlite3")

    def open_manager():
        store = CompositeCredentialStore(
            MemorySecretStore(), SqliteMetadataStore(db))
        return CredentialManager(store), store

    manager, store = open_manager()
    path = str(tmp_path / "recipient.sock")
    try:
        receiver = CredentialRecipient(manager, path, {os.geteuid()})
    except PermissionError as exc:
        pytest.skip(f"sandbox blocks local Unix socket bind: {exc}")
    try:
        payload = {
            "op": "apply", "operation_id": "restart-1",
            "provider": "openrouter", "account": "primary",
            "credential": "synthetic-key-one",
        }
        applied = _request(path, payload)
        assert applied["ok"] is True and applied["version"] == 1
    finally:
        receiver.close()
        manager.close()
    # Restart with the same durable metadata: the identical retry is a
    # replay (no new version), a conflicting payload is rejected.
    manager2, store2 = open_manager()
    path2 = str(tmp_path / "recipient2.sock")
    try:
        receiver2 = CredentialRecipient(manager2, path2, {os.geteuid()})
    except PermissionError as exc:
        pytest.skip(f"sandbox blocks local Unix socket bind: {exc}")
    try:
        payload = {
            "op": "apply", "operation_id": "restart-1",
            "provider": "openrouter", "account": "primary",
            "credential": "synthetic-key-one",
        }
        replayed = _request(path2, payload)
        assert replayed["ok"] is True
        assert replayed["replayed"] is True
        assert replayed["version"] == 1
        clash = _request(path2, {**payload,
                                 "credential": "synthetic-key-EVIL"})
        assert clash["ok"] is False
        assert clash["error"] == "conflicting_operation"
        assert manager2.select("openrouter", "primary").version == 1
    finally:
        receiver2.close()
        manager2.close()


def test_seqpass_socket_rejects_unregistered_peer_uid(tmp_path):
    manager = CredentialManager(MemoryCredentialStore())
    path = str(tmp_path / "recipient.sock")
    try:
        receiver = CredentialRecipient(manager, path, {os.geteuid() + 1})
    except PermissionError as exc:
        pytest.skip(f"sandbox blocks local Unix socket bind: {exc}")
    try:
        # The server rejects an unregistered UID before reading a request.
        # Read its denial directly instead of racing that close with a send.
        client = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        client.settimeout(3)
        try:
            client.connect(path)
            chunks = bytearray()
            while not chunks.endswith(b"\n"):
                block = client.recv(4096)
                if not block:
                    break
                chunks.extend(block)
            response = json.loads(chunks.decode("utf-8"))
        finally:
            client.close()
        assert response == {"ok": False, "error": "unauthorized_peer"}
        assert manager.select("openrouter", "primary") is None
    finally:
        receiver.close()


def test_live_manager_is_opt_in_durable_and_reused(tmp_path, monkeypatch):
    monkeypatch.delenv("FI_GW_CREDENTIAL_MANAGER", raising=False)
    assert runtime_store.credential_manager_from_env() is None

    monkeypatch.setenv("FI_GW_CREDENTIAL_MANAGER", "1")
    monkeypatch.setenv("FI_GW_CREDENTIAL_STORE_DIR", str(tmp_path / "private-store"))
    monkeypatch.setenv("FI_GW_CREDENTIAL_SECRET_BACKEND", "keyring")
    monkeypatch.setattr(
        runtime_store,
        "open_credential_store",
        lambda *args, **kwargs: (MemoryCredentialStore(), "test-keyring"),
    )
    manager = runtime_store.credential_manager_from_env()
    assert manager is not None
    assert (tmp_path / "private-store").stat().st_mode & 0o777 == 0o700
    assert runtime_store.credential_manager_from_env(manager) is manager


def test_live_manager_refuses_plaintext_and_memory_backends(tmp_path, monkeypatch):
    monkeypatch.setenv("FI_GW_CREDENTIAL_MANAGER", "1")
    monkeypatch.setenv("FI_GW_CREDENTIAL_STORE_DIR", str(tmp_path / "store"))
    for backend in ("plaintext-file", "memory"):
        monkeypatch.setenv("FI_GW_CREDENTIAL_SECRET_BACKEND", backend)
        with pytest.raises(ValueError):
            runtime_store.credential_manager_from_env()


def test_actual_seqpass_go_adapter_round_trips_through_gateway_recipient(tmp_path):
    seqpass_repo = os.environ.get("SEQPASS_REPO", "").strip()
    if not seqpass_repo:
        pytest.skip("set SEQPASS_REPO to run the cross-repo SeqPass integration")
    seqpass_root = Path(seqpass_repo).resolve()
    if not (seqpass_root / "go.mod").is_file():
        pytest.fail("SEQPASS_REPO must point to the SeqPass module root")

    manager = CredentialManager(MemoryCredentialStore())
    socket_path = str(tmp_path / "seqpass-integration.sock")
    try:
        receiver = CredentialRecipient(manager, socket_path, {os.geteuid()})
    except PermissionError as exc:
        pytest.skip(f"sandbox blocks local Unix socket bind: {exc}")
    try:
        env = os.environ.copy()
        env.update({
            "SEQPASS_GATEWAY_INTEGRATION_SOCKET": socket_path,
            "PYTHONDONTWRITEBYTECODE": "1",
        })
        completed = subprocess.run(
            ["go", "test", "-count=1", "./internal/service", "-run",
             "^TestRecipientPullTicketAppliesGatewayCredentialWithoutReturningItToCourier$"],
            cwd=seqpass_root,
            env=env,
            capture_output=True,
            text=True,
            timeout=300,
            check=False,
        )
        assert completed.returncode == 0, (
            f"SeqPass adapter failed against the actual gateway recipient:\n"
            f"stdout:\n{completed.stdout}\nstderr:\n{completed.stderr}"
        )

        record, matches = manager.active_matches(
            "openrouter", "staging", "synthetic-gateway-ticket-key",
        )
        assert record is not None and matches
        assert record.version == 1
        assert record.credential_id
        assert "synthetic-gateway-ticket-key" not in completed.stdout
        assert "synthetic-gateway-ticket-key" not in completed.stderr
    finally:
        receiver.close()


# --- P1-06: credential-recipient filesystem boundary -----------------------


def test_p106_parent_mode_downgraded_at_bind_rejected(tmp_path, monkeypatch):
    """A parent turned world-writable after validation must fail the bind."""
    manager = CredentialManager(MemoryCredentialStore())
    good = tmp_path / "good"
    good.mkdir(mode=0o700)
    sock = str(good / "recipient.sock")
    _bind_hook(monkeypatch, lambda: os.chmod(good, 0o777))
    receiver = None
    try:
        try:
            with pytest.raises(ValueError):
                receiver = CredentialRecipient(manager, sock, {os.geteuid()})
        except PermissionError as exc:
            pytest.skip(f"sandbox blocks local Unix socket bind: {exc}")
    finally:
        os.chmod(good, 0o700)
        if receiver is not None:
            receiver.close()
    with pytest.raises(OSError):
        _request(sock, {"op": "reconcile", "operation_id": "x",
                        "provider": "openrouter", "account": "primary",
                        "credential": "synthetic-key-one"})


def test_p106_symlink_swap_between_validation_and_bind_rejected(
        tmp_path, monkeypatch):
    """A parent swapped for a symlink mid-bind must fail, leaving no socket."""
    manager = CredentialManager(MemoryCredentialStore())
    good = tmp_path / "good"
    good.mkdir(mode=0o700)
    evil = tmp_path / "evil"
    evil.mkdir(mode=0o700)
    sock = str(good / "recipient.sock")

    def swap():
        os.rename(good, tmp_path / "good_orig")
        os.symlink(evil, good)

    _bind_hook(monkeypatch, swap)
    receiver = None
    try:
        try:
            with pytest.raises(ValueError):
                receiver = CredentialRecipient(manager, sock, {os.geteuid()})
        except PermissionError as exc:
            pytest.skip(f"sandbox blocks local Unix socket bind: {exc}")
    finally:
        if receiver is not None:
            receiver.close()
    assert not (evil / "recipient.sock").exists() or not (
        evil / "recipient.sock").is_socket()


def test_p106_socket_identity_pinned_and_mode_hardened(tmp_path):
    manager = CredentialManager(MemoryCredentialStore())
    sock = str(tmp_path / "recipient.sock")
    try:
        receiver = CredentialRecipient(manager, sock, {os.geteuid()})
    except PermissionError as exc:
        pytest.skip(f"sandbox blocks local Unix socket bind: {exc}")
    try:
        info = os.lstat(sock)
        assert stat.S_ISSOCK(info.st_mode)
        assert info.st_uid == os.geteuid()
        assert stat.S_IMODE(info.st_mode) == 0o600
        assert receiver._socket_dev == info.st_dev
        assert receiver._socket_inode == info.st_ino
        assert receiver.server.socket.family == socket.AF_UNIX
    finally:
        receiver.close()
    assert not os.path.lexists(sock)


def test_p106_close_preserves_foreign_file_at_path(tmp_path):
    """close() must unlink only the pinned socket, never a replacement."""
    manager = CredentialManager(MemoryCredentialStore())
    sock = tmp_path / "recipient.sock"
    try:
        receiver = CredentialRecipient(manager, str(sock), {os.geteuid()})
    except PermissionError as exc:
        pytest.skip(f"sandbox blocks local Unix socket bind: {exc}")
    os.rename(sock, tmp_path / "moved.sock")
    sock.write_text("attacker-planted-file")
    receiver.close()
    assert sock.read_text() == "attacker-planted-file"


def test_p106_uid_allowlist_is_strict_and_same_host(tmp_path):
    manager = CredentialManager(MemoryCredentialStore())
    with pytest.raises(ValueError):
        CredentialRecipient(manager, str(tmp_path / "a.sock"), set())
    with pytest.raises(ValueError):
        CredentialRecipient(manager, str(tmp_path / "b.sock"), {-1})
    with pytest.raises(ValueError):
        CredentialRecipient(manager, str(tmp_path / "c.sock"), {"1000"})
    sock = str(tmp_path / "recipient.sock")
    try:
        receiver = CredentialRecipient(manager, sock, {os.geteuid()})
    except PermissionError as exc:
        pytest.skip(f"sandbox blocks local Unix socket bind: {exc}")
    try:
        assert receiver.server.socket.family == socket.AF_UNIX
        assert receiver.allowed_uids == frozenset({os.geteuid()})
    finally:
        receiver.close()


def test_p106_concurrent_socket_creation_single_owner(tmp_path):
    manager = CredentialManager(MemoryCredentialStore())
    sock = str(tmp_path / "recipient.sock")
    try:
        probe = CredentialRecipient(manager, sock, {os.geteuid()})
    except PermissionError as exc:
        pytest.skip(f"sandbox blocks local Unix socket bind: {exc}")
    probe.close()
    outcomes, barrier = {}, threading.Barrier(8)

    def attempt(tag):
        barrier.wait()
        try:
            receiver = CredentialRecipient(manager, sock, {os.geteuid()})
            outcomes[tag] = ("ok", receiver)
        except Exception as exc:  # noqa: BLE001 - racing loser expected
            outcomes[tag] = ("err", type(exc).__name__)

    threads = [threading.Thread(target=attempt, args=(i,)) for i in range(8)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    winners = [tag for tag, (kind, _) in outcomes.items() if kind == "ok"]
    assert len(winners) == 1
    _, winner = outcomes[winners[0]]
    try:
        applied = _request(sock, {
            "op": "apply", "operation_id": "race-bind-1",
            "provider": "openrouter", "account": "primary",
            "credential": "synthetic-key-one",
        })
        assert applied["ok"] is True
    finally:
        winner.close()


def test_p106_malformed_requests_rejected_without_detail(tmp_path):
    manager = CredentialManager(MemoryCredentialStore())
    sock = str(tmp_path / "recipient.sock")
    try:
        receiver = CredentialRecipient(manager, sock, {os.geteuid()})
    except PermissionError as exc:
        pytest.skip(f"sandbox blocks local Unix socket bind: {exc}")
    try:
        secret = "synthetic-malformed-secret-007"
        cases = [
            b"this is not json\n",
            b'["not", "a", "dict"]\n',
            b'{"op": "apply"}\n',
            b'{"op": "apply", "operation_id": "m-1", "provider": "openrouter",'
            b' "account": "primary", "credential": "has\\u0000nul"}\n',
            b'{"op": "drop", "operation_id": "m-2", "provider": "openrouter",'
            b' "account": "primary", "credential": "x"}\n',
            b"\n",
            b"x" * (24 * 1024 + 16) + b"\n",
        ]
        for data in cases:
            raw = _raw_request(sock, data)
            assert raw.endswith(b"\n")
            assert secret.encode() not in raw
            payload = json.loads(raw.decode("utf-8"))
            assert payload["ok"] is False
            assert payload["error"] in (
                "invalid_request", "request_failed")
            assert secret not in json.dumps(payload)
        assert manager.select("openrouter", "primary") is None
    finally:
        receiver.close()


def test_p106_secret_bearing_failure_never_leaks(tmp_path, monkeypatch, caplog):
    manager = CredentialManager(MemoryCredentialStore())
    sock = str(tmp_path / "recipient.sock")
    try:
        receiver = CredentialRecipient(manager, sock, {os.geteuid()})
    except PermissionError as exc:
        pytest.skip(f"sandbox blocks local Unix socket bind: {exc}")
    try:
        secret = "synthetic-bearer-secret-ZZ9"
        operation_id = "leak-probe-1"

        def boom(*args, **kwargs):
            raise RuntimeError(f"backend exploded while storing {secret}")

        monkeypatch.setattr(
            manager, "install_active_idempotent", boom)
        with caplog.at_level("WARNING"):
            response = _request(sock, {
                "op": "apply", "operation_id": operation_id,
                "provider": "openrouter", "account": "primary",
                "credential": secret,
            })
        assert response == {"ok": False, "error": "request_failed"}
        assert secret not in json.dumps(response)
        assert secret not in caplog.text
        assert manager._store.get_operation(operation_id) is None
        audit = json.dumps(manager._store.read_audit(100))
        assert secret not in audit
        assert manager.select("openrouter", "primary") is None
    finally:
        receiver.close()


def test_p106_runtime_store_leaves_process_umask_alone(tmp_path, monkeypatch):
    calls = []
    real_umask = os.umask

    def spy(mask):
        calls.append(mask)
        return real_umask(mask)

    monkeypatch.setenv("FI_GW_CREDENTIAL_MANAGER", "1")
    monkeypatch.setenv(
        "FI_GW_CREDENTIAL_STORE_DIR", str(tmp_path / "store"))
    monkeypatch.setenv("FI_GW_CREDENTIAL_SECRET_BACKEND", "keyring")
    monkeypatch.setattr(
        runtime_store, "open_credential_store",
        lambda *args, **kwargs: (MemoryCredentialStore(), "test-keyring"),
    )
    current = real_umask(0o022)
    real_umask(current)
    monkeypatch.setattr(os, "umask", spy)
    manager = runtime_store.credential_manager_from_env()
    assert manager is not None
    assert calls == []
    assert real_umask(0o022) == current
    real_umask(current)


class TestCredentialManagerSettingsLifecycle:
    """C2-03: the factory reuses a manager only for identical settings."""

    def _memory_factory(self, monkeypatch, calls):
        from gateway.credentials import runtime_store
        from gateway.credentials.store import MemoryCredentialStore

        def _fake_open(*args, **kwargs):
            calls.append(kwargs.get("secret_backend", "auto"))
            return MemoryCredentialStore(), "test-keyring"

        monkeypatch.setattr(
            runtime_store, "open_credential_store", _fake_open)

    def test_backend_change_builds_fresh_manager(self, tmp_path, monkeypatch):
        from gateway.credentials import runtime_store
        calls = []
        self._memory_factory(monkeypatch, calls)
        monkeypatch.setenv("FI_GW_CREDENTIAL_MANAGER", "1")
        monkeypatch.setenv(
            "FI_GW_CREDENTIAL_STORE_DIR", str(tmp_path / "store"))
        monkeypatch.setenv("FI_GW_CREDENTIAL_SECRET_BACKEND", "keyring")
        first = runtime_store.credential_manager_from_env()
        assert first is not None
        assert runtime_store.credential_manager_from_env(first) is first
        monkeypatch.setenv("FI_GW_CREDENTIAL_SECRET_BACKEND", "auto")
        second = runtime_store.credential_manager_from_env(first)
        assert second is not None
        assert second is not first
        assert runtime_store.credential_manager_from_env(second) is second

    def test_store_dir_change_builds_fresh_manager(
            self, tmp_path, monkeypatch):
        from gateway.credentials import runtime_store
        calls = []
        self._memory_factory(monkeypatch, calls)
        monkeypatch.setenv("FI_GW_CREDENTIAL_MANAGER", "1")
        monkeypatch.setenv(
            "FI_GW_CREDENTIAL_STORE_DIR", str(tmp_path / "a"))
        monkeypatch.setenv("FI_GW_CREDENTIAL_SECRET_BACKEND", "keyring")
        first = runtime_store.credential_manager_from_env()
        monkeypatch.setenv(
            "FI_GW_CREDENTIAL_STORE_DIR", str(tmp_path / "b"))
        second = runtime_store.credential_manager_from_env(first)
        assert second is not first

    def test_disable_retires_manager(self, tmp_path, monkeypatch):
        from gateway.credentials import runtime_store
        calls = []
        self._memory_factory(monkeypatch, calls)
        monkeypatch.setenv("FI_GW_CREDENTIAL_MANAGER", "1")
        monkeypatch.setenv(
            "FI_GW_CREDENTIAL_STORE_DIR", str(tmp_path / "store"))
        monkeypatch.setenv("FI_GW_CREDENTIAL_SECRET_BACKEND", "keyring")
        manager = runtime_store.credential_manager_from_env()
        assert manager is not None
        monkeypatch.setenv("FI_GW_CREDENTIAL_MANAGER", "0")
        assert runtime_store.credential_manager_from_env(manager) is None


def test_metadata_database_ownership_is_enforced_where_the_store_opens_it(tmp_path):
    """The metadata file's rule belongs to the store, not to one caller.

    The runtime path used to check that ``credentials.sqlite3`` is a
    recipient-owned regular file while the store's own construction
    point did not, so any other caller could open a metadata database
    this user does not own. The rule now lives where the file is
    opened, and every path that opens the store gets it.
    """
    from gateway.credentials.store import open_credential_store

    store_dir = tmp_path / "store"
    store_dir.mkdir()
    metadata = store_dir / "credentials.sqlite3"

    # A symlink at the metadata path is not a regular file: the store
    # refuses it instead of following it.
    target = tmp_path / "elsewhere.sqlite3"
    target.write_bytes(b"")
    metadata.symlink_to(target)
    with pytest.raises(ValueError):
        open_credential_store(str(store_dir), secret_backend="memory")

    # So is a directory.
    metadata.unlink()
    metadata.mkdir()
    with pytest.raises(ValueError):
        open_credential_store(str(store_dir), secret_backend="memory")
