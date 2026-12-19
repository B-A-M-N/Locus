import errno
import json
import multiprocessing
import os
import stat
import tempfile
from concurrent.futures import ProcessPoolExecutor, ThreadPoolExecutor
from io import BytesIO
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

import pytest

from gateway.credentials.client_api_keys import (
    ClientAPIKeyError,
    ClientAPIKeyStoreCommitUncertain,
    ClientAPIKeyStoreUnavailable,
    ClientAPIKeyStore,
)
from gateway.credentials.sqlite_client_api_keys import SqliteClientAPIKeyStore
from gateway.runtime.handler_control import GatewayControlMixin


def _process_create_key(path, name, barrier):
    barrier.wait(timeout=10)
    store = ClientAPIKeyStore(path)
    store.create(name, ["freeinference"], ["freeinference"])
    return name


def _process_rotate_key_at_barrier(path, name, key_id, barrier, results):
    try:
        barrier.wait(timeout=10)
        store = ClientAPIKeyStore(path)
        store.rotate(name, ["freeinference"], key_id=key_id)
        results.put("rotated")
    except ClientAPIKeyError as exc:
        if "no active key with the requested id" in str(exc):
            results.put("conflict")
        else:
            raise


def _process_revoke_key(path, name, key_id):
    ClientAPIKeyStore(path).revoke(name, key_id=key_id)
    return "revoked"


def _process_rotate_then_exit_without_delivery(path, name):
    store = ClientAPIKeyStore(path)
    store.rotate(name, ["freeinference"])
    # Simulate process death after the atomic replacement but before the
    # caller can deliver the one-time plaintext secret to the operator.
    os._exit(0)


def _process_exit_during_key_store_write(path):
    import gateway.credentials.client_api_keys as key_module

    store = ClientAPIKeyStore(path)
    real_fdopen = os.fdopen

    class ExitDuringWrite:
        def __init__(self, fd, mode):
            self._stream = real_fdopen(fd, mode)

        def __enter__(self):
            return self

        def __exit__(self, *args):
            self._stream.close()

        def write(self, _value):
            os._exit(23)

        def flush(self):
            self._stream.flush()

        def fileno(self):
            return self._stream.fileno()

    key_module.os.fdopen = lambda fd, mode="r", *args, **kwargs: (
        ExitDuringWrite(fd, mode) if mode == "w"
        else real_fdopen(fd, mode, *args, **kwargs))
    store.rotate("muse", ["freeinference"])


def _cached_verifier_process(path, token, connection):
    store = ClientAPIKeyStore(path)
    connection.send(store.verify(token) is not None)
    connection.recv()
    connection.send(store.verify(token) is not None)
    connection.close()


def test_key_is_returned_once_and_only_verifier_is_persisted():
    with tempfile.TemporaryDirectory() as temp:
        path = Path(temp) / "keys.json"
        store = ClientAPIKeyStore(path)
        key, secret = store.create("muse", ["freeinference"], ["freeinference"])

        assert secret.startswith(f"locus_{key.key_id}_")
        assert len(secret.split("_", 2)[2]) == 43
        assert store.verify(secret) == key
        assert secret not in path.read_text()
        assert stat.S_IMODE(path.stat().st_mode) == 0o600
        assert stat.S_IMODE(Path(str(path) + ".lock").stat().st_mode) == 0o600
        assert store.list_keys()[0].public_dict()["name"] == "muse"
        assert "verifier" not in store.list_keys()[0].public_dict()


def test_application_key_expiry_and_rotation_due_are_metadata_only(tmp_path, monkeypatch):
    import gateway.credentials.client_api_keys as keys

    now = [1000.0]
    monkeypatch.setattr(keys.time, "time", lambda: now[0])
    store = ClientAPIKeyStore(tmp_path / "keys.json")
    first, old_secret = store.create(
        "muse", ["prod"], ["prod"], max_age_seconds=100,
        renew_before_seconds=50)

    assert first.expires_at == 1100.0
    assert first.rotation_due_at == 1050.0
    assert not first.public_dict()["rotation_due"]
    assert store.verify(old_secret) == first
    now[0] = 1050.0
    assert store.list_keys()[0].public_dict()["rotation_due"]
    assert store.verify(old_secret) == first

    # Expiry blocks authentication. No replacement plaintext is generated
    # until the operator explicitly stages or rotates a key.
    now[0] = 1100.0
    assert store.verify(old_secret) is None
    assert len(store.list_keys()) == 1
    replacement, new_secret = store.stage_rotation(
        "muse", ["prod"], key_id=first.key_id,
        max_age_seconds=100, renew_before_seconds=50)
    assert store.verify(new_secret) == replacement
    assert replacement.rotation_due_at == 1150.0
    assert old_secret not in (tmp_path / "keys.json").read_text()


def test_rotate_revokes_old_key_and_keeps_scope():
    with tempfile.TemporaryDirectory() as temp:
        store = ClientAPIKeyStore(Path(temp) / "keys.json")
        first, old_secret = store.create(
            "muse", ["freeinference"], ["freeinference", "openrouter"])

        second, new_secret = store.rotate(
            "muse", ["freeinference", "openrouter"])

        assert second.environments == first.environments
        assert store.verify(old_secret) is None
        assert store.verify(new_secret) == second
        assert len([key for key in store.list_keys()
                    if key.name == "muse" and key.revoked_at is None]) == 1


def test_one_shared_identity_or_separate_application_keys():
    with tempfile.TemporaryDirectory() as temp:
        store = ClientAPIKeyStore(Path(temp) / "keys.json")
        _shared, shared_secret = store.create(
            "muse", ["freeinference"], ["freeinference"])
        _separate, separate_secret = store.create(
            "codex", ["freeinference"], ["freeinference"])

        # Multiple tools or provider profiles can use the same Muse secret;
        # separate client names receive distinct credentials and principals.
        assert store.verify(shared_secret).name == "muse"
        assert store.verify(separate_secret).name == "codex"
        assert shared_secret != separate_secret
        with pytest.raises(ClientAPIKeyError, match="already exists"):
            store.create("muse", ["freeinference"], ["freeinference"])


def test_revoke_is_immediate_and_staging_is_never_issuable():
    with tempfile.TemporaryDirectory() as temp:
        store = ClientAPIKeyStore(Path(temp) / "keys.json")
        _key, secret = store.create("muse", ["freeinference"], ["freeinference"])
        store.revoke("muse")
        assert store.verify(secret) is None
        with pytest.raises(ClientAPIKeyError, match="production"):
            store.create("other", ["staging"], ["freeinference", "staging"])
        with pytest.raises(ClientAPIKeyError, match="production"):
            store.create("other", ["meta"], ["freeinference"])


def test_two_store_instances_serialize_concurrent_creates_without_lost_updates():
    with tempfile.TemporaryDirectory() as temp:
        path = Path(temp) / "keys.json"
        stores = [ClientAPIKeyStore(path), ClientAPIKeyStore(path)]

        def issue(index):
            try:
                return stores[index % 2].create(
                    f"app{index}", ["freeinference"], ["freeinference"])[0]
            except ClientAPIKeyError:
                return None

        with ThreadPoolExecutor(max_workers=8) as pool:
            created = list(pool.map(issue, range(20)))
        assert sum(item is not None for item in created) == 20
        assert {key.name for key in stores[0].list_keys()} == {
            f"app{index}" for index in range(20)}


def test_processes_serialize_initialization_and_concurrent_key_creation():
    with tempfile.TemporaryDirectory() as temp:
        path = str(Path(temp) / "keys.json")
        context = multiprocessing.get_context("fork")
        barrier = context.Barrier(4)
        processes = [
            context.Process(
                target=_process_create_key,
                args=(path, f"proc{index}", barrier),
            )
            for index in range(4)
        ]
        for process in processes:
            process.start()
        for process in processes:
            process.join(timeout=15)
        assert all(process.exitcode == 0 for process in processes)
        keys = ClientAPIKeyStore(path).list_keys()
        assert len(keys) == 4
        assert {key.name for key in keys} == {
            f"proc{index}" for index in range(4)}


def test_cross_process_rotate_race_has_one_serialized_winner():
    with tempfile.TemporaryDirectory() as temp:
        path = str(Path(temp) / "keys.json")
        store = ClientAPIKeyStore(path)
        original, old_secret = store.create(
            "muse", ["freeinference"], ["freeinference"])
        context = multiprocessing.get_context("fork")
        barrier = context.Barrier(2)
        results_queue = context.Queue()
        processes = [
            context.Process(
                target=_process_rotate_key_at_barrier,
                args=(path, "muse", original.key_id, barrier, results_queue),
            )
            for _ in range(2)
        ]
        for process in processes:
            process.start()
        for process in processes:
            process.join(timeout=15)
        assert all(process.exitcode == 0 for process in processes)
        results = [results_queue.get(timeout=2) for _ in processes]
        assert sorted(results) == ["conflict", "rotated"]
        active = [key for key in store.list_keys()
                  if key.name == "muse" and key.revoked_at is None]
        assert len(active) == 1
        assert store.verify(old_secret) is None


def test_lost_rotation_response_recovers_by_rotating_visible_active_key():
    with tempfile.TemporaryDirectory() as temp:
        path = str(Path(temp) / "keys.json")
        store = ClientAPIKeyStore(path)
        original, old_secret = store.create(
            "muse", ["freeinference"], ["freeinference"])
        context = multiprocessing.get_context("fork")
        process = context.Process(
            target=_process_rotate_then_exit_without_delivery,
            args=(path, "muse"),
        )
        process.start()
        process.join(timeout=10)

        assert process.exitcode == 0
        assert store.verify(old_secret) is None
        active = [key for key in store.list_keys()
                  if key.name == "muse" and key.revoked_at is None]
        assert len(active) == 1
        assert active[0].key_id != original.key_id

        # The one-time secret from the interrupted process cannot be
        # recovered. The documented recovery is to rotate the visible key
        # once more and deliver this new secret from the live request.
        recovered, recovered_secret = store.rotate(
            "muse", ["freeinference"], key_id=active[0].key_id)
        assert store.verify(recovered_secret) == recovered
        assert store.verify(old_secret) is None


def test_long_lived_verifier_process_observes_cross_process_revocation():
    with tempfile.TemporaryDirectory() as temp:
        path = str(Path(temp) / "keys.json")
        store = ClientAPIKeyStore(path)
        key, secret = store.create(
            "muse", ["freeinference"], ["freeinference"])
        context = multiprocessing.get_context("fork")
        parent, child = context.Pipe()
        verifier = context.Process(
            target=_cached_verifier_process, args=(path, secret, child))
        verifier.start()
        child.close()
        assert parent.recv() is True
        with ProcessPoolExecutor(max_workers=1, mp_context=context) as pool:
            assert pool.submit(
                _process_revoke_key, path, "muse", key.key_id
            ).result(timeout=10) == "revoked"
        parent.send("verify")
        assert parent.recv() is False
        verifier.join(timeout=10)
        assert verifier.exitcode == 0
        parent.close()


def test_application_key_store_rejects_fifo_and_hardlinks(tmp_path):
    path = tmp_path / "keys.json"
    store = ClientAPIKeyStore(path)
    _key, secret = store.create(
        "muse", ["freeinference"], ["freeinference"])
    external = tmp_path / "external.json"
    path.rename(external)
    os.link(external, path)
    os.chmod(external, 0o644)
    with pytest.raises(ClientAPIKeyStoreUnavailable, match="singly linked"):
        store.verify(secret)
    assert stat.S_IMODE(external.stat().st_mode) == 0o644

    path.unlink()
    os.mkfifo(path)
    with pytest.raises(ClientAPIKeyStoreUnavailable, match="regular file"):
        ClientAPIKeyStore(path)


def test_lock_hardlink_is_rejected_without_chmod_side_effect(tmp_path):
    path = tmp_path / "keys.json"
    store = ClientAPIKeyStore(path)
    lock_path = Path(str(path) + ".lock")
    external = tmp_path / "external.lock"
    os.link(lock_path, external)
    os.chmod(external, 0o644)
    with pytest.raises(ClientAPIKeyStoreUnavailable, match="lock is unavailable"):
        ClientAPIKeyStore(path)
    assert stat.S_IMODE(external.stat().st_mode) == 0o644


@pytest.mark.parametrize("unsafe_bits", [
    stat.S_IWGRP, stat.S_IWOTH, stat.S_IWGRP | stat.S_IWOTH,
])
def test_store_rejects_group_or_other_writable_parent(tmp_path, unsafe_bits):
    parent = tmp_path / "unsafe-parent"
    parent.mkdir()
    parent.chmod(0o700 | unsafe_bits)

    with pytest.raises(ClientAPIKeyStoreUnavailable,
                       match="directory must be owned"):
        ClientAPIKeyStore(parent / "keys.json")

    assert not (parent / "keys.json").exists()
    assert not (parent / "keys.json.lock").exists()


def test_store_rejects_parent_owned_by_another_user(tmp_path):
    parent = tmp_path / "foreign-parent"
    parent.mkdir()
    real_fstat = os.fstat

    def foreign_directory_owner(fd):
        info = real_fstat(fd)
        if stat.S_ISDIR(info.st_mode):
            return mock.Mock(st_mode=info.st_mode, st_uid=os.geteuid() + 1)
        return info

    with mock.patch(
            "gateway.credentials.client_api_keys.os.fstat",
            side_effect=foreign_directory_owner):
        with pytest.raises(ClientAPIKeyStoreUnavailable,
                           match="directory must be owned"):
            ClientAPIKeyStore(parent / "keys.json")

    assert not (parent / "keys.json").exists()


def test_store_rejects_final_parent_symlink(tmp_path):
    target = tmp_path / "real-parent"
    target.mkdir()
    parent_link = tmp_path / "parent-link"
    parent_link.symlink_to(target, target_is_directory=True)

    with pytest.raises(ClientAPIKeyStoreUnavailable,
                       match="directory is unavailable"):
        ClientAPIKeyStore(parent_link / "keys.json")

    assert not (target / "keys.json").exists()


def test_post_replace_directory_fsync_failure_returns_visible_secret(tmp_path):
    path = tmp_path / "keys.json"
    store = ClientAPIKeyStore(path)
    real_fsync = os.fsync
    calls = 0

    def fail_directory_fsync(fd):
        nonlocal calls
        calls += 1
        if calls == 2:
            raise OSError("synthetic directory fsync failure")
        return real_fsync(fd)

    with pytest.raises(ClientAPIKeyStoreCommitUncertain) as raised:
        with mock.patch(
            "gateway.credentials.client_api_keys.os.fsync",
            side_effect=fail_directory_fsync,
        ):
            store.create("muse", ["freeinference"], ["freeinference"])
    error = raised.value
    assert error.key is not None
    assert error.secret is not None
    assert error.key == store.verify(error.secret)
    assert error.secret not in str(error)
    assert error.secret not in repr(error)


def test_uncertain_immediate_rotation_returns_new_secret_after_old_revocation(tmp_path):
    path = tmp_path / "keys.json"
    store = ClientAPIKeyStore(path)
    _old_key, old_secret = store.create(
        "muse", ["freeinference"], ["freeinference"])
    real_fsync = os.fsync
    calls = 0

    def fail_directory_fsync(fd):
        nonlocal calls
        calls += 1
        if calls == 2:
            raise OSError("synthetic directory fsync failure")
        return real_fsync(fd)

    with pytest.raises(ClientAPIKeyStoreCommitUncertain) as raised:
        with mock.patch(
            "gateway.credentials.client_api_keys.os.fsync",
            side_effect=fail_directory_fsync,
        ):
            store.rotate("muse", ["freeinference"])
    assert raised.value.secret is not None
    assert store.verify(old_secret) is None
    assert store.verify(raised.value.secret) == raised.value.key


def test_pre_replace_fsync_failure_preserves_old_key(tmp_path):
    path = tmp_path / "keys.json"
    store = ClientAPIKeyStore(path)
    _key, old_secret = store.create(
        "muse", ["freeinference"], ["freeinference"])
    before = path.read_bytes()
    with mock.patch(
        "gateway.credentials.client_api_keys.os.fsync",
        side_effect=OSError("synthetic file fsync failure"),
    ):
        with pytest.raises(ClientAPIKeyStoreUnavailable):
            store.rotate("muse", ["freeinference"])
    assert path.read_bytes() == before
    assert store.verify(old_secret) is not None


def test_enospc_during_temp_write_preserves_old_key_and_cleans_temp(tmp_path):
    path = tmp_path / "keys.json"
    store = ClientAPIKeyStore(path)
    _key, old_secret = store.create(
        "muse", ["freeinference"], ["freeinference"])
    before = path.read_bytes()
    real_fdopen = os.fdopen

    class DiskFullWriter:
        def __init__(self, fd, mode):
            self._stream = real_fdopen(fd, mode)

        def __enter__(self):
            return self

        def __exit__(self, *args):
            self._stream.close()

        def write(self, _value):
            raise OSError(errno.ENOSPC, "synthetic disk full")

        def flush(self):
            self._stream.flush()

        def fileno(self):
            return self._stream.fileno()

    with mock.patch(
            "gateway.credentials.client_api_keys.os.fdopen",
            side_effect=lambda fd, mode="r", *args, **kwargs: (
                DiskFullWriter(fd, mode) if mode == "w"
                else real_fdopen(fd, mode, *args, **kwargs))):
        with pytest.raises(ClientAPIKeyStoreUnavailable):
            store.rotate("muse", ["freeinference"])

    assert path.read_bytes() == before
    assert store.verify(old_secret) is not None
    assert not list(tmp_path.glob(".keys.json.*.tmp"))


def test_process_interruption_during_temp_write_recovers_store_and_cleans_orphan(
        tmp_path):
    path = tmp_path / "keys.json"
    store = ClientAPIKeyStore(path)
    _key, old_secret = store.create(
        "muse", ["freeinference"], ["freeinference"])
    before = path.read_bytes()
    context = multiprocessing.get_context("fork")
    process = context.Process(
        target=_process_exit_during_key_store_write, args=(str(path),))
    process.start()
    process.join(timeout=10)
    if process.is_alive():
        process.kill()
        process.join(timeout=5)
        pytest.fail("interrupted key-store writer did not terminate")

    assert process.exitcode == 23
    assert path.read_bytes() == before
    assert store.verify(old_secret) is not None
    assert list(tmp_path.glob(".keys.json.*.tmp"))

    reopened = ClientAPIKeyStore(path)
    assert reopened.verify(old_secret) is not None
    assert not list(tmp_path.glob(".keys.json.*.tmp"))


def test_fresh_store_restore_procedure_invalidates_pre_restore_keys(tmp_path):
    original_path = tmp_path / "keys.json"
    original_store = ClientAPIKeyStore(original_path)
    _key, old_secret = original_store.create(
        "muse", ["freeinference"], ["freeinference"])
    offline_backup = tmp_path / "keys.json.offline-backup"
    offline_backup.write_bytes(original_path.read_bytes())
    original_store.revoke("muse")
    assert original_store.verify(old_secret) is None

    recovered_path = tmp_path / "keys-reissued.json"
    recovered_store = ClientAPIKeyStore(recovered_path)
    assert recovered_store.verify(old_secret) is None
    _replacement, new_secret = recovered_store.create(
        "muse", ["freeinference"], ["freeinference"])
    assert recovered_store.verify(old_secret) is None
    assert recovered_store.verify(new_secret) is not None
    assert offline_backup.exists()


def test_revoked_records_count_toward_fail_closed_store_limit(tmp_path):
    path = tmp_path / "keys.json"
    store = ClientAPIKeyStore(path)
    with mock.patch(
        "gateway.credentials.client_api_keys._MAX_KEY_RECORDS", 2
    ):
        store.create("first", ["freeinference"], ["freeinference"])
        store.revoke("first")
        store.create("second", ["freeinference"], ["freeinference"])
        with pytest.raises(ClientAPIKeyError, match="record limit"):
            store.create("third", ["freeinference"], ["freeinference"])


def test_malformed_store_fails_closed_instead_of_becoming_empty():
    with tempfile.TemporaryDirectory() as temp:
        path = Path(temp) / "keys.json"
        store = ClientAPIKeyStore(path)
        path.write_text("not-json", encoding="utf-8")
        with pytest.raises(ClientAPIKeyError, match="unreadable or malformed"):
            store.verify("locus_" + "0" * 32 + "_" + "A" * 43)


def test_truncated_store_fails_closed_instead_of_becoming_empty(tmp_path):
    path = tmp_path / "keys.json"
    store = ClientAPIKeyStore(path)
    _key, secret = store.create(
        "muse", ["freeinference"], ["freeinference"])
    path.write_text('{"version":1,"keys":[', encoding="utf-8")

    with pytest.raises(ClientAPIKeyStoreUnavailable,
                       match="unreadable or malformed"):
        store.verify(secret)
    assert path.read_text(encoding="utf-8") == '{"version":1,"keys":['


def test_store_size_limit_rejects_mutations_without_poisoning_existing_data(
        tmp_path):
    path = tmp_path / "keys.json"
    store = ClientAPIKeyStore(path)
    key, secret = store.create(
        "muse", ["freeinference"], ["freeinference"])
    original = path.read_bytes()

    with mock.patch(
        "gateway.credentials.client_api_keys._MAX_STORE_BYTES", len(original)
    ):
        with pytest.raises(ClientAPIKeyError, match="size limit"):
            store.create("codex", ["freeinference"], ["freeinference"])
        with pytest.raises(ClientAPIKeyError, match="size limit"):
            store.revoke("muse", key_id=key.key_id)

    assert path.read_bytes() == original
    assert store.verify(secret) == key


def test_store_size_limit_fails_closed(tmp_path):
    path = tmp_path / "keys.json"
    store = ClientAPIKeyStore(path)
    _key, secret = store.create(
        "muse", ["freeinference"], ["freeinference"])
    with mock.patch("gateway.credentials.client_api_keys._MAX_STORE_BYTES", 1):
        with pytest.raises(ClientAPIKeyStoreUnavailable,
                           match="unreadable or malformed"):
            store.verify(secret)


def test_cached_verification_refuses_a_store_replaced_with_a_symlink():
    with tempfile.TemporaryDirectory() as temp:
        path = Path(temp) / "keys.json"
        store = ClientAPIKeyStore(path)
        _key, secret = store.create(
            "muse", ["freeinference"], ["freeinference"])
        assert store.verify(secret) is not None

        target = Path(temp) / "saved-keys.json"
        path.rename(target)
        path.symlink_to(target)

        with pytest.raises(ClientAPIKeyError, match="regular file|unreadable"):
            store.verify(secret)


def _control_host(path, body=b"", *, authorized=True):
    host = mock.Mock()
    host._authorize_control_endpoint.return_value = authorized
    host._active_config.return_value = SimpleNamespace(
        client_key_store_path=str(path),
        production_environments=("freeinference", "openrouter"),
        client_key_mode="hybrid",
        client_permissions={"muse": (
            "traffic:use", "provider:freeinference", "provider:openrouter",
            "account:freeinference", "account:openrouter", "model:code-fast")},
        client_quotas={"muse": {"max_concurrent_requests": 4}},
        security_profile="compatibility", provider_id="freeinference",
        upstream="https://freeinference.example",
        environment_providers={"freeinference": "freeinference",
                               "openrouter": "openrouter"},
        upstreams={"openrouter": "https://openrouter.example"})
    host.headers = {"Content-Length": str(len(body))}
    host.rfile = BytesIO(body)
    host._send_control_json = mock.Mock()
    host._send_client_error = mock.Mock()
    return host


def test_control_endpoint_create_rotate_revoke_and_list_never_lists_secret():
    with tempfile.TemporaryDirectory() as temp:
        path = Path(temp) / "keys.json"
        body = json.dumps({"name": "muse"}).encode()
        host = _control_host(path, body)
        GatewayControlMixin._handle_client_api_keys(host, "create")
        create_response = host._send_control_json.call_args.args[1]
        secret = create_response["secret"]
        assert create_response["key"]["name"] == "muse"
        assert create_response["key"]["environments"] == [
            "freeinference", "openrouter"]
        assert secret not in path.read_text()

        listed = _control_host(path)
        GatewayControlMixin._handle_client_api_keys(listed, "list")
        list_response = listed._send_control_json.call_args.args[1]
        assert list_response["available"] is True
        assert secret not in json.dumps(list_response)

        rotate_host = _control_host(path, body)
        GatewayControlMixin._handle_client_api_keys(rotate_host, "rotate")
        rotated_secret = rotate_host._send_control_json.call_args.args[1]["secret"]
        store = ClientAPIKeyStore(path)
        assert store.verify(secret) is None
        assert store.verify(rotated_secret) is not None

        revoke_host = _control_host(path, body)
        GatewayControlMixin._handle_client_api_keys(revoke_host, "revoke")
        assert store.verify(rotated_secret) is None


def test_control_endpoint_retires_only_after_successor_possession_proof():
    with tempfile.TemporaryDirectory() as temp:
        path = Path(temp) / "keys.json"
        initial = _control_host(path, json.dumps({"name": "muse"}).encode())
        GatewayControlMixin._handle_client_api_keys(initial, "create")
        original = initial._send_control_json.call_args.args[1]
        original_id, original_secret = original["key"]["key_id"], original["secret"]
        staged = _control_host(path, json.dumps({
            "name": "muse", "key_id": original_id,
        }).encode())
        GatewayControlMixin._handle_client_api_keys(staged, "stage_rotate")
        candidate = staged._send_control_json.call_args.args[1]
        candidate_secret = candidate["secret"]
        store = ClientAPIKeyStore(path)

        wrong_proof = _control_host(path, json.dumps({
            "name": "muse", "key_id": original_id,
            "successor_secret": original_secret,
        }).encode())
        GatewayControlMixin._handle_client_api_keys(
            wrong_proof, "retire_rotation")
        assert wrong_proof._send_client_error.call_args.args[0:2] == (
            400, "invalid_client_api_key_request")
        assert store.verify(original_secret) is not None
        assert store.verify(candidate_secret) is not None

        retire = _control_host(path, json.dumps({
            "name": "muse", "key_id": original_id,
            "successor_secret": candidate_secret,
        }).encode())
        GatewayControlMixin._handle_client_api_keys(retire, "retire_rotation")
        retired = retire._send_control_json.call_args.args[1]["key"]
        assert retired["revoked"] is True
        assert "secret" not in retired
        assert store.verify(original_secret) is None
        assert store.verify(candidate_secret) is not None


def test_client_key_admin_service_owns_creation_policy_orchestration():
    from gateway.runtime.client_key_admin import (
        ClientKeyAdministrationService,
        CreateApplicationKey,
    )

    with tempfile.TemporaryDirectory() as temp:
        path = Path(temp) / "keys.json"
        config = _control_host(path)._active_config.return_value
        store = ClientAPIKeyStore(path)
        service = ClientKeyAdministrationService(config, store)

        command = CreateApplicationKey(
            name="muse",
            environments=("freeinference", "openrouter"),
            models=("code-fast",),
        )
        preview = service.preview_create(command)
        assert preview["valid"] is True
        assert preview["key_restrictions"] == {
            "models": ["code-fast"], "providers": [], "accounts": []}
        assert preview["principals"][0]["name"] == "muse"
        assert preview["principals"][0]["permissions"]
        assert preview["principals"][0]["quotas"]
        assert preview["key_lifetime_seconds"] == getattr(
            config, "client_key_max_age_seconds", None)
        assert store.list_keys() == ()

        key, secret = service.create(command)
        assert store.verify(secret) == key
        assert key.environments == ("freeinference", "openrouter")
        assert secret not in path.read_text()

        config.client_permissions = {"muse": ("traffic:use",)}
        with pytest.raises(ValueError, match="exact model grant"):
            service.create(CreateApplicationKey(
                name="muse",
                environments=("freeinference",),
                models=("code-fast",),
                allow_multiple=True,
            ))
        assert len(store.list_keys()) == 1


def test_key_prerequisite_plan_reports_grant_gaps_without_store_mutation():
    from gateway.runtime.client_key_admin import (
        ClientKeyAdministrationService,
        CreateApplicationKey,
    )

    with tempfile.TemporaryDirectory() as temp:
        path = Path(temp) / "not-created" / "keys.json"
        config = _control_host(path)._active_config.return_value
        config.client_permissions = {}
        config.client_quotas = {}
        config.generation = 7
        service = ClientKeyAdministrationService(config, None)

        plan = service.plan_create(CreateApplicationKey(
            name="shared", environments=("freeinference",),
            applications=("codex", "muse"), models=("code-fast",)))

        assert plan["ready"] is False
        assert plan["blocking_reason"] == (
            "application keys require explicit client permissions")
        assert plan["required_permissions"] == [
            "account:freeinference", "provider:freeinference", "traffic:use"]
        assert plan["missing_permissions"] == plan["required_permissions"]
        assert plan["requires_at_least_one_model_grant"] is True
        assert plan["applications_missing_explicit_permissions"] == []
        assert plan["missing_quota_principals"] == ["shared"]
        assert plan["policy_draft"] == {
            "principal_id": "shared",
            "expected_generation": 7,
            "add_permissions": [
                "account:freeinference", "model:code-fast",
                "provider:freeinference", "traffic:use"],
            "resulting_permissions": [
                "account:freeinference", "model:code-fast",
                "provider:freeinference", "traffic:use"],
            "current_quota": {},
            "quota_requires_operator_choice": True,
            "applied": False,
        }
        assert not path.exists()
        assert not path.parent.exists()


def test_shared_key_labels_do_not_create_principal_grant_or_quota_requirements():
    from gateway.runtime.client_key_admin import (
        ClientKeyAdministrationService,
        CreateApplicationKey,
    )

    with tempfile.TemporaryDirectory() as temp:
        path = Path(temp) / "keys.json"
        config = _control_host(path)._active_config.return_value
        config.client_permissions = {"shared": (
            "traffic:use", "provider:freeinference",
            "account:freeinference", "model:code-fast")}
        config.client_quotas = {"shared": {"max_concurrent_requests": 4}}
        service = ClientKeyAdministrationService(
            config, ClientAPIKeyStore(path))
        command = CreateApplicationKey(
            name="shared", environments=("freeinference",),
            applications=("codex", "muse"), models=("code-fast",),
        )

        plan = service.plan_create(command)
        preview = service.preview_create(command)
        key, secret = service.create(command)

        assert plan["ready"] is True
        assert plan["applications_missing_explicit_permissions"] == []
        assert plan["missing_quota_principals"] == []
        assert preview["applications"] == ["codex", "muse"]
        assert preview["principals"] == [{
            "name": "shared",
            "permissions": list(config.client_permissions["shared"]),
            "quotas": {"max_concurrent_requests": 4},
        }]
        assert key.principal_id == "shared"
        assert ClientAPIKeyStore(path).verify(secret) == key


def test_control_prerequisite_plan_does_not_open_key_store():
    with tempfile.TemporaryDirectory() as temp:
        path = Path(temp) / "not-created" / "keys.json"
        payload = {
            "name": "shared",
            "principal_id": "shared",
            "applications": ["codex", "muse"],
            "environments": ["freeinference"],
            "models": ["code-fast"],
        }
        host = _control_host(path, json.dumps(payload).encode())
        config = host._active_config.return_value
        config.client_permissions = {}
        config.client_quotas = {}

        GatewayControlMixin._handle_client_api_keys(host, "plan_create")

        response = host._send_control_json.call_args.args[1]
        assert response["ready"] is False
        assert response["missing_permissions"] == [
            "account:freeinference", "provider:freeinference", "traffic:use"]
        assert response["applications_missing_explicit_permissions"] == []
        assert response["missing_quota_principals"] == ["shared"]
        assert not path.exists()
        assert not path.parent.exists()


def test_client_key_admin_facade_delegates_rotation_and_reexports_commands():
    from gateway.credentials.client_key_rotation import (
        RetireApplicationKeyRotation as RotationRetirement,
        RotateApplicationKey as RotationCommand,
    )
    from gateway.runtime.client_key_admin import (
        ClientKeyAdministrationService,
        RetireApplicationKeyRotation,
        RotateApplicationKey,
    )

    class RotationOwner:
        def __init__(self):
            self.calls = []

        def rotate(self, command):
            self.calls.append(("rotate", command))
            return "rotated"

        def retire_rotation(self, command):
            self.calls.append(("retire", command))
            return "retired"

    config, store, owner = object(), object(), RotationOwner()
    service = ClientKeyAdministrationService(
        config, store, rotation_service=owner)
    rotate_command = RotateApplicationKey("muse", key_id="key-7", staged=True)
    retire_command = RetireApplicationKeyRotation(
        "muse", "key-7", "one-time-successor-proof")

    assert RotateApplicationKey is RotationCommand
    assert RetireApplicationKeyRotation is RotationRetirement
    assert "one-time-successor-proof" not in repr(retire_command)
    assert service.rotate(rotate_command) == "rotated"
    assert service.retire_rotation(retire_command) == "retired"
    assert owner.calls == [
        ("rotate", rotate_command), ("retire", retire_command)]


@pytest.mark.parametrize("staged,method", [
    (False, "rotate"), (True, "stage_rotation"),
])
def test_rotation_store_call_is_bound_to_key_whose_grants_were_checked(
        staged, method):
    from types import SimpleNamespace

    from gateway.credentials.client_key_rotation import (
        ClientKeyRotationService,
        RotateApplicationKey,
    )

    key = SimpleNamespace(
        name="muse", key_id="resolved-key-id", revoked_at=None,
        principal_id="muse", environments=("freeinference",),
        applications=("muse",), models=("model-a",),
        providers=("provider-a",), accounts=("account-a",))

    class Store:
        def __init__(self):
            self.calls = []

        def list_keys(self):
            return (key,)

        def rotate(self, *args, **kwargs):
            self.calls.append(("rotate", args, kwargs))
            return "rotated"

        def stage_rotation(self, *args, **kwargs):
            self.calls.append(("stage_rotation", args, kwargs))
            return "staged"

    store = Store()
    checked = []
    service = ClientKeyRotationService(
        SimpleNamespace(production_environments=("freeinference",)),
        store,
        validate_restrictions=lambda *args: checked.append(args)
        or (args[-2], args[-1]),
    )
    result = service.rotate(RotateApplicationKey(
        "muse", staged=staged))
    assert result == ("staged" if staged else "rotated")
    assert checked == [(
        "muse", ("freeinference",), ("muse",),
        ("model-a",), ("provider-a",), ("account-a",))]
    assert store.calls[0][0] == method
    assert store.calls[0][2]["key_id"] == "resolved-key-id"


@pytest.mark.parametrize("staged", [False, True])
def test_explicit_empty_rotation_key_id_does_not_select_the_only_active_key(
        staged):
    from types import SimpleNamespace

    from gateway.credentials.client_key_rotation import (
        ClientKeyRotationService,
        RotateApplicationKey,
    )

    key = SimpleNamespace(
        name="muse", key_id="resolved-key-id", revoked_at=None,
        principal_id="muse", environments=("freeinference",),
        applications=("muse",), models=(), providers=(), accounts=())

    class Store:
        def __init__(self):
            self.calls = []

        def list_keys(self):
            return (key,)

        def rotate(self, *args, **kwargs):
            self.calls.append((args, kwargs))

        stage_rotation = rotate

    store = Store()
    service = ClientKeyRotationService(
        SimpleNamespace(production_environments=("freeinference",)),
        store, validate_restrictions=lambda *_args: ((), ()))
    with pytest.raises(ValueError, match="no active key"):
        service.rotate(RotateApplicationKey(
            "muse", key_id="", staged=staged))
    assert store.calls == []


def test_control_preview_validates_without_creating_or_returning_a_secret():
    with tempfile.TemporaryDirectory() as temp:
        path = Path(temp) / "not-created" / "keys.json"
        host = _control_host(path, json.dumps({
            "name": "muse", "environments": ["freeinference", "openrouter"],
            "models": ["code-fast"],
        }).encode())

        GatewayControlMixin._handle_client_api_keys(host, "preview_create")

        response = host._send_control_json.call_args.args[1]
        assert response["valid"] is True
        assert response["name"] == "muse"
        assert "secret" not in response
        assert not path.exists()
        assert not path.parent.exists()


def test_control_create_returns_secret_with_explicit_uncertain_durability():
    with tempfile.TemporaryDirectory() as temp:
        path = Path(temp) / "keys.json"
        ClientAPIKeyStore(path)
        host = _control_host(path, json.dumps({"name": "muse"}).encode())
        real_fsync = os.fsync
        calls = 0

        def fail_directory_fsync(fd):
            nonlocal calls
            calls += 1
            if calls == 2:
                raise OSError("synthetic directory fsync failure")
            return real_fsync(fd)

        with mock.patch(
            "gateway.credentials.client_api_keys.os.fsync",
            side_effect=fail_directory_fsync,
        ):
            GatewayControlMixin._handle_client_api_keys(host, "create")
        response = host._send_control_json.call_args.args[1]
        assert response["success"] is True
        assert response["durability_status"] == "uncertain"
        assert ClientAPIKeyStore(path).verify(response["secret"]) is not None
        assert response["secret"] not in path.read_text()


def test_control_endpoint_requires_status_auth_before_reading_body():
    with tempfile.TemporaryDirectory() as temp:
        host = _control_host(Path(temp) / "keys.json", b"{}", authorized=False)
        host.rfile = mock.Mock()
        GatewayControlMixin._handle_client_api_keys(host, "create")
        host.rfile.read.assert_not_called()
        host._send_client_error.assert_called_once()


def test_control_endpoint_rejects_unbounded_or_admin_grants():
    with tempfile.TemporaryDirectory() as temp:
        path = Path(temp) / "keys.json"
        host = _control_host(path, json.dumps({"name": "muse"}).encode())
        config = host._active_config.return_value
        config.client_permissions = {"muse": ("traffic:use", "model:code-fast")}
        GatewayControlMixin._handle_client_api_keys(host, "create")
        assert host._send_client_error.call_args.args[:2] == (
            400, "invalid_client_api_key_request")
        assert ClientAPIKeyStore(path).list_keys() == ()

        config.client_permissions = {"muse": (
            "traffic:use", "provider:freeinference", "account:freeinference",
            "model:code-fast", "diagnostics:read")}
        admin_host = _control_host(path, json.dumps({"name": "muse"}).encode())
        admin_host._active_config.return_value.client_permissions = (
            config.client_permissions)
        GatewayControlMixin._handle_client_api_keys(admin_host, "create")
        assert admin_host._send_client_error.call_args.args[:2] == (
            400, "invalid_client_api_key_request")


def test_control_errors_do_not_echo_rejected_scope_or_key_id_values():
    marker = "credential-marker-never-echo"
    with tempfile.TemporaryDirectory() as temp:
        path = Path(temp) / "keys.json"
        scope_host = _control_host(path, json.dumps({
            "name": "muse", "models": [marker],
        }).encode())
        GatewayControlMixin._handle_client_api_keys(scope_host, "create")
        scope_error = scope_host._send_client_error.call_args.args[2]
        assert marker not in scope_error

        _key, _secret = ClientAPIKeyStore(path).create(
            "muse", ["freeinference"], ["freeinference"])
        id_host = _control_host(path, json.dumps({
            "name": "muse", "key_id": marker,
        }).encode())
        GatewayControlMixin._handle_client_api_keys(id_host, "revoke")
        id_error = id_host._send_client_error.call_args.args[2]
        assert marker not in id_error


def test_rotation_revalidates_current_grants_and_leaves_old_key_active_on_rejection():
    with tempfile.TemporaryDirectory() as temp:
        path = Path(temp) / "keys.json"
        store = ClientAPIKeyStore(path)
        _record, token = store.create(
            "muse", ["freeinference"], ["freeinference"])
        host = _control_host(path, json.dumps({"name": "muse"}).encode())
        host._active_config.return_value.client_permissions = {
            "muse": ("traffic:use",)}

        GatewayControlMixin._handle_client_api_keys(host, "rotate")

        assert host._send_client_error.call_args.args[:2] == (
            400, "invalid_client_api_key_request")
        assert store.verify(token) is not None


@pytest.mark.parametrize("staged", ["false", 1, None])
def test_rotate_rejects_non_boolean_staged_without_mutating_key_store(staged):
    with tempfile.TemporaryDirectory() as temp:
        path = Path(temp) / "keys.json"
        store = ClientAPIKeyStore(path)
        original, token = store.create(
            "muse", ["freeinference"], ["freeinference"])
        host = _control_host(path, json.dumps({
            "name": "muse", "staged": staged,
        }).encode())

        GatewayControlMixin._handle_client_api_keys(host, "rotate")

        assert host._send_client_error.call_args.args[:2] == (
            400, "invalid_client_api_key_request")
        assert len(store.list_keys()) == 1
        assert store.list_keys()[0].key_id == original.key_id
        assert store.verify(token) == original


def test_multiple_active_keys_for_principal_with_key_scoped_restrictions():
    with tempfile.TemporaryDirectory() as temp:
        path = Path(temp) / "keys.json"
        store = ClientAPIKeyStore(path)
        first_key, first_secret = store.create(
            "muse", ["freeinference", "openrouter"], ["freeinference", "openrouter"],
            allow_multiple=True, models=["code-fast"], providers=["freeinference"])
        second_key, second_secret = store.create(
            "muse", ["freeinference", "openrouter"], ["freeinference", "openrouter"],
            allow_multiple=True, models=["code-fast"], providers=["openrouter"])

        assert first_key.key_id != second_key.key_id
        assert first_key.providers == ("freeinference",)
        assert second_key.providers == ("openrouter",)
        assert len([k for k in store.list_keys() if k.name == "muse" and not k.revoked_at]) == 2

        # Rotating without key_id fails because multiple keys exist
        with pytest.raises(ClientAPIKeyError, match="multiple active keys exist"):
            store.rotate("muse", ["freeinference", "openrouter"])

        # Rotating with key_id rotates only that key
        rotated_first, new_first_secret = store.rotate(
            "muse", ["freeinference", "openrouter"], key_id=first_key.key_id)
        assert store.verify(first_secret) is None
        assert store.verify(new_first_secret) == rotated_first
        # second_secret remains valid
        assert store.verify(second_secret) == second_key

        # Revoking with key_id revokes only that key
        store.revoke("muse", key_id=second_key.key_id)
        assert store.verify(second_secret) is None
        assert store.verify(new_first_secret) == rotated_first

        # Only one active key remains, so revoking without key_id now succeeds
        store.revoke("muse")
        assert store.verify(new_first_secret) is None


def test_control_endpoint_multi_key_and_scoped_restrictions():
    with tempfile.TemporaryDirectory() as temp:
        path = Path(temp) / "keys.json"
        # Issue first key
        host1 = _control_host(path, json.dumps({
            "name": "muse",
            "allow_multiple": True,
            "models": ["code-fast"],
            "providers": ["freeinference"]
        }).encode())
        GatewayControlMixin._handle_client_api_keys(host1, "create")
        res1 = host1._send_control_json.call_args.args[1]
        key1_id = res1["key"]["key_id"]
        assert res1["key"]["models"] == ["code-fast"]
        assert res1["key"]["providers"] == ["freeinference"]

        # Issue second key for same client
        host2 = _control_host(path, json.dumps({
            "name": "muse",
            "allow_multiple": True,
            "models": ["code-fast"],
            "providers": ["openrouter"]
        }).encode())
        GatewayControlMixin._handle_client_api_keys(host2, "create")
        res2 = host2._send_control_json.call_args.args[1]
        key2_id = res2["key"]["key_id"]

        # Rotating without key_id should error
        host_rot_err = _control_host(path, json.dumps({"name": "muse"}).encode())
        GatewayControlMixin._handle_client_api_keys(host_rot_err, "rotate")
        assert host_rot_err._send_client_error.call_args.args[:2] == (
            400, "invalid_client_api_key_request")

        # Rotating key1 with key_id succeeds
        host_rot_ok = _control_host(path, json.dumps({"name": "muse", "key_id": key1_id}).encode())
        GatewayControlMixin._handle_client_api_keys(host_rot_ok, "rotate")
        assert host_rot_ok._send_control_json.call_args.args[1]["success"] is True

        # Revoking key2 with key_id succeeds
        host_rev_ok = _control_host(path, json.dumps({"name": "muse", "key_id": key2_id}).encode())
        GatewayControlMixin._handle_client_api_keys(host_rev_ok, "revoke")
        assert host_rev_ok._send_control_json.call_args.args[1]["success"] is True


@pytest.mark.parametrize(
    "store_type,filename",
    [(ClientAPIKeyStore, "keys.json"),
     (SqliteClientAPIKeyStore, "keys.sqlite")],
)
def test_staged_rotation_requires_key_id_when_multiple_keys_are_active(
        tmp_path, store_type, filename):
    store = store_type(tmp_path / filename)
    first, first_secret = store.create(
        "muse", ["freeinference"], ["freeinference"])
    replacement, replacement_secret = store.stage_rotation(
        "muse", ["freeinference"])

    with pytest.raises(ClientAPIKeyError, match="multiple active keys"):
        store.stage_rotation("muse", ["freeinference"])

    active = [key for key in store.list_keys()
              if key.name == "muse" and key.revoked_at is None]
    assert {key.key_id for key in active} == {
        first.key_id, replacement.key_id}
    assert store.verify(first_secret).key_id == first.key_id
    assert store.verify(replacement_secret).key_id == replacement.key_id


@pytest.mark.parametrize(
    "store_type,filename",
    [(ClientAPIKeyStore, "keys.json"),
     (SqliteClientAPIKeyStore, "keys.sqlite")],
)
def test_rotation_lineage_is_stable_and_rejects_duplicate_successors(
        tmp_path, store_type, filename):
    path = tmp_path / filename
    store = store_type(path)
    root, root_secret = store.create("muse", ["prod"], ["prod"])
    child, child_secret = store.stage_rotation(
        "muse", ["prod"], key_id=root.key_id)

    assert root.key_family_id == root.key_id
    assert child.key_family_id == root.key_family_id
    assert child.predecessor_key_id == root.key_id
    with pytest.raises(ClientAPIKeyError, match="already has a rotation successor"):
        store.stage_rotation("muse", ["prod"], key_id=root.key_id)

    with pytest.raises(ClientAPIKeyError, match="already in progress"):
        store.stage_rotation("muse", ["prod"], key_id=child.key_id)
    store.retire_rotation("muse", root.key_id, child_secret)

    grandchild, grandchild_secret = store.stage_rotation(
        "muse", ["prod"], key_id=child.key_id)
    assert grandchild.predecessor_key_id == child.key_id
    assert grandchild.key_family_id == root.key_family_id

    restarted = store_type(path)
    records = {key.key_id: key for key in restarted.list_keys()}
    assert records[root.key_id].successor_key_id == child.key_id
    assert records[child.key_id].successor_key_id == grandchild.key_id
    assert records[grandchild.key_id].predecessor_key_id == child.key_id
    assert restarted.verify(root_secret) is None
    assert restarted.verify(child_secret).key_id == child.key_id
    assert restarted.verify(grandchild_secret).key_id == grandchild.key_id


def test_json_key_store_reads_pre_lineage_records_as_singleton_families(
        tmp_path):
    path = tmp_path / "keys.json"
    store = ClientAPIKeyStore(path)
    key, secret = store.create("muse", ["prod"], ["prod"])
    document = json.loads(path.read_text(encoding="utf-8"))
    for row in document["keys"]:
        row.pop("key_family_id", None)
        row.pop("predecessor_key_id", None)
        row.pop("successor_key_id", None)
    path.write_text(json.dumps(document), encoding="utf-8")

    migrated = ClientAPIKeyStore(path)
    restored = migrated.verify(secret)
    assert restored is not None
    assert restored.key_family_id == key.key_id
    assert restored.predecessor_key_id is None
    assert restored.successor_key_id is None


def test_json_key_store_fails_closed_on_broken_rotation_lineage(tmp_path):
    path = tmp_path / "keys.json"
    store = ClientAPIKeyStore(path)
    root, _ = store.create("muse", ["prod"], ["prod"])
    store.stage_rotation("muse", ["prod"], key_id=root.key_id)
    document = json.loads(path.read_text(encoding="utf-8"))
    document["keys"][0]["successor_key_id"] = "f" * 32
    path.write_text(json.dumps(document), encoding="utf-8")

    with pytest.raises(ClientAPIKeyStoreUnavailable):
        ClientAPIKeyStore(path).list_keys()


@pytest.mark.parametrize(
    "store_type,filename",
    [(ClientAPIKeyStore, "keys.json"),
     (SqliteClientAPIKeyStore, "keys.sqlite")],
)
def test_key_stores_reject_disconnected_lineage_cycle(
        tmp_path, store_type, filename):
    path = tmp_path / filename
    store = store_type(path)
    root, _ = store.create("muse", ["prod"], ["prod"], allow_multiple=True)
    first, _ = store.create("muse", ["prod"], ["prod"], allow_multiple=True)
    second, _ = store.create("muse", ["prod"], ["prod"], allow_multiple=True)

    if store_type is ClientAPIKeyStore:
        document = json.loads(path.read_text(encoding="utf-8"))
        rows = {row["key_id"]: row for row in document["keys"]}
        for key, predecessor, successor in (
            (first, second.key_id, second.key_id),
            (second, first.key_id, first.key_id),
        ):
            rows[key.key_id]["key_family_id"] = root.key_id
            rows[key.key_id]["predecessor_key_id"] = predecessor
            rows[key.key_id]["successor_key_id"] = successor
        path.write_text(json.dumps(document), encoding="utf-8")
    else:
        import sqlite3
        with sqlite3.connect(path) as connection:
            for key, predecessor, successor in (
                (first, second.key_id, second.key_id),
                (second, first.key_id, first.key_id),
            ):
                connection.execute(
                    "UPDATE client_keys SET key_family_id=?, "
                    "predecessor_key_id=?, successor_key_id=? WHERE key_id=?",
                    (root.key_id, predecessor, successor, key.key_id),
                )

    with pytest.raises(ClientAPIKeyStoreUnavailable):
        store_type(path).list_keys()


@pytest.mark.parametrize(
    "store_type,filename",
    [(ClientAPIKeyStore, "keys.json"),
     (SqliteClientAPIKeyStore, "keys.sqlite")],
)
def test_revoking_staged_successor_cancels_and_allows_replacement(
        tmp_path, store_type, filename):
    store = store_type(tmp_path / filename)
    root, root_secret = store.create("muse", ["prod"], ["prod"])
    cancelled, cancelled_secret = store.stage_rotation(
        "muse", ["prod"], key_id=root.key_id)
    revoked = store.revoke("muse", key_id=cancelled.key_id)
    assert revoked.revoked_by == "rotation_cancelled"
    assert store.verify(root_secret).key_id == root.key_id
    assert store.verify(cancelled_secret) is None

    replacement, replacement_secret = store.stage_rotation(
        "muse", ["prod"], key_id=root.key_id)
    records = {key.key_id: key for key in store.list_keys()}
    assert records[root.key_id].successor_key_id == replacement.key_id
    assert records[cancelled.key_id].revoked_by == "rotation_cancelled"
    assert replacement.key_family_id == root.key_family_id
    assert store.verify(replacement_secret).key_id == replacement.key_id


def test_stage_rotation_coexists_preserves_scope_survives_restart_and_independent_revocation():
    """Staged rotation issues parallel valid credentials with scope preservation and independent lifecycles."""
    with tempfile.TemporaryDirectory() as temp:
        path = Path(temp) / "keys.json"
        store = ClientAPIKeyStore(path)
        # 1. Create original key with scope restrictions
        key1, secret1 = store.create(
            "muse", ["freeinference", "openrouter"], ["freeinference", "openrouter"],
            models=["code-fast"], providers=["freeinference"], accounts=["freeinference"])
        assert store.verify(secret1).key_id == key1.key_id

        # 2. Failed replacement issuance must never invalidate the original key
        with pytest.raises(ClientAPIKeyError):
            store.stage_rotation(
                "muse", ["unrelated-prod-env"],
                key_id=key1.key_id)
        assert store.verify(secret1) == key1

        with pytest.raises(ClientAPIKeyError):
            store.stage_rotation(
                "muse", ["freeinference", "openrouter"],
                key_id="nonexistent-key-id")
        assert store.verify(secret1) == key1

        # 3. Successful staged rotation creates coexisting active replacement
        key2, secret2 = store.stage_rotation(
            "muse", ["freeinference", "openrouter"],
            key_id=key1.key_id,
            models=["code-fast"], providers=["freeinference"], accounts=["freeinference"])

        assert key1.key_id != key2.key_id
        assert key2.models == ("code-fast",)
        assert key2.providers == ("freeinference",)
        assert key2.accounts == ("freeinference",)
        assert store.verify(secret1).key_id == key1.key_id
        assert store.verify(secret2) == key2

        # 4. Both credentials survive restart / reloaded store
        store_reloaded = ClientAPIKeyStore(path)
        assert store_reloaded.verify(secret1).key_id == key1.key_id
        assert store_reloaded.verify(secret2) == key2

        # 5. Independent revocation: revoking key1 leaves key2 active
        store_reloaded.revoke("muse", key_id=key1.key_id)
        assert store_reloaded.verify(secret1) is None
        assert store_reloaded.verify(secret2) == key2

        # 6. Revoking key2 settles all credentials
        store_reloaded.revoke("muse", key_id=key2.key_id)
        assert store_reloaded.verify(secret2) is None

        # 7. Test control endpoint stage_rotate action
        host_stage = _control_host(path, json.dumps({
            "name": "muse",
            "models": ["code-fast"],
            "providers": ["freeinference"],
            "accounts": ["freeinference"]
        }).encode())
        GatewayControlMixin._handle_client_api_keys(host_stage, "create")
        init_res = host_stage._send_control_json.call_args.args[1]
        orig_id = init_res["key"]["key_id"]
        orig_sec = init_res["secret"]

        host_stage_rot = _control_host(path, json.dumps({
            "name": "muse",
            "key_id": orig_id,
            "models": ["code-fast"],
            "providers": ["freeinference"]
        }).encode())
        GatewayControlMixin._handle_client_api_keys(host_stage_rot, "stage_rotate")
        staged_res = host_stage_rot._send_control_json.call_args.args[1]
        assert staged_res["success"] is True
        staged_sec = staged_res["secret"]
        assert store_reloaded.verify(orig_sec) is not None
        assert store_reloaded.verify(staged_sec) is not None


def test_rotation_projection_shares_state_and_action_eligibility():
    from gateway.credentials.client_key_rotation_projection import (
        project_rotation_state,
    )

    root_id, candidate_id = "a" * 32, "b" * 32
    root = {
        "key_id": root_id, "key_family_id": root_id,
        "successor_key_id": candidate_id, "predecessor_key_id": None,
        "revoked": False, "revoked_by": None, "expires_at": None,
    }
    candidate = {
        "key_id": candidate_id, "key_family_id": root_id,
        "successor_key_id": None, "predecessor_key_id": root_id,
        "revoked": False, "revoked_by": None, "expires_at": None,
    }

    staged = project_rotation_state([root, candidate], now=10)
    assert staged[root_id]["state"] == "predecessor active"
    assert staged[root_id]["actions"]["retire"] is True
    assert staged[root_id]["actions"]["stage"] is False
    assert staged[candidate_id]["state"] == "staged replacement"
    assert staged[candidate_id]["cli_state"] == "staged"
    assert staged[candidate_id]["actions"]["commit"] is True
    assert staged[candidate_id]["actions"]["cancel"] is True

    cancelled_candidate = dict(candidate, revoked=True,
                               revoked_by="rotation_cancelled")
    cancelled = project_rotation_state([root, cancelled_candidate], now=10)
    assert cancelled[candidate_id]["cli_state"] == "cancelled"
    assert not any(cancelled[candidate_id]["actions"].values())
    assert cancelled[root_id]["actions"]["stage"] is True

    next_candidate_id = "c" * 32
    restaged_root = dict(root, successor_key_id=next_candidate_id)
    next_candidate = dict(candidate, key_id=next_candidate_id)
    later = project_rotation_state(
        [restaged_root, cancelled_candidate, next_candidate], now=10)
    assert later[candidate_id]["cli_state"] == "cancelled"
    assert later[next_candidate_id]["cli_state"] == "staged"

    committed_root = dict(root, revoked=True, revoked_by="rotation")
    committed = project_rotation_state([committed_root, candidate], now=10)
    assert committed[candidate_id]["cli_state"] == "committed"
    assert committed[candidate_id]["actions"]["commit"] is False
    expired_predecessor = dict(root, expires_at=9)
    expired_predecessor_projection = project_rotation_state(
        [expired_predecessor, candidate], now=10)
    assert expired_predecessor_projection[root_id]["state"] == "expired"
    assert expired_predecessor_projection[root_id]["actions"]["retire"] is True
    expired_successor = dict(candidate, expires_at=9)
    expired = project_rotation_state(
        [committed_root, expired_successor], now=10)
    assert expired[candidate_id]["cli_state"] == "expired_after_commit"
    assert not any(expired[candidate_id]["actions"].values())

    broken = project_rotation_state(
        [root, dict(candidate, predecessor_key_id="c" * 32)], now=10)
    assert broken[candidate_id]["cli_state"] == "unknown"
    assert not any(broken[candidate_id]["actions"].values())
