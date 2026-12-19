"""Focused durability and filesystem-boundary tests for file secret stores."""
from __future__ import annotations

import logging
import multiprocessing
import os
from pathlib import Path
import stat
from unittest import mock

import pytest

from cryptography.fernet import Fernet

from gateway.credentials.file_secret_backends import (
    EncryptedFileSecretStore,
    PlaintextFileSecretStore,
)
from gateway.credentials.store import (
    CredentialUnavailable, SecretStoreError, SecretValue,
)


def _write_several_secrets(
    directory: str, backend: str, key: bytes, worker: int, barrier,
) -> None:
    logging.disable(logging.CRITICAL)
    if backend == "plaintext":
        store = PlaintextFileSecretStore(directory, allow_plaintext=True)
    else:
        store = EncryptedFileSecretStore(directory, master_key=key)
    barrier.wait(timeout=15)
    for item in range(8):
        index = worker * 8 + item
        store.put(f"ref-{index}", SecretValue(f"synthetic-secret-{index}"))


def _open_encrypted_store(directory: str, key: bytes, results) -> None:
    try:
        EncryptedFileSecretStore(directory, master_key=key)
    except SecretStoreError:
        results.put("rejected")
    else:
        results.put("opened")


@pytest.mark.parametrize("backend", ["encrypted", "plaintext"])
def test_file_writes_from_separate_processes_do_not_lose_updates(tmp_path, backend):
    key = Fernet.generate_key()
    context = multiprocessing.get_context("fork")
    barrier = context.Barrier(4)
    processes = [
        context.Process(
            target=_write_several_secrets,
            args=(str(tmp_path), backend, key, worker, barrier),
        )
        for worker in range(4)
    ]
    for process in processes:
        process.start()
    for process in processes:
        process.join(timeout=30)
    assert all(not process.is_alive() for process in processes)
    assert [process.exitcode for process in processes] == [0, 0, 0, 0]

    if backend == "plaintext":
        recovered = PlaintextFileSecretStore(tmp_path, allow_plaintext=True)
    else:
        recovered = EncryptedFileSecretStore(tmp_path, master_key=key)
    for index in range(32):
        assert recovered.get(f"ref-{index}").reveal() == f"synthetic-secret-{index}"


@pytest.mark.parametrize(
    ("filename", "factory"),
    [
        ("secrets.enc", lambda path: EncryptedFileSecretStore(
            path, master_key=Fernet.generate_key())),
        ("secrets.json", lambda path: PlaintextFileSecretStore(
            path, allow_plaintext=True)),
    ],
)
def test_file_secret_stores_reject_a_final_path_symlink(
    tmp_path, filename, factory
):
    target = tmp_path / "outside"
    target.write_bytes(b"untouched synthetic target")
    path = tmp_path / filename
    store = factory(tmp_path)
    store.put("probe", SecretValue("synthetic-probe"))
    path.unlink()
    path.symlink_to(target)

    with pytest.raises(SecretStoreError, match="symlink|unavailable"):
        factory(tmp_path)
    with pytest.raises(SecretStoreError, match="symlink|unavailable"):
        store.get("probe")
    assert target.read_bytes() == b"untouched synthetic target"


def test_file_secret_store_rejects_fifo_without_blocking(tmp_path):
    path = tmp_path / "secrets.enc"
    os.mkfifo(path)
    context = multiprocessing.get_context("fork")
    results = context.Queue()
    process = context.Process(
        target=_open_encrypted_store,
        args=(str(tmp_path), Fernet.generate_key(), results),
    )
    process.start()
    process.join(timeout=5)
    if process.is_alive():
        process.terminate()
        process.join(timeout=5)
        pytest.fail("opening a FIFO credential store blocked")
    assert process.exitcode == 0
    assert results.get(timeout=1) == "rejected"


def test_file_secret_store_rejects_hardlinks_without_chmodding_target(tmp_path):
    path = tmp_path / "secrets.json"
    path.write_text("{}", encoding="utf-8")
    path.chmod(0o640)
    os.link(path, tmp_path / "outside-link")

    with pytest.raises(SecretStoreError, match="hard links"):
        PlaintextFileSecretStore(tmp_path, allow_plaintext=True)

    assert stat.S_IMODE(path.stat().st_mode) == 0o640


def test_directory_fsync_failure_reports_visible_uncertain_replacement(tmp_path):
    store = EncryptedFileSecretStore(tmp_path, master_key=Fernet.generate_key())
    store.put("old", SecretValue("synthetic-old-value"))

    with mock.patch(
        "gateway.credentials.file_secret_backends.os.fsync",
        side_effect=[None, OSError(28, "synthetic directory fsync failure")],
    ):
        with pytest.raises(SecretStoreError, match="visible.*durability is uncertain"):
            store.put("new", SecretValue("synthetic-new-value"))

    assert store.get("new").reveal() == "synthetic-new-value"


def test_failed_temp_file_fsync_preserves_previous_secret_store(tmp_path):
    store = EncryptedFileSecretStore(tmp_path, master_key=Fernet.generate_key())
    store.put("old", SecretValue("synthetic-old-value"))
    existing = (tmp_path / "secrets.enc").read_bytes()

    with mock.patch(
        "gateway.credentials.file_secret_backends.os.fsync",
        side_effect=OSError(28, "synthetic disk full"),
    ):
        with pytest.raises(SecretStoreError, match="durably updated"):
            store.put("new", SecretValue("synthetic-new-value"))

    assert (tmp_path / "secrets.enc").read_bytes() == existing
    assert store.get("old").reveal() == "synthetic-old-value"
    with pytest.raises(CredentialUnavailable):
        store.get("new")
    assert not list(Path(tmp_path).glob(".*.tmp"))
