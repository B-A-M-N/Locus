"""Application-key labels, principals, quota identity, and legacy migration."""
import json

import pytest

from gateway.credentials.client_api_keys import (
    ClientAPIKeyStore,
    ClientAPIKeyStoreUnavailable,
)
from gateway.credentials.sqlite_client_api_keys import SqliteClientAPIKeyStore


def test_json_key_label_and_principal_are_separate_and_rotation_preserves_owner(tmp_path):
    path = tmp_path / "keys.json"
    store = ClientAPIKeyStore(path)
    first, first_secret = store.create(
        "codex-production", ["prod"], ["prod"], principal_id="muse")
    second, second_secret = store.create(
        "muse-recovery", ["prod"], ["prod"], principal_id="muse")

    successor, successor_secret = store.stage_rotation(
        "codex-production", ["prod"], key_id=first.key_id)
    reopened = ClientAPIKeyStore(path)
    assert first.name == "codex-production"
    assert first.principal_id == second.principal_id == "muse"
    assert first.shared is False
    assert reopened.verify(first_secret).principal_id == "muse"
    assert reopened.verify(second_secret).principal_id == "muse"
    assert reopened.verify(successor_secret).principal_id == "muse"
    assert successor.name == first.name
    assert successor.rotation_id
    assert successor.rotation_id != first.rotation_id
    assert successor.public_dict()["principal_id"] == "muse"
    assert successor.public_dict()["rotation_id"] == successor.rotation_id


def test_legacy_json_key_without_principal_defaults_to_name(tmp_path):
    path = tmp_path / "legacy.json"
    store = ClientAPIKeyStore(path)
    record, secret = store.create("legacy-client", ["prod"], ["prod"])
    document = json.loads(path.read_text())
    for item in document["keys"]:
        item.pop("principal_id", None)
    path.write_text(json.dumps(document) + "\n")

    restored = ClientAPIKeyStore(path).verify(secret)
    assert restored.key_id == record.key_id
    assert restored.principal_id == "legacy-client"


def test_legacy_json_rotation_without_transaction_id_gets_stable_derived_id(
        tmp_path):
    path = tmp_path / "legacy-rotation.json"
    store = ClientAPIKeyStore(path)
    root, _ = store.create("legacy-client", ["prod"], ["prod"])
    child, _ = store.stage_rotation(
        "legacy-client", ["prod"], key_id=root.key_id)
    document = json.loads(path.read_text())
    for item in document["keys"]:
        item.pop("rotation_id", None)
    path.write_text(json.dumps(document) + "\n")

    migrated = ClientAPIKeyStore(path).list_keys()
    by_id = {item.key_id: item for item in migrated}
    assert by_id[root.key_id].rotation_id is None
    assert by_id[child.key_id].rotation_id == child.key_id


@pytest.mark.parametrize("principal_id", ["", None])
def test_json_rejects_present_but_invalid_principal(tmp_path, principal_id):
    path = tmp_path / "corrupt.json"
    store = ClientAPIKeyStore(path)
    _, secret = store.create("client", ["prod"], ["prod"])
    document = json.loads(path.read_text())
    document["keys"][0]["principal_id"] = principal_id
    path.write_text(json.dumps(document) + "\n")

    with pytest.raises(ClientAPIKeyStoreUnavailable):
        ClientAPIKeyStore(path).verify(secret)


def test_sqlite_key_label_is_independent_and_rotation_keeps_principal(tmp_path):
    path = tmp_path / "keys.sqlite3"
    store = SqliteClientAPIKeyStore(path)
    key, secret = store.create(
        "codex-production", ["prod"], ["prod"], principal_id="muse")
    replacement, replacement_secret = store.stage_rotation(
        "codex-production", ["prod"], key_id=key.key_id)

    reopened = SqliteClientAPIKeyStore(path)
    assert reopened.verify(secret).principal_id == "muse"
    assert reopened.verify(replacement_secret).principal_id == "muse"
    assert replacement.name == "codex-production"
    assert replacement.rotation_id


def test_sqlite_rejects_present_but_empty_principal(tmp_path):
    import sqlite3

    path = tmp_path / "corrupt.sqlite3"
    store = SqliteClientAPIKeyStore(path)
    _, secret = store.create("client", ["prod"], ["prod"])
    with sqlite3.connect(path) as connection:
        connection.execute("UPDATE client_keys SET principal_id='' WHERE name='client'")

    with pytest.raises(ClientAPIKeyStoreUnavailable):
        SqliteClientAPIKeyStore(path).verify(secret)


def test_sqlite_row_decoder_rejects_null_principal():
    with pytest.raises(ValueError, match="invalid application-key principal"):
        SqliteClientAPIKeyStore._from_row({"principal_id": None})
