"""Unit tests for gateway.credentials (Phase 2: credential manager & rotation).

Covers: multi-credential storage, immutable ids/versions, rotation with
in-flight safety, immediate revocation (emergency vs drain), expiry,
quarantine, the no-cross-provider/account selection invariant, secret
protection (redaction, constant-time comparison), provider capability
honesty, durable audit without secrets, backend selection order, and
thread-safety of rotation atomicity and concurrent selection.
"""

from __future__ import annotations

import base64
import inspect
import json
import os
import sqlite3
import tempfile
import threading
import time
import unittest
from unittest.mock import patch

from gateway.credentials import (
    ACTION_DISABLED,
    ACTION_EXPIRED,
    ACTION_PROMOTED,
    ACTION_QUARANTINED,
    ACTION_REGISTERED,
    ACTION_REVOKED,
    ACTION_ROTATED,
    ACTION_ROTATE_FAILED,
    ACTION_SELECTED,
    AuditTrail,
    CompositeCredentialStore,
    CredentialManager,
    CredentialIdentityCollision,
    CredentialNotFound,
    CredentialRecord,
    CredentialUnavailable,
    DEFAULT_BACKEND_ORDER,
    EncryptedFileSecretStore,
    KeyringSecretStore,
    MemoryCredentialStore,
    MemorySecretStore,
    PlaintextFileSecretStore,
    PlaintextStoreRefused,
    ProviderCredentialAdapter,
    ProviderRegistry,
    ProviderOperationOutcome,
    RotationOutcome,
    SecretStoreError,
    SecretStoreUnavailable,
    SecretValue,
    SqliteMetadataStore,
    ValidationOutcome,
    open_credential_store,
    secret_equals,
    select_secret_backend,
)
from gateway.security import Principal, PrincipalAudit, PrincipalQuota
from gateway.security.authorization import PermissionSet, PERMISSION_TRAFFIC

SECRET_A = "sk-test-original-aaaaaaaa"
SECRET_B = "sk-test-rotated-bbbbbbbbb"
SECRET_C = "sk-test-third-cccccccccc"

#: A SYNTHETIC, deterministic Fernet master key used ONLY as a test
#: fixture. It is derived from a fixed ASCII phrase and protects
#: nothing; it must never be a real secret. It lets the
#: encrypted-file secret backend initialise on a host whose OS
#: keyring is unavailable, so backend-selection tests do not depend
#: on the host having a working keyring.
_SYNTHETIC_MASTER_KEY = base64.urlsafe_b64encode(
    b"synthetic-test-master-key32bytes"
).decode("ascii")


def _make_principal(credential_id: str) -> Principal:
    return Principal(
        identity="op",
        credential_id=credential_id,
        identity_mode="authenticated",
        authenticated=True,
        permissions=PermissionSet((PERMISSION_TRAFFIC,)),
        quotas=PrincipalQuota(),
        audit=PrincipalAudit(credential_id=credential_id),
    )


class _FakeKeyring:
    """Minimal in-memory stand-in for the `keyring` module."""

    def __init__(self, *, fail: bool = False) -> None:
        self.store: dict[tuple[str, str], str] = {}
        self.fail = fail

    def set_password(self, service: str, user: str, password: str) -> None:
        if self.fail:
            raise RuntimeError("no backend")
        self.store[(service, user)] = password

    def get_password(self, service: str, user: str):
        if self.fail:
            raise RuntimeError("no backend")
        return self.store.get((service, user))

    def delete_password(self, service: str, user: str) -> None:
        self.store.pop((service, user), None)


class _ValidatingAdapter(ProviderCredentialAdapter):
    """Fake adapter supporting validation (and optionally revocation)."""

    def __init__(
        self,
        provider_id: str,
        *,
        validate_ok: bool = True,
        supports_revoke: bool = False,
        revoke_performed: bool = False,
    ) -> None:
        self.provider_id = provider_id
        self._validate_ok = validate_ok
        self._supports_revoke = supports_revoke
        self._revoke_performed = revoke_performed
        self.validate_calls: list = []
        self.revoke_calls: list = []

    def supports_validate(self) -> bool:
        return True

    def supports_revoke(self) -> bool:
        return self._supports_revoke

    def validate(self, record, secret) -> ValidationOutcome:
        self.validate_calls.append((record, secret))
        return ValidationOutcome(
            performed=True, ok=self._validate_ok, detail="fake minimal check"
        )

    def revoke(self, record, secret) -> ProviderOperationOutcome:
        self.revoke_calls.append((record, secret))
        return ProviderOperationOutcome(
            performed=self._revoke_performed, detail="fake revocation call"
        )


def _assert_no_secrets(testcase: unittest.TestCase, text: str) -> None:
    for secret in (SECRET_A, SECRET_B, SECRET_C):
        testcase.assertNotIn(secret, text)


def _durable_rotation_test_store(directory: str):
    """Encrypted secrets plus SQLite metadata for restart-style tests."""
    return CompositeCredentialStore(
        EncryptedFileSecretStore(
            os.path.join(directory, "secrets"),
            master_key=_SYNTHETIC_MASTER_KEY,
        ),
        SqliteMetadataStore(os.path.join(directory, "credentials.sqlite3")),
    )


# ===========================================================================
# Secret protection (the SecretValue wrapper)
# ===========================================================================


class SecretValueTests(unittest.TestCase):
    def test_repr_and_str_redact(self):
        sv = SecretValue(SECRET_A)
        self.assertNotIn(SECRET_A, repr(sv))
        self.assertNotIn(SECRET_A, str(sv))
        self.assertIn("redacted", repr(sv))

    def test_fstring_and_format_redact(self):
        sv = SecretValue(SECRET_A)
        self.assertNotIn(SECRET_A, f"value={sv}")
        self.assertNotIn(SECRET_A, "{}".format(sv))
        self.assertNotIn(SECRET_A, format(sv))

    def test_exception_message_redacts(self):
        sv = SecretValue(SECRET_A)
        try:
            raise ValueError(f"bad credential {sv}")
        except ValueError as exc:
            message = str(exc)
        self.assertNotIn(SECRET_A, message)
        self.assertIn("redacted", message)

    def test_reveal_is_the_only_content_path(self):
        sv = SecretValue.wrap(SECRET_A)
        self.assertEqual(sv.reveal(), SECRET_A)
        self.assertIs(SecretValue.wrap(sv), sv)

    def test_wrap_rejects_non_string(self):
        with self.assertRaises(TypeError):
            SecretValue.wrap(12345)  # type: ignore[arg-type]

    def test_equality_is_identity_only(self):
        a1 = SecretValue(SECRET_A)
        a2 = SecretValue(SECRET_A)
        self.assertIsNot(a1, a2)
        self.assertNotEqual(a1, a2)

    def test_comparison_is_constant_time(self):
        with patch("gateway.credentials.store.hmac.compare_digest") as cmp_digest:
            cmp_digest.return_value = True
            secret_equals(SecretValue(SECRET_A), SecretValue(SECRET_A))
        self.assertEqual(cmp_digest.call_count, 1)

    def test_secret_equals_result(self):
        self.assertTrue(secret_equals(SecretValue(SECRET_A), SECRET_A))
        self.assertFalse(secret_equals(SecretValue(SECRET_A), SECRET_B))

    def test_fingerprint_is_stable_and_non_reversible(self):
        a1 = SecretValue(SECRET_A).fingerprint()
        a2 = SecretValue(SECRET_A).fingerprint()
        b = SecretValue(SECRET_B).fingerprint()
        self.assertEqual(a1, a2)
        self.assertNotEqual(a1, b)
        _assert_no_secrets(self, a1)


# ===========================================================================
# Storage backend selection
# ===========================================================================


class BackendSelectionTests(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.dir = self._tmp.name

    def test_default_order_is_keyring_then_encrypted_file(self):
        self.assertEqual(DEFAULT_BACKEND_ORDER, ("keyring", "encrypted-file"))

    def test_keyring_backend_selected_when_available(self):
        with patch(
            "gateway.credentials.store._import_keyring", return_value=object()
        ):
            name, store = select_secret_backend(None, directory=self.dir)
        self.assertEqual(name, "keyring")
        self.assertIsInstance(store, KeyringSecretStore)

    def test_fallback_to_encrypted_file_when_keyring_missing(self):
        from cryptography.fernet import Fernet

        master = Fernet.generate_key().decode("ascii")
        with patch(
            "gateway.credentials.store._import_keyring", return_value=None
        ), patch.dict(os.environ, {"FI_GATEWAY_CREDENTIALS_MASTER_KEY": master}):
            name, store = select_secret_backend(None, directory=self.dir)
        self.assertEqual(name, "encrypted-file")
        self.assertIsInstance(store, EncryptedFileSecretStore)

    def test_clear_error_when_no_backend_available(self):
        with patch(
            "gateway.credentials.store._import_keyring", return_value=None
        ), patch.dict(os.environ, {}, clear=True):
            with self.assertRaises(SecretStoreUnavailable) as ctx:
                select_secret_backend(None, directory=self.dir)
        message = str(ctx.exception)
        self.assertIn("keyring", message)
        self.assertIn("encrypted-file", message)
        _assert_no_secrets(self, message)

    def test_explicit_preferred_backend_is_honoured(self):
        name, store = select_secret_backend(
            "memory", directory=self.dir
        )
        self.assertEqual(name, "memory")
        self.assertIsInstance(store, MemorySecretStore)

    def test_plaintext_refused_without_opt_in(self):
        with self.assertRaises(PlaintextStoreRefused):
            select_secret_backend("plaintext-file", directory=self.dir)

    def test_plaintext_is_never_auto_selected(self):
        # Auto mode walks only DEFAULT_BACKEND_ORDER; the plaintext store
        # is not in it, whatever opt-ins exist.
        #
        # The SYNTHETIC master key makes the encrypted-file backend
        # initialisable on a host with no usable OS keyring, so this test
        # does not depend on the host keyring backend being present.
        # With a keyring the keyring backend is selected first and the
        # master key is never consulted; without one the encrypted-file
        # backend is selected instead. Both are in DEFAULT_BACKEND_ORDER.
        with patch.dict(
            os.environ,
            {
                "FI_GATEWAY_ALLOW_PLAINTEXT_SECRETS": "1",
                "FI_GATEWAY_CREDENTIALS_MASTER_KEY": _SYNTHETIC_MASTER_KEY,
            },
        ):
            name, _store = select_secret_backend(None, directory=self.dir)
        self.assertIn(name, DEFAULT_BACKEND_ORDER)

    def test_plaintext_allowed_with_explicit_opt_in(self):
        with self.assertLogs("gateway.credentials.store", level="WARNING") as logs:
            name, store = select_secret_backend(
                "plaintext-file", directory=self.dir, allow_plaintext=True
            )
        self.assertEqual(name, "plaintext-file")
        self.assertTrue(any("PLAINTEXT" in line for line in logs.output))

    def test_plaintext_env_opt_in(self):
        with patch.dict(
            os.environ, {"FI_GATEWAY_ALLOW_PLAINTEXT_SECRETS": "yes"}
        ), self.assertLogs("gateway.credentials.store", level="WARNING"):
            name, _store = select_secret_backend("plaintext-file", directory=self.dir)
        self.assertEqual(name, "plaintext-file")

    def test_open_credential_store_composes_sqlite_with_backend(self):
        store, name = open_credential_store(
            self.dir, secret_backend="memory"
        )
        self.assertEqual(name, "memory")
        record = CredentialRecord(
            credential_id="crd-x", provider="p", account="a",
            version=1, status="active", created_at=1.0, fingerprint="f",
        )
        store.put_record(record)
        store.put_secret("ref-1", SecretValue(SECRET_A))
        self.assertEqual(store.get_secret("ref-1").reveal(), SECRET_A)
        self.assertEqual(store.get_record("crd-x", 1), record)
        self.assertEqual(
            store.describe(),
            {"secret_backend": "memory", "metadata_backend": "SqliteMetadataStore"},
        )


class SecretBackendTests(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.dir = self._tmp.name

    def test_memory_store_roundtrip(self):
        store = MemorySecretStore()
        store.put("r1", SecretValue(SECRET_A))
        self.assertTrue(secret_equals(store.get("r1"), SECRET_A))
        store.delete("r1")
        with self.assertRaises(CredentialUnavailable):
            store.get("r1")

    def test_keyring_store_roundtrip_with_fake_module(self):
        fake = _FakeKeyring()
        store = KeyringSecretStore(keyring_module=fake)
        store.put("r1", SecretValue(SECRET_A))
        self.assertTrue(secret_equals(store.get("r1"), SECRET_A))
        store.delete("r1")
        with self.assertRaises(CredentialUnavailable):
            store.get("r1")

    def test_keyring_store_reads_legacy_service_and_writes_locus_service(self):
        fake = _FakeKeyring()
        fake.set_password("fi-gateway-credentials", "r1", SECRET_A)
        store = KeyringSecretStore(keyring_module=fake)
        self.assertTrue(secret_equals(store.get("r1"), SECRET_A))
        store.put("r2", SecretValue(SECRET_A))
        self.assertEqual(fake.get_password("locus-credentials", "r2"), SECRET_A)

    def test_keyring_unavailable_raises_clear_error(self):
        with patch(
            "gateway.credentials.store._import_keyring", return_value=None
        ):
            with self.assertRaises(SecretStoreUnavailable):
                KeyringSecretStore()

    def test_encrypted_file_roundtrip_with_explicit_key(self):
        from cryptography.fernet import Fernet

        key = Fernet.generate_key()
        store = EncryptedFileSecretStore(self.dir, master_key=key)
        store.put("r1", SecretValue(SECRET_A))
        # A fresh store over the same directory/key decrypts the value.
        again = EncryptedFileSecretStore(self.dir, master_key=key)
        self.assertTrue(secret_equals(again.get("r1"), SECRET_A))
        # The on-disk file never contains the plaintext secret.
        blob = (self.dir + "/secrets.enc")
        _assert_no_secrets(self, open(blob, "rb").read().decode("latin-1"))

    def test_encrypted_file_master_key_from_env(self):
        from cryptography.fernet import Fernet

        key = Fernet.generate_key().decode("ascii")
        with patch.dict(os.environ, {"FI_GATEWAY_CREDENTIALS_MASTER_KEY": key}):
            store = EncryptedFileSecretStore(self.dir)
            store.put("r1", SecretValue(SECRET_A))
            self.assertTrue(secret_equals(store.get("r1"), SECRET_A))

    def test_encrypted_file_master_key_from_keyring(self):
        from cryptography.fernet import Fernet

        fake = _FakeKeyring()
        key = Fernet.generate_key().decode("ascii")
        fake.set_password("svc", "user", key)
        store = EncryptedFileSecretStore(
            self.dir, keyring_module=fake,
            keyring_service="svc", keyring_user="user",
        )
        store.put("r1", SecretValue(SECRET_A))
        self.assertTrue(secret_equals(store.get("r1"), SECRET_A))

    def test_encrypted_file_reads_legacy_keyring_service(self):
        from cryptography.fernet import Fernet

        fake = _FakeKeyring()
        key = Fernet.generate_key().decode("ascii")
        fake.set_password("fi-gateway-credentials", "master-key", key)
        store = EncryptedFileSecretStore(self.dir, keyring_module=fake)
        self.assertEqual(store._key_source,
                         "keyring:fi-gateway-credentials/master-key")

    def test_encrypted_file_generates_and_persists_master_key(self):
        fake = _FakeKeyring()
        store = EncryptedFileSecretStore(
            self.dir, keyring_module=fake,
            keyring_service="svc", keyring_user="user",
        )
        store.put("r1", SecretValue(SECRET_A))
        # The generated key was persisted for future runs.
        stored = fake.get_password("svc", "user")
        self.assertTrue(stored)
        again = EncryptedFileSecretStore(
            self.dir, keyring_module=fake,
            keyring_service="svc", keyring_user="user",
        )
        self.assertTrue(secret_equals(again.get("r1"), SECRET_A))

    def test_encrypted_file_without_any_master_key_source(self):
        with patch.dict(os.environ, {}, clear=True), patch(
            "gateway.credentials.store._import_keyring", return_value=None
        ):
            with self.assertRaises(SecretStoreUnavailable) as ctx:
                EncryptedFileSecretStore(self.dir)
        self.assertIn("master key", str(ctx.exception))

    def test_encrypted_file_wrong_key_fails_loudly(self):
        from cryptography.fernet import Fernet

        store = EncryptedFileSecretStore(
            self.dir, master_key=Fernet.generate_key()
        )
        store.put("r1", SecretValue(SECRET_A))
        with self.assertRaises(SecretStoreError) as ctx:
            EncryptedFileSecretStore(self.dir, master_key=Fernet.generate_key())
        _assert_no_secrets(self, str(ctx.exception))

    def test_stores_use_0600_permissions(self):
        from cryptography.fernet import Fernet

        key = Fernet.generate_key()
        EncryptedFileSecretStore(self.dir, master_key=key).put(
            "r1", SecretValue(SECRET_A)
        )
        self.assertEqual(os.stat(self.dir + "/secrets.enc").st_mode & 0o777, 0o600)
        with patch.dict(os.environ, {"FI_GATEWAY_ALLOW_PLAINTEXT_SECRETS": "1"}):
            pstore = PlaintextFileSecretStore(self.dir + "/plain")
        pstore.put("r1", SecretValue(SECRET_A))
        self.assertEqual(
            os.stat(self.dir + "/plain/secrets.json").st_mode & 0o777, 0o600
        )


class PlaintextStoreRefusalTests(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.dir = self._tmp.name

    def test_refuses_without_opt_in(self):
        with self.assertRaises(PlaintextStoreRefused) as ctx:
            PlaintextFileSecretStore(self.dir)
        self.assertIn("opt-in", str(ctx.exception))

    def test_allows_with_explicit_opt_in_and_warns_loudly(self):
        with self.assertLogs("gateway.credentials.store", level="WARNING") as logs:
            PlaintextFileSecretStore(self.dir, allow_plaintext=True)
        self.assertTrue(any("PLAINTEXT" in line for line in logs.output))

    def test_roundtrip_when_opted_in(self):
        with patch.dict(os.environ, {"FI_GATEWAY_ALLOW_PLAINTEXT_SECRETS": "true"}):
            store = PlaintextFileSecretStore(self.dir)
        store.put("r1", SecretValue(SECRET_A))
        self.assertTrue(secret_equals(store.get("r1"), SECRET_A))
        store.delete("r1")
        with self.assertRaises(CredentialUnavailable):
            store.get("r1")


# ===========================================================================
# Metadata stores
# ===========================================================================


class MetadataStoreTests(unittest.TestCase):
    def _record(self, **overrides):
        defaults = dict(
            credential_id="crd-1", provider="openai", account="main",
            version=1, status="active", created_at=10.0,
            expires_at=None, fingerprint="ff" * 6, parent_version=None,
            secret_ref="secret/abc",
        )
        defaults.update(overrides)
        return CredentialRecord(**defaults)

    def _stores(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        return [
            ("memory", SqliteMetadataStore(self._tmp.name + "/m.sqlite3")),
        ]

    def _sqlite_only(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        return SqliteMetadataStore(self._tmp.name + "/m.sqlite3")

    def test_put_get_list_roundtrip(self):
        store = self._sqlite_only()
        record = self._record()
        store.put_record(record)
        self.assertEqual(store.get_record("crd-1", 1), record)
        self.assertEqual(store.list_records(), [record])
        self.assertIsNone(store.get_record("crd-1", 2))

    def test_status_update_preserves_immutable_fields(self):
        store = self._sqlite_only()
        store.put_record(self._record())
        store.put_record(self._record(status="revoked"))
        self.assertEqual(store.get_record("crd-1", 1).status, "revoked")

    def test_immutable_field_mutation_rejected(self):
        store = self._sqlite_only()
        store.put_record(self._record())
        with self.assertRaises(Exception):
            store.put_record(self._record(provider="other"))
        with self.assertRaises(Exception):
            store.put_record(self._record(fingerprint="diff"))

    def test_audit_append_and_read(self):
        store = self._sqlite_only()
        store.append_audit(
            {"ts": 1.0, "action": "registered", "credential_id": "crd-1",
             "version": 1, "provider": "openai", "account": "main",
             "actor": "op", "detail": "d1"}
        )
        store.append_audit(
            {"ts": 2.0, "action": "selected", "credential_id": "crd-1",
             "version": 1, "provider": "openai", "account": "main",
             "actor": "gateway", "detail": "d2"}
        )
        events = store.read_audit(10)
        self.assertEqual([e["action"] for e in events], ["registered", "selected"])
        self.assertEqual(store.read_audit(1)[0]["action"], "selected")

    def test_operation_roundtrip_and_update(self):
        store = self._sqlite_only()
        operation = {
            "operation_id": "rotation-revocation:crd-1:2:crd-1:1",
            "kind": "rotation_revocation", "provider": "openai",
            "account": "main", "fingerprint": "opaque-fingerprint",
            "status": "pending", "created_at": 10.0, "updated_at": 10.0,
            "credential_id": "crd-1", "version": 1,
            "related_credential_id": "crd-1", "related_version": 2,
            "actor": "operator", "detail": "outcome pending",
        }
        store.put_operation(operation)
        self.assertEqual(store.get_operation(operation["operation_id"]),
                         operation)
        updated = store.transition_operation(
            operation["operation_id"], expected_status="pending",
            status="verified", updated_at=11.0,
            detail="provider confirmed revocation",
        )
        self.assertIsNotNone(updated)
        self.assertEqual(updated["status"], "verified")
        self.assertIsNone(store.transition_operation(
            operation["operation_id"], expected_status="pending",
            status="failed", updated_at=12.0, detail="stale transition",
        ))
        self.assertEqual(store.list_operations(), [updated])

    def test_operation_schema_migrates_legacy_table(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        path = self._tmp.name + "/legacy.sqlite3"
        connection = sqlite3.connect(path)
        connection.execute(
            """CREATE TABLE credential_operations (
                operation_id TEXT PRIMARY KEY,
                provider TEXT NOT NULL,
                account TEXT NOT NULL,
                fingerprint TEXT NOT NULL,
                status TEXT NOT NULL,
                created_at REAL NOT NULL,
                credential_id TEXT NOT NULL DEFAULT '',
                version INTEGER,
                actor TEXT NOT NULL DEFAULT ''
            )"""
        )
        connection.commit()
        connection.close()
        store = SqliteMetadataStore(path)
        operation = {
            "operation_id": "rotation-revocation:crd-1:2:crd-1:1",
            "kind": "rotation_revocation", "provider": "openai",
            "account": "main", "fingerprint": "opaque-fingerprint",
            "status": "pending", "created_at": 10.0, "updated_at": 10.0,
            "credential_id": "crd-1", "version": 1,
            "related_credential_id": "crd-1", "related_version": 2,
            "actor": "operator", "detail": "outcome pending",
        }
        store.put_operation(operation)
        self.assertEqual(store.get_operation(operation["operation_id"]),
                         operation)

    def test_no_secret_values_in_database_file(self):
        store = self._sqlite_only()
        store.put_record(self._record(secret_ref="secret/abc"))
        store.close()
        with open(self._tmp.name + "/m.sqlite3", "rb") as fh:
            raw = fh.read().decode("latin-1")
        for secret in (SECRET_A, SECRET_B, SECRET_C):
            self.assertNotIn(secret, raw)


# ===========================================================================
# Credential manager — capability table rows
# ===========================================================================


class CredentialManagerTests(unittest.TestCase):
    def setUp(self):
        self.manager = CredentialManager()

    # -- multiple keys -----------------------------------------------------

    def test_multiple_credentials_per_provider_account(self):
        r1 = self.manager.register("openai", "main", SECRET_A, actor="op")
        r2 = self.manager.register("openai", "main", SECRET_B, actor="op")
        self.assertNotEqual(r1.credential_id, r2.credential_id)
        self.assertEqual(r1.provider, r2.provider)
        self.assertEqual(r1.account, r2.account)
        selected = self.manager.select("openai", "main")
        self.assertIn(selected.credential_id, {r1.credential_id, r2.credential_id})

    # -- versioning --------------------------------------------------------

    def test_ids_and_versions_are_immutable(self):
        record = self.manager.register("openai", "main", SECRET_A)
        again = self.manager.get_record(record.credential_id)
        self.assertEqual(again.credential_id, record.credential_id)
        self.assertEqual(again.version, 1)
        with self.assertRaises(Exception):
            record.status = "revoked"  # type: ignore[misc]
        with self.assertRaises(CredentialNotFound):
            self.manager.get_record("crd-does-not-exist")

    def test_versions_increment_within_a_lineage(self):
        self.manager.register("openai", "main", SECRET_A)
        outcome = self.manager.rotate("openai", "main", SECRET_B, actor="op")
        self.assertEqual(outcome.promoted.version, 2)
        self.assertEqual(outcome.promoted.parent_version, 1)
        v1 = self.manager.get_record(outcome.promoted.credential_id, 1)
        v2 = self.manager.get_record(outcome.promoted.credential_id, 2)
        self.assertEqual(v1.version, 1)
        self.assertEqual(v2.version, 2)

    # -- selection ----------------------------------------------------------

    def test_select_returns_none_for_unknown_combinations(self):
        self.manager.register("openai", "main", SECRET_A)
        self.assertIsNone(self.manager.select("openai", "other"))
        self.assertIsNone(self.manager.select("anthropic", "main"))
        with self.assertRaises(ValueError):
            self.manager.select("openai", "")
        with self.assertRaises(ValueError):
            self.manager.select("", "main")

    # -- promotion ----------------------------------------------------------

    def test_promote_requires_existing_record(self):
        with self.assertRaises(CredentialNotFound):
            self.manager.promote("crd-none", 1, actor="op")


class RotationTests(unittest.TestCase):
    def setUp(self):
        self.manager = CredentialManager()
        self.record = self.manager.register("openai", "main", SECRET_A, actor="op")

    def test_rotation_promotes_replacement_without_restart(self):
        outcome = self.manager.rotate("openai", "main", SECRET_B, actor="op")
        self.assertIsInstance(outcome, RotationOutcome)
        self.assertTrue(outcome.success)
        self.assertEqual(outcome.promoted.version, 2)
        self.assertEqual(outcome.retired.version, 1)
        selected = self.manager.select("openai", "main")
        self.assertEqual(selected.version, 2)
        # New secret is in force; old is retired but resolvable.
        self.assertTrue(secret_equals(
            self.manager.secret_for(outcome.promoted), SECRET_B
        ))
        self.assertTrue(secret_equals(
            self.manager.secret_for(outcome.retired), SECRET_A
        ))

    def test_rotation_honest_about_unsupported_provider_revocation(self):
        outcome = self.manager.rotate("openai", "main", SECRET_B, actor="op")
        self.assertFalse(outcome.provider_revocation_performed)
        self.assertEqual(outcome.provider_revocation_status, "unsupported")
        self.assertIn("NOT revoked at the provider", outcome.provider_revocation_detail)
        rotated_events = [
            e for e in self.manager.audit_log() if e["action"] == ACTION_ROTATED
        ]
        self.assertEqual(len(rotated_events), 1)
        self.assertIn("provider_revocation_performed=False", rotated_events[0]["detail"])
        operation, = self.manager.status()["operations"]
        self.assertEqual(operation["kind"], "rotation_revocation")
        self.assertEqual(operation["status"], "unsupported")
        self.assertNotIn("fingerprint", operation)

    def test_rotation_can_require_provider_validation(self):
        outcome = self.manager.rotate(
            "openai", "main", SECRET_B, actor="op",
            require_provider_validation=True,
        )
        self.assertFalse(outcome.success)
        self.assertFalse(outcome.validation_performed)
        self.assertIn("requires provider-side validation", outcome.failure_reason)
        self.assertEqual(self.manager.select("openai", "main").version, 1)
        candidate = self.manager.get_record(self.record.credential_id, 2)
        self.assertEqual(candidate.status, "inactive")

    def test_validation_timeout_fails_closed_without_promoting_candidate(self):
        entered = threading.Event()
        release = threading.Event()
        finished = threading.Event()

        class BlockingValidationAdapter(_ValidatingAdapter):
            def validate(self, record, secret):
                self.validate_calls.append((record, secret))
                entered.set()
                release.wait(timeout=2)
                finished.set()
                return ValidationOutcome(
                    performed=True, ok=True, detail="synthetic check")

        adapter = BlockingValidationAdapter("openai")
        registry = ProviderRegistry()
        registry.register_adapter(adapter)
        manager = CredentialManager(MemoryCredentialStore(), registry)
        original = manager.register("openai", "main", SECRET_A, actor="op")

        started = time.monotonic()
        try:
            outcome = manager.rotate(
                "openai", "main", SECRET_B, actor="op",
                require_provider_validation=True,
                validation_timeout_s=0.05,
            )
            elapsed = time.monotonic() - started

            self.assertTrue(entered.is_set())
            self.assertLess(elapsed, 1.0)
            self.assertFalse(outcome.success)
            self.assertTrue(outcome.validation_performed)
            self.assertEqual(
                outcome.validation_detail,
                "provider candidate validation timed out; candidate was not promoted",
            )
            self.assertEqual(manager.select("openai", "main").version, 1)
            self.assertEqual(
                manager.get_record(original.credential_id, 2).status,
                "inactive",
            )
        finally:
            release.set()

        self.assertTrue(finished.wait(timeout=1))
        self.assertEqual(manager.select("openai", "main").version, 1)

    def test_rotation_performs_provider_revocation_when_supported(self):
        adapter = _ValidatingAdapter(
            "openai", validate_ok=True, supports_revoke=True, revoke_performed=True
        )
        registry = ProviderRegistry()
        registry.register_adapter(adapter)
        manager = CredentialManager(MemoryCredentialStore(), registry)
        manager.register("openai", "main", SECRET_A, actor="op")
        outcome = manager.rotate("openai", "main", SECRET_B, actor="op")
        self.assertTrue(outcome.provider_revocation_performed)
        self.assertEqual(outcome.provider_revocation_status, "verified")
        self.assertEqual(len(adapter.revoke_calls), 1)
        revoked_events = [
            e for e in manager.audit_log() if e["action"] == ACTION_REVOKED
        ]
        self.assertTrue(
            any(e["detail"] == "provider confirmed revocation"
                for e in revoked_events)
        )

    def test_rotation_defers_provider_revoke_when_drain_state_is_unknown(self):
        adapter = _ValidatingAdapter(
            "openai", validate_ok=True, supports_revoke=True,
            revoke_performed=True,
        )
        registry = ProviderRegistry()
        registry.register_adapter(adapter)
        manager = CredentialManager(MemoryCredentialStore(), registry)
        manager.register("openai", "main", SECRET_A, actor="op")

        # A failed in-flight count is not proof that the retired key is
        # unused. The replacement can be promoted, but provider revocation
        # must wait for a future operation that can confirm the drain.
        with patch.object(
                manager, "inflight_count",
                side_effect=RuntimeError("synthetic lease store outage")):
            outcome = manager.rotate("openai", "main", SECRET_B, actor="op")

        self.assertTrue(outcome.success)
        self.assertEqual(outcome.promoted.version, 2)
        self.assertEqual(outcome.retired.version, 1)
        self.assertFalse(outcome.provider_revocation_performed)
        self.assertEqual(outcome.provider_revocation_status, "deferred")
        self.assertIn("revocation deferred", outcome.provider_revocation_detail)
        self.assertIn("zero leases not confirmed", outcome.provider_revocation_detail)
        self.assertEqual(adapter.revoke_calls, [])
        operation, = manager.status()["operations"]
        self.assertEqual(operation["status"], "deferred")

    def test_rotation_reports_provider_revocation_failure(self):
        adapter = _ValidatingAdapter(
            "openai", validate_ok=True, supports_revoke=True,
            revoke_performed=False)
        registry = ProviderRegistry()
        registry.register_adapter(adapter)
        manager = CredentialManager(MemoryCredentialStore(), registry)
        manager.register("openai", "main", SECRET_A, actor="op")

        outcome = manager.rotate("openai", "main", SECRET_B, actor="op")

        self.assertFalse(outcome.provider_revocation_performed)
        self.assertEqual(outcome.provider_revocation_status, "failed")
        operation, = manager.status()["operations"]
        self.assertEqual(operation["status"], "failed")

    def test_rotation_with_validation(self):
        adapter = _ValidatingAdapter("openai", validate_ok=True)
        registry = ProviderRegistry()
        registry.register_adapter(adapter)
        manager = CredentialManager(MemoryCredentialStore(), registry)
        manager.register("openai", "main", SECRET_A, actor="op")
        outcome = manager.rotate("openai", "main", SECRET_B, actor="op")
        self.assertTrue(outcome.success)
        self.assertTrue(outcome.validation_performed)
        self.assertEqual(len(adapter.validate_calls), 1)
        self.assertTrue(secret_equals(adapter.validate_calls[0][1], SECRET_B))

    def test_failed_validation_aborts_rotation(self):
        adapter = _ValidatingAdapter("openai", validate_ok=False)
        registry = ProviderRegistry()
        registry.register_adapter(adapter)
        manager = CredentialManager(MemoryCredentialStore(), registry)
        manager.register("openai", "main", SECRET_A, actor="op")
        outcome = manager.rotate("openai", "main", SECRET_B, actor="op")
        self.assertFalse(outcome.success)
        self.assertIsNone(outcome.promoted)
        # Old version untouched; candidate stays inactive and unassignable.
        self.assertEqual(manager.select("openai", "main").version, 1)
        candidate = manager.get_record(outcome.validation_detail and
                                       manager.select("openai", "main").credential_id, 2)
        self.assertEqual(candidate.status, "inactive")
        failures = [
            e for e in manager.audit_log() if e["action"] == ACTION_ROTATE_FAILED
        ]
        self.assertEqual(len(failures), 1)

    def test_bootstrap_rotation_for_unknown_provider_account(self):
        outcome = self.manager.rotate("anthropic", "main", SECRET_B, actor="op")
        self.assertTrue(outcome.success)
        self.assertIsNone(outcome.retired)
        self.assertEqual(outcome.promoted.version, 1)
        self.assertIs(self.manager.select("anthropic", "main"), outcome.promoted)

    def test_rotation_recovers_a_quarantined_lineage(self):
        self.manager.quarantine(
            self.record.credential_id, reason="401 from provider", actor="op"
        )
        self.assertIsNone(self.manager.select("openai", "main"))
        outcome = self.manager.rotate("openai", "main", SECRET_B, actor="op")
        self.assertTrue(outcome.success)
        self.assertEqual(outcome.promoted.credential_id, self.record.credential_id)
        self.assertIs(
            self.manager.select("openai", "main"), outcome.promoted
        )

    def test_overlapping_rotations_cannot_leave_older_candidate_active(self):
        """A late validation must not roll back a newer promoted version."""
        v2_validating = threading.Event()
        release_v2 = threading.Event()

        class OrderedAdapter(_ValidatingAdapter):
            def validate(self, record, secret):
                self.validate_calls.append((record, secret))
                if record.version == 2:
                    v2_validating.set()
                    if not release_v2.wait(3):
                        raise TimeoutError("test did not release version 2")
                return ValidationOutcome(
                    performed=True, ok=True, detail="ordered synthetic check")

        adapter = OrderedAdapter("openai")
        registry = ProviderRegistry()
        registry.register_adapter(adapter)
        manager = CredentialManager(MemoryCredentialStore(), registry)
        original = manager.register("openai", "main", SECRET_A, actor="op")
        first_result = {}
        first_error = []

        def rotate_b():
            try:
                first_result["outcome"] = manager.rotate(
                    "openai", "main", SECRET_B, actor="operator-b")
            except Exception as exc:  # surfaced by the assertions below
                first_error.append(exc)

        first = threading.Thread(target=rotate_b)
        first.start()
        newer = None
        try:
            self.assertTrue(
                v2_validating.wait(2), "version 2 never reached validation")
            newer = manager.rotate(
                "openai", "main", SECRET_C, actor="operator-c")
        finally:
            release_v2.set()
            first.join(3)

        self.assertFalse(first.is_alive(), "older rotation did not terminate")
        self.assertEqual(first_error, [])
        self.assertIsNotNone(newer)
        self.assertTrue(newer.success)
        self.assertEqual(newer.promoted.version, 3)
        self.assertFalse(first_result["outcome"].success)
        active = manager.select("openai", "main")
        self.assertIsNotNone(active)
        self.assertEqual(active.credential_id, original.credential_id)
        self.assertEqual(active.version, 3)
        self.assertEqual(
            manager.get_record(original.credential_id, 2).status, "inactive")
        promoted_v2 = [
            event for event in manager.audit_log()
            if event["credential_id"] == original.credential_id
            and event["version"] == 2
            and event["action"] == ACTION_PROMOTED
        ]
        self.assertEqual(promoted_v2, [])

    def test_rotation_retry_after_staged_candidate_reuses_one_version(self):
        """A restart after durable staging must resume, not duplicate, a key."""
        with tempfile.TemporaryDirectory() as directory:
            store = _durable_rotation_test_store(directory)
            registry = ProviderRegistry()
            first_manager = CredentialManager(store, registry)
            original = first_manager.register(
                "openai", "main", SECRET_A, actor="op")

            def interrupt_after_stage(_provider):
                raise SystemExit("synthetic interruption after candidate stage")

            first_manager.provider_adapter = interrupt_after_stage
            with self.assertRaisesRegex(SystemExit, "synthetic interruption"):
                first_manager.rotate("openai", "main", SECRET_B, actor="op")
            self.assertEqual(first_manager.select("openai", "main").version, 1)
            self.assertEqual(
                first_manager.get_record(original.credential_id, 2).status,
                "inactive")

            # Close and reconstruct both persistent backends, modeling a new
            # process loading the committed metadata and encrypted secret.
            store.close()
            recovered_store = _durable_rotation_test_store(directory)
            adapter = _ValidatingAdapter("openai", validate_ok=True)
            registry.register_adapter(adapter)
            recovered = CredentialManager(recovered_store, registry)
            outcome = recovered.rotate("openai", "main", SECRET_B, actor="op")

            self.assertTrue(outcome.success)
            self.assertEqual(
                outcome.promoted.credential_id, original.credential_id)
            self.assertEqual(outcome.promoted.version, 2)
            versions = {
                row["version"] for row in recovered.status()["credentials"]
                if row["credential_id"] == original.credential_id
            }
            self.assertEqual(versions, {1, 2})
            staged_events = [
                event for event in recovered.audit_log()
                if event["action"] == ACTION_REGISTERED
                and event["credential_id"] == original.credential_id
                and event["version"] == 2
            ]
            self.assertEqual(len(staged_events), 1)
            recovered_store.close()

    def test_rotation_retry_after_validation_before_promotion_reuses_candidate(self):
        """Validation is safely repeated after manager reconstruction."""
        with tempfile.TemporaryDirectory() as directory:
            store = _durable_rotation_test_store(directory)
            adapter = _ValidatingAdapter(
                "openai", validate_ok=True, supports_revoke=True,
                revoke_performed=True,
            )
            registry = ProviderRegistry()
            registry.register_adapter(adapter)
            interrupted = CredentialManager(store, registry)
            original = interrupted.register(
                "openai", "main", SECRET_A, actor="op")

            def stop_before_promotion(*_args, **_kwargs):
                raise SystemExit("synthetic interruption before promotion")

            interrupted.activate = stop_before_promotion
            with self.assertRaisesRegex(SystemExit, "before promotion"):
                interrupted.rotate("openai", "main", SECRET_B, actor="op")
            self.assertEqual(len(adapter.validate_calls), 1)
            self.assertEqual(interrupted.select("openai", "main").version, 1)
            operation, = interrupted.status()["operations"]
            self.assertEqual(operation["status"], "promotion_pending")
            self.assertEqual(operation["credential_id"], original.credential_id)
            self.assertEqual(operation["version"], 1)
            self.assertEqual(operation["related_version"], 2)
            store.close()

            recovered_store = _durable_rotation_test_store(directory)
            recovered = CredentialManager(recovered_store, registry)
            outcome = recovered.rotate("openai", "main", SECRET_B, actor="op")

            self.assertTrue(outcome.success)
            self.assertEqual(outcome.promoted.version, 2)
            self.assertEqual(outcome.retired.version, 1)
            self.assertEqual(len(adapter.revoke_calls), 1)
            self.assertEqual(adapter.revoke_calls[0][0].version, 1)
            self.assertEqual(len(adapter.validate_calls), 2)
            versions = {
                row["version"] for row in recovered.status()["credentials"]
                if row["credential_id"] == original.credential_id
            }
            self.assertEqual(versions, {1, 2})
            recovered_store.close()

    def test_simultaneous_same_secret_rotations_promote_and_audit_once(self):
        barrier = threading.Barrier(2)

        class ConcurrentAdapter(_ValidatingAdapter):
            def validate(self, record, secret):
                self.validate_calls.append((record, secret))
                barrier.wait(timeout=3)
                return ValidationOutcome(
                    performed=True, ok=True, detail="concurrent synthetic check")

        adapter = ConcurrentAdapter("openai", validate_ok=True)
        registry = ProviderRegistry()
        registry.register_adapter(adapter)
        manager = CredentialManager(MemoryCredentialStore(), registry)
        original = manager.register("openai", "main", SECRET_A, actor="op")
        outcomes = []
        errors = []

        def rotate_same_secret():
            try:
                outcomes.append(manager.rotate(
                    "openai", "main", SECRET_B, actor="same-secret-race"))
            except Exception as exc:  # surfaced below with thread identity
                errors.append(exc)

        threads = [threading.Thread(target=rotate_same_secret) for _ in range(2)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=5)

        self.assertTrue(all(not thread.is_alive() for thread in threads))
        self.assertEqual(errors, [])
        self.assertEqual(len(outcomes), 2)
        self.assertTrue(all(outcome.success for outcome in outcomes))
        self.assertEqual({outcome.promoted.version for outcome in outcomes}, {2})
        self.assertEqual(manager.select("openai", "main").version, 2)
        self.assertEqual(len(adapter.validate_calls), 2)
        events = manager.audit_log()
        promoted = [
            event for event in events
            if event["action"] == ACTION_PROMOTED
            and event["credential_id"] == original.credential_id
            and event["version"] == 2
        ]
        rotated = [
            event for event in events if event["action"] == ACTION_ROTATED
        ]
        self.assertEqual(len(promoted), 1)
        self.assertEqual(len(rotated), 1)

    def test_retry_after_uncertain_provider_revocation_does_not_revoke_twice(self):
        with tempfile.TemporaryDirectory() as directory:
            store = _durable_rotation_test_store(directory)

            class InterruptingRevokeAdapter(_ValidatingAdapter):
                def revoke(self, record, secret):
                    self.revoke_calls.append((record, secret))
                    raise SystemExit("synthetic interruption during revoke")

            adapter = InterruptingRevokeAdapter(
                "openai", validate_ok=True, supports_revoke=True)
            registry = ProviderRegistry()
            registry.register_adapter(adapter)
            interrupted = CredentialManager(store, registry)
            original = interrupted.register(
                "openai", "main", SECRET_A, actor="op")

            with self.assertRaisesRegex(SystemExit, "during revoke"):
                interrupted.rotate("openai", "main", SECRET_B, actor="op")
            self.assertEqual(interrupted.select("openai", "main").version, 2)
            self.assertEqual(len(adapter.revoke_calls), 1)
            pending, = interrupted.status()["operations"]
            self.assertEqual(pending["status"], "revoking")
            self.assertNotIn(SECRET_A, repr(pending))
            self.assertNotIn(SECRET_B, repr(pending))
            self.assertEqual(
                store.get_operation(pending["operation_id"])["status"],
                "revoking",
            )
            store.close()

            recovered_store = _durable_rotation_test_store(directory)
            recovered = CredentialManager(recovered_store, registry)
            outcome = recovered.rotate("openai", "main", SECRET_B, actor="op")

            self.assertTrue(outcome.success)
            self.assertEqual(outcome.promoted.version, 2)
            self.assertEqual(outcome.retired.credential_id,
                             original.credential_id)
            self.assertEqual(outcome.retired.version, 1)
            self.assertFalse(outcome.provider_revocation_performed)
            self.assertEqual(outcome.provider_revocation_status,
                             "reconciliation_required")
            self.assertIn("automatic replay is prohibited",
                          outcome.provider_revocation_detail)
            self.assertEqual(len(adapter.revoke_calls), 1)
            pending, = recovered.status()["operations"]
            self.assertEqual(pending["status"], "reconciliation_required")
            versions = {
                row["version"] for row in recovered.status()["credentials"]
                if row["credential_id"] == original.credential_id
            }
            self.assertEqual(versions, {1, 2})
            reconciled = recovered.reconcile_provider_revocation(
                pending["operation_id"], "verified", actor="operator")
            self.assertEqual(reconciled["status"], "verified")
            self.assertEqual(len(adapter.revoke_calls), 1)
            self.assertEqual(
                recovered.status()["operations"][0]["status"], "verified")
            self.assertTrue(any(
                event["action"] == "revocation_reconciled"
                and event["actor"] == "operator"
                for event in recovered.audit_log()
            ))
            recovered_store.close()

    def test_live_provider_revocation_cannot_be_reconciled_mid_call(self):
        started = threading.Event()
        finish = threading.Event()

        class BlockingRevokeAdapter(_ValidatingAdapter):
            def revoke(self, record, secret):
                self.revoke_calls.append((record, secret))
                started.set()
                if not finish.wait(timeout=3):
                    raise TimeoutError("synthetic test timeout")
                return ProviderOperationOutcome(
                    performed=True, detail="test response contains secret")

        adapter = BlockingRevokeAdapter(
            "openai", validate_ok=True, supports_revoke=True)
        registry = ProviderRegistry()
        registry.register_adapter(adapter)
        manager = CredentialManager(MemoryCredentialStore(), registry)
        manager.register("openai", "main", SECRET_A, actor="op")
        outcomes = []
        worker = threading.Thread(target=lambda: outcomes.append(
            manager.rotate("openai", "main", SECRET_B, actor="op")))
        worker.start()
        self.assertTrue(started.wait(timeout=3))
        operation, = manager.status()["operations"]
        self.assertEqual(operation["status"], "revoking")
        with self.assertRaisesRegex(ValueError, "not awaiting reconciliation"):
            manager.reconcile_provider_revocation(
                operation["operation_id"], "verified", actor="operator")
        finish.set()
        worker.join(timeout=3)
        self.assertFalse(worker.is_alive())
        self.assertEqual(len(outcomes), 1)
        self.assertEqual(outcomes[0].provider_revocation_status, "verified")
        self.assertNotIn(
            "test response contains secret",
            outcomes[0].provider_revocation_detail,
        )
        self.assertNotIn(
            "test response contains secret", repr(manager.audit_log()))
        self.assertEqual(
            manager.status()["operations"][0]["status"], "verified")
        self.assertNotIn("test response contains secret", repr(manager.status()))

    def test_retry_after_promotion_before_drain_resumes_retirement(self):
        with tempfile.TemporaryDirectory() as directory:
            store = _durable_rotation_test_store(directory)
            adapter = _ValidatingAdapter(
                "openai", validate_ok=True, supports_revoke=True,
                revoke_performed=True,
            )
            registry = ProviderRegistry()
            registry.register_adapter(adapter)
            interrupted = CredentialManager(store, registry)
            original = interrupted.register(
                "openai", "main", SECRET_A, actor="op")

            def stop_during_drain(*_args, **_kwargs):
                raise SystemExit("synthetic interruption during drain")

            interrupted.inflight_count = stop_during_drain
            with self.assertRaisesRegex(SystemExit, "during drain"):
                interrupted.rotate("openai", "main", SECRET_B, actor="op")
            self.assertEqual(interrupted.select("openai", "main").version, 2)
            operation, = interrupted.status()["operations"]
            self.assertEqual(operation["status"], "draining")
            self.assertEqual(len(adapter.revoke_calls), 0)
            store.close()

            recovered_store = _durable_rotation_test_store(directory)
            recovered = CredentialManager(recovered_store, registry)
            outcome = recovered.rotate("openai", "main", SECRET_B, actor="op")

            self.assertTrue(outcome.success)
            self.assertEqual(outcome.promoted.version, 2)
            self.assertEqual(outcome.retired.credential_id,
                             original.credential_id)
            self.assertEqual(outcome.provider_revocation_status, "verified")
            self.assertEqual(len(adapter.validate_calls), 1)
            self.assertEqual(len(adapter.revoke_calls), 1)
            operation, = recovered.status()["operations"]
            self.assertEqual(operation["status"], "verified")
            recovered_store.close()

    def test_no_rate_limit_cycling_api_exists(self):
        """Hard constraint: no manager method rotates or switches a
        credential because a rate limit was hit."""
        public_methods = {
            name for name, _member in inspect.getmembers(
                self.manager, predicate=inspect.ismethod
            )
            if not name.startswith("_")
        }
        forbidden_hints = ("rate", "limit", "throttle", "cycle", "cooldown")
        offenders = {
            name for name in public_methods
            if any(hint in name.lower() for hint in forbidden_hints)
        }
        self.assertEqual(offenders, set())
        self.assertEqual(
            public_methods,
            {
                "acquire", "activate", "active_matches", "audit_log", "close",
                "credential_eligible",
                "expire", "get_record", "inflight_count", "install_active",
                "install_active_idempotent", "lease_for_target", "promote",
                "provider_adapter", "purge", "quarantine", "reconcile_operation",
                "reconcile_provider_revocation",
                "register", "release", "resolve_for_principal",
                "revoke", "rotate", "secret_for", "select", "stage_candidate",
                "status",
            },
        )


class InFlightSafetyTests(unittest.TestCase):
    def setUp(self):
        self.manager = CredentialManager()

    def test_inflight_request_keeps_its_version_after_promotion(self):
        record = self.manager.register("openai", "main", SECRET_A, actor="op")
        self.manager.acquire(record)
        outcome = self.manager.rotate("openai", "main", SECRET_B, actor="op")
        # New assignments see the new version...
        self.assertEqual(self.manager.select("openai", "main").version, 2)
        # ...but the in-flight request's assigned version still works.
        self.assertTrue(secret_equals(self.manager.secret_for(record), SECRET_A))
        self.assertEqual(
            self.manager.inflight_count(record.credential_id, 1), 1
        )
        self.manager.release(record)
        self.assertEqual(
            self.manager.inflight_count(record.credential_id, 1), 0
        )

    def test_purged_retired_secret_is_gone_but_active_is_protected(self):
        record = self.manager.register("openai", "main", SECRET_A, actor="op")
        outcome = self.manager.rotate("openai", "main", SECRET_B, actor="op")
        self.manager.acquire(record)
        purged = self.manager.purge(record.credential_id, actor="op")
        self.assertEqual(purged, 0)  # in-flight: not purged
        self.manager.release(record)
        self.assertEqual(self.manager.purge(record.credential_id, actor="op"), 1)
        with self.assertRaises(CredentialUnavailable):
            self.manager.secret_for(record)
        self.assertTrue(secret_equals(
            self.manager.secret_for(outcome.promoted), SECRET_B
        ))


class RevocationTests(unittest.TestCase):
    def setUp(self):
        self.manager = CredentialManager()
        self.record = self.manager.register("openai", "main", SECRET_A, actor="op")

    def test_emergency_revocation_stops_assignment_immediately(self):
        self.manager.revoke(self.record.credential_id, actor="op")
        self.assertIsNone(self.manager.select("openai", "main"))
        stored = self.manager.get_record(self.record.credential_id)
        self.assertEqual(stored.status, "revoked")

    def test_emergency_revocation_cancels_inflight_use(self):
        self.manager.acquire(self.record)
        self.manager.revoke(self.record.credential_id, actor="op")
        with self.assertRaises(CredentialUnavailable):
            self.manager.secret_for(self.record)

    def test_drain_revocation_lets_inflight_finish(self):
        self.manager.acquire(self.record)
        self.manager.revoke(
            self.record.credential_id, actor="op", emergency=False
        )
        self.assertIsNone(self.manager.select("openai", "main"))
        # In-flight use keeps working in drain mode.
        self.assertTrue(secret_equals(self.manager.secret_for(self.record), SECRET_A))
        self.manager.release(self.record)
        self.manager.purge(self.record.credential_id, actor="op")
        with self.assertRaises(CredentialUnavailable):
            self.manager.secret_for(self.record)

    def test_revoke_unknown_credential_raises(self):
        with self.assertRaises(CredentialNotFound):
            self.manager.revoke("crd-none", actor="op")

    def test_revocation_reports_unsupported_provider_side(self):
        self.manager.revoke(self.record.credential_id, actor="op")
        revoked = [
            e for e in self.manager.audit_log() if e["action"] == ACTION_REVOKED
        ]
        self.assertTrue(
            any("NOT performed" in e["detail"] for e in revoked)
        )


class QuarantineTests(unittest.TestCase):
    def setUp(self):
        self.manager = CredentialManager()
        self.record = self.manager.register("openai", "main", SECRET_A, actor="op")

    def test_quarantine_removes_from_service(self):
        self.manager.quarantine(
            self.record.credential_id, reason="confirmed 401", actor="watchdog"
        )
        self.assertIsNone(self.manager.select("openai", "main"))
        stored = self.manager.get_record(self.record.credential_id)
        self.assertEqual(stored.status, "quarantined")

    def test_quarantine_audits_reason_and_actor(self):
        self.manager.quarantine(
            self.record.credential_id, reason="confirmed 401", actor="watchdog"
        )
        events = [
            e for e in self.manager.audit_log()
            if e["action"] == ACTION_QUARANTINED
        ]
        self.assertTrue(events)
        self.assertEqual(events[0]["actor"], "watchdog")
        self.assertIn("confirmed 401", events[0]["detail"])
        self.assertEqual(events[0]["credential_id"], self.record.credential_id)

    def test_quarantined_secret_is_never_selected_but_kept(self):
        self.manager.quarantine(self.record.credential_id, reason="r", actor="op")
        self.assertTrue(secret_equals(
            self.manager.secret_for(self.record), SECRET_A
        ))
        self.assertIsNone(self.manager.select("openai", "main"))


class ExpirationTests(unittest.TestCase):
    def setUp(self):
        self.manager = CredentialManager()

    def test_registered_with_past_expiry_is_never_assigned(self):
        self.manager.register(
            "openai", "main", SECRET_A, expires_at=1.0, actor="op"
        )
        self.assertIsNone(self.manager.select("openai", "main"))

    def test_known_expiration_is_detected_and_blocks_assignment(self):
        record = self.manager.register("openai", "main", SECRET_A, actor="op")
        self.manager.expire(record.credential_id, at=50.0)
        self.assertIsNotNone(self.manager.select("openai", "main", now=40.0))
        self.assertIsNone(self.manager.select("openai", "main", now=60.0))
        stored = self.manager.get_record(record.credential_id)
        self.assertEqual(stored.status, "expired")
        events = [
            e for e in self.manager.audit_log() if e["action"] == ACTION_EXPIRED
        ]
        self.assertTrue(events)


# ===========================================================================
# Provider isolation
# ===========================================================================


class IsolationTests(unittest.TestCase):
    """Hard invariant: selection NEVER falls back across providers or
    accounts. Three credentials across two providers and two accounts."""

    def setUp(self):
        self.manager = CredentialManager()
        self.ax = self.manager.register("openai", "acct-x", SECRET_A, actor="op")
        self.ay = self.manager.register("openai", "acct-y", SECRET_B, actor="op")
        self.bx = self.manager.register("anthropic", "acct-x", SECRET_C, actor="op")

    def test_selection_is_exact_per_provider_and_account(self):
        self.assertIs(self.manager.select("openai", "acct-x"), self.ax)
        self.assertIs(self.manager.select("openai", "acct-y"), self.ay)
        self.assertIs(self.manager.select("anthropic", "acct-x"), self.bx)

    def test_unknown_combinations_never_receive_a_credential(self):
        self.assertIsNone(self.manager.select("openai", "acct-z"))
        self.assertIsNone(self.manager.select("anthropic", "acct-y"))
        self.assertIsNone(self.manager.select("mistral", "acct-x"))

    def test_revocation_is_isolated_to_its_own_credential(self):
        self.manager.revoke(self.ax.credential_id, actor="op")
        self.assertIsNone(self.manager.select("openai", "acct-x"))
        self.assertIs(self.manager.select("openai", "acct-y"), self.ay)
        self.assertIs(self.manager.select("anthropic", "acct-x"), self.bx)

    def test_staging_rejects_cross_lineage_provider_mismatch(self):
        with self.assertRaises(ValueError):
            self.manager.stage_candidate(
                "anthropic", "acct-x", SECRET_B,
                lineage_id=self.ax.credential_id, actor="op",
            )

    def test_same_managed_secret_cannot_be_registered_to_another_identity(self):
        with patch.dict(os.environ, {"LOCUS_SHARED_CREDENTIAL_POLICY": ""}):
            manager = CredentialManager()
            secret = "same-provider-key-value"
            manager.register("freeinference", "production", secret)
            with self.assertRaises(CredentialIdentityCollision) as caught:
                manager.register("freeinference_staging", "staging", secret)
        self.assertNotIn(secret, str(caught.exception))
        self.assertIn("managed:freeinference/production", str(caught.exception))
        self.assertIn("managed:freeinference_staging/staging", str(caught.exception))

    def test_managed_secret_sharing_requires_exact_explicit_policy_pair(self):
        policy = (
            "managed:freeinference/production+"
            "managed:freeinference_staging/staging")
        with patch.dict(os.environ, {"LOCUS_SHARED_CREDENTIAL_POLICY": policy}):
            manager = CredentialManager()
            secret = "explicit-shared-provider-key"
            production = manager.register(
                "freeinference", "production", secret)
            staging = manager.register(
                "freeinference_staging", "staging", secret)
        self.assertIs(manager.select("freeinference", "production"), production)
        self.assertIs(manager.select("freeinference_staging", "staging"), staging)

    def test_runtime_managed_registration_rejects_active_environment_key_alias(self):
        with patch.dict(os.environ, {"LOCUS_SHARED_CREDENTIAL_POLICY": ""}):
            manager = CredentialManager()
            manager._set_external_identity_credentials({
                "env:FI_GW_OPENROUTER_API_KEY": "env-bound-provider-key",
            })
            with self.assertRaises(CredentialIdentityCollision):
                manager.register("custom-provider", "primary",
                                 "env-bound-provider-key")

    def test_runtime_candidate_promotion_rechecks_environment_key_alias(self):
        pair = ("env:FI_GW_OPENROUTER_API_KEY+"
                "managed:custom-provider/primary")
        with patch.dict(os.environ, {"LOCUS_SHARED_CREDENTIAL_POLICY": pair}):
            manager = CredentialManager()
            manager._set_external_identity_credentials({
                "env:FI_GW_OPENROUTER_API_KEY": "env-bound-provider-key",
            })
            candidate = manager.stage_candidate(
                "custom-provider", "primary", "env-bound-provider-key")
        with patch.dict(os.environ, {"LOCUS_SHARED_CREDENTIAL_POLICY": ""}):
            with self.assertRaises(CredentialIdentityCollision):
                manager.activate(candidate.credential_id, candidate.version)

    def test_managed_rotation_candidate_cannot_alias_another_identity(self):
        with patch.dict(os.environ, {"LOCUS_SHARED_CREDENTIAL_POLICY": ""}):
            manager = CredentialManager()
            manager.register("openai", "production", "key-for-account-a")
            with self.assertRaises(CredentialIdentityCollision):
                manager.stage_candidate(
                    "openai", "staging", "key-for-account-a")

    def test_promotion_rechecks_sharing_policy_after_candidate_was_staged(self):
        policy = "managed:openai/production+managed:openai/staging"
        with patch.dict(os.environ, {"LOCUS_SHARED_CREDENTIAL_POLICY": policy}):
            manager = CredentialManager()
            manager.register("openai", "production", "shared-staged-key")
            candidate = manager.stage_candidate(
                "openai", "staging", "shared-staged-key")
        with patch.dict(os.environ, {"LOCUS_SHARED_CREDENTIAL_POLICY": ""}):
            with self.assertRaises(CredentialIdentityCollision):
                manager.activate(candidate.credential_id, candidate.version)
        self.assertIsNone(manager.select("openai", "staging"))

    def test_startup_rejects_persisted_managed_secret_aliases(self):
        with patch.dict(os.environ, {"LOCUS_SHARED_CREDENTIAL_POLICY": ""}):
            store = MemoryCredentialStore()
            shared = SecretValue.wrap("persisted-shared-key")
            records = (
                CredentialRecord(
                    credential_id="crd-production", provider="freeinference",
                    account="production", version=1, status="active",
                    created_at=1.0, fingerprint=shared.fingerprint(),
                    secret_ref="secret/production"),
                CredentialRecord(
                    credential_id="crd-staging", provider="freeinference_staging",
                    account="staging", version=1, status="active",
                    created_at=1.0, fingerprint=shared.fingerprint(),
                    secret_ref="secret/staging"),
            )
            for record in records:
                store.put_secret(record.secret_ref, shared)
                store.put_record(record)
            with self.assertRaises(CredentialIdentityCollision):
                CredentialManager(store=store)

    def test_provider_registry_never_falls_back_across_providers(self):
        adapter = _ValidatingAdapter("openai")
        registry = ProviderRegistry()
        registry.register_adapter(adapter)
        self.assertIs(registry.adapter_for("openai"), adapter)
        fallback = registry.adapter_for("anthropic")
        self.assertIsNot(fallback, adapter)
        self.assertFalse(fallback.supports_revoke())
        self.assertFalse(fallback.supports_create())
        self.assertFalse(fallback.supports_validate())


# ===========================================================================
# Provider capability honesty
# ===========================================================================


class ProviderCapabilityTests(unittest.TestCase):
    def test_default_adapter_reports_unsupported(self):
        adapter = ProviderCredentialAdapter()
        self.assertFalse(adapter.supports_create())
        self.assertFalse(adapter.supports_revoke())
        self.assertFalse(adapter.supports_validate())
        record = CredentialRecord(
            credential_id="crd-1", provider="p", account="a",
            version=1, status="active", created_at=1.0,
        )
        validation = adapter.validate(record, None)
        self.assertFalse(validation.performed)
        revocation = adapter.revoke(record, None)
        self.assertFalse(revocation.performed)
        self.assertIn("NOT revoked", revocation.detail)
        creation = adapter.create("a")
        self.assertFalse(creation.performed)


# ===========================================================================
# Principal composition
# ===========================================================================


class PrincipalCompositionTests(unittest.TestCase):
    def test_principal_credential_id_resolves_to_record(self):
        manager = CredentialManager()
        record = manager.register("openai", "main", SECRET_A, actor="op")
        principal = _make_principal(record.credential_id)
        self.assertIs(manager.resolve_for_principal(principal), record)

    def test_revoked_principal_credential_does_not_resolve(self):
        manager = CredentialManager()
        record = manager.register("openai", "main", SECRET_A, actor="op")
        principal = _make_principal(record.credential_id)
        manager.revoke(record.credential_id, actor="op")
        self.assertIsNone(manager.resolve_for_principal(principal))

    def test_unknown_principal_credential_does_not_resolve(self):
        manager = CredentialManager()
        self.assertIsNone(manager.resolve_for_principal(_make_principal("crd-none")))


# ===========================================================================
# Audit
# ===========================================================================


class AuditTests(unittest.TestCase):
    def setUp(self):
        self.manager = CredentialManager()
        self.record = self.manager.register("openai", "main", SECRET_A, actor="op")

    def test_actions_capture_who_what_when(self):
        self.manager.select("openai", "main")
        self.manager.promote(
            self.manager.rotate("openai", "main", SECRET_B, actor="op").promoted.credential_id,
            2, actor="op",
        )
        self.manager.quarantine(self.record.credential_id, reason="401", actor="sec")
        self.manager.revoke(self.record.credential_id, actor="sec")
        events = self.manager.audit_log()
        actions = {e["action"] for e in events}
        self.assertTrue(
            {ACTION_REGISTERED, ACTION_SELECTED, ACTION_PROMOTED,
             ACTION_DISABLED, ACTION_ROTATED, ACTION_QUARANTINED,
             ACTION_REVOKED} <= actions
        )
        for event in events:
            self.assertIn("ts", event)
            self.assertIn("actor", event)
            self.assertIsInstance(event["ts"], float)
            self.assertTrue(event["credential_id"])
        quarantined = [e for e in events if e["action"] == ACTION_QUARANTINED][0]
        self.assertEqual(quarantined["provider"], "openai")
        self.assertEqual(quarantined["account"], "main")
        self.assertEqual(quarantined["actor"], "sec")

    def test_audit_never_contains_secret_values(self):
        self.manager.rotate("openai", "main", SECRET_B, actor="op")
        self.manager.select("openai", "main")
        self.manager.revoke(self.record.credential_id, actor="op")
        self.manager.expire(self.record.credential_id, at=1.0)
        self.manager.purge(self.record.credential_id, actor="op")
        dump = json.dumps(self.manager.audit_log())
        _assert_no_secrets(self, dump)

    def test_audit_trail_refuses_secret_material(self):
        store = MemoryCredentialStore()
        trail = AuditTrail(store)
        with self.assertRaises(TypeError):
            trail.append(
                ts=1.0, action=ACTION_REGISTERED, credential_id="crd-1",
                version=1, provider="p", account="a", actor="op",
                detail=SecretValue(SECRET_A),  # type: ignore[arg-type]
            )
        self.assertEqual(store.read_audit(10), [])


# ===========================================================================
# Secret protection in exports and objects
# ===========================================================================


class SecretProtectionTests(unittest.TestCase):
    def setUp(self):
        self.manager = CredentialManager()
        self.record = self.manager.register("openai", "main", SECRET_A, actor="op")
        self.outcome = self.manager.rotate("openai", "main", SECRET_B, actor="op")

    def test_status_export_has_no_secrets_or_refs(self):
        dump = json.dumps(self.manager.status())
        _assert_no_secrets(self, dump)
        self.assertNotIn("secret/", dump)
        self.assertNotIn("sk-", dump)

    def test_record_repr_and_dict_have_no_secret(self):
        _assert_no_secrets(self, repr(self.record))
        _assert_no_secrets(self, repr(self.outcome.promoted))
        _assert_no_secrets(self, json.dumps(self.outcome.as_dict()))

    def test_manager_repr_has_no_secret(self):
        _assert_no_secrets(self, repr(self.manager))

    def test_exception_messages_have_no_secret(self):
        try:
            self.manager.secret_for(
                CredentialRecord(
                    credential_id="crd-gone", provider="p", account="a",
                    version=1, status="inactive", created_at=1.0,
                    secret_ref="secret/missing",
                )
            )
        except CredentialUnavailable as exc:
            message = str(exc)
        _assert_no_secrets(self, message)
        self.assertIn("crd-gone", message)

    def test_package_does_not_import_gateway_config(self):
        import gateway.credentials
        import gateway.credentials.manager
        import gateway.credentials.providers
        import gateway.credentials.rotation
        import gateway.credentials.store
        import gateway.credentials.audit

        for module in (
            gateway.credentials, gateway.credentials.manager,
            gateway.credentials.providers, gateway.credentials.rotation,
            gateway.credentials.store, gateway.credentials.audit,
        ):
            for line in inspect.getsource(module).splitlines():
                statement = line.strip()
                if statement.startswith(("import ", "from ")):
                    self.assertNotIn(
                        "gateway.config", statement,
                        f"{module.__name__} must not import gateway.config",
                    )

    def test_status_reflects_states(self):
        status = self.manager.status()
        self.assertEqual(status["totals"]["credentials"], 1)
        self.assertEqual(status["totals"]["by_status"]["active"], 1)
        self.assertEqual(status["totals"]["by_status"]["inactive"], 1)
        self.assertEqual(len(status["credentials"]), 2)


# ===========================================================================
# Thread-safety
# ===========================================================================


class RotationAtomicityThreadTests(unittest.TestCase):
    """A concurrent selection sees the old version or the new one — never
    a half-applied state. Proven by asserting each reader thread's observed
    versions are non-decreasing and always active."""

    def test_concurrent_selection_during_repeated_rotation(self):
        manager = CredentialManager()
        record = manager.register("openai", "main", SECRET_A, actor="op")
        rotations = 10
        thread_count = 4
        iterations = 150
        start = threading.Barrier(thread_count + 1)
        observations: dict[int, list[int]] = {
            tid: [] for tid in range(thread_count)
        }
        errors: list[str] = []

        def reader(tid: int) -> None:
            start.wait()
            try:
                for _ in range(iterations):
                    selected = manager.select("openai", "main")
                    if selected is None:
                        errors.append(f"tid {tid}: selection returned None")
                        continue
                    if selected.credential_id != record.credential_id:
                        errors.append(f"tid {tid}: unexpected credential id")
                        continue
                    if selected.status != "active":
                        errors.append(f"tid {tid}: saw status {selected.status}")
                        continue
                    observations[tid].append(selected.version)
            except Exception as exc:  # pragma: no cover - surfaced via errors
                errors.append(f"tid {tid}: {type(exc).__name__}: {exc}")

        threads = [
            threading.Thread(target=reader, args=(tid,)) for tid in range(thread_count)
        ]
        for thread in threads:
            thread.start()
        start.wait()
        for version in range(rotations):
            outcome = manager.rotate("openai", "main", f"sk-rot-{version}-key", actor="op")
            self.assertTrue(outcome.success)
        for thread in threads:
            thread.join()

        self.assertEqual(errors, [])
        for tid, seen in observations.items():
            self.assertTrue(seen, f"tid {tid} observed nothing")
            for earlier, later in zip(seen, seen[1:]):
                self.assertLessEqual(
                    earlier, later,
                    f"tid {tid} observed a half-applied state: {earlier} -> {later}",
                )
        final = manager.select("openai", "main")
        self.assertEqual(final.version, rotations + 1)
        # In-flight safety: the original version's secret still resolves.
        self.assertTrue(secret_equals(manager.secret_for(record), SECRET_A))


class ConcurrentRevocationThreadTests(unittest.TestCase):
    """A revoked credential is never returned by selection — immediately,
    with no drain delay — under concurrent selection."""

    def test_concurrent_selection_under_revocation(self):
        manager = CredentialManager()
        record = manager.register("openai", "main", SECRET_A, actor="op")
        thread_count = 4
        start = threading.Barrier(thread_count + 1)
        stop = threading.Event()
        revoke_done = threading.Event()
        errors: list[str] = []

        def reader() -> None:
            start.wait()
            while not stop.is_set():
                selected = manager.select("openai", "main")
                if selected is not None:
                    if selected.status != "active":
                        errors.append(
                            f"selection returned a {selected.status} credential"
                        )
                    if revoke_done.is_set():
                        errors.append("selection returned a credential after revocation")
                elif revoke_done.is_set():
                    pass  # correct: nothing assignable after revocation
                else:
                    # Revocation runs in phases: phase 1 flips every
                    # version to REVOKED under the lock (selection must
                    # stop immediately), then provider-side I/O runs
                    # LOCK-FREE before revoke() returns. A None observed
                    # while the record already shows REVOKED is that
                    # benign in-flight window, not a selection bug; a
                    # None while the record is still ACTIVE is genuine.
                    try:
                        current = manager.get_record(
                            record.credential_id)
                    except Exception:
                        current = None
                    if current is None or current.status == "active":
                        errors.append(
                            "selection returned None before revocation")

        threads = [threading.Thread(target=reader) for _ in range(thread_count)]
        for thread in threads:
            thread.start()
        start.wait()
        # Let readers run against the active credential for a moment.
        deadline = threading.Event()
        threading.Timer(0.05, deadline.set).start()
        deadline.wait()
        manager.revoke(record.credential_id, actor="op")
        revoke_done.set()
        stop.set()
        for thread in threads:
            thread.join()

        self.assertEqual(errors, [])
        # Deterministic post-condition: nothing assignable, immediately.
        for _ in range(50):
            self.assertIsNone(manager.select("openai", "main"))
        self.assertEqual(manager.get_record(record.credential_id).status, "revoked")


if __name__ == "__main__":  # pragma: no cover
    unittest.main()
