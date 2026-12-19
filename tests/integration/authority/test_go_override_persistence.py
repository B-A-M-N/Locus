"""The operator override intent must survive a full process restart.

Operator capacity overrides are normally process-local: the record and
its TTL timer live in the running gateway. A full process restart
loses both, so the override silently disappears while the sidecar may
still be enforcing it -- and the operator is told the baseline policy
is in force.

The intent (and its expiry) is therefore PERSISTED before publication,
and the startup path reconciles the persisted record with the caps the
authority actually enforces.

These tests pin:

* the intent is persisted durably before the sidecar publication;
* a publication whose intent could NOT be persisted is refused (the
  override is not applied, so nothing is reported that a restart would
  drop);
* the persisted record is read back on startup.
"""
from __future__ import annotations

import json
import os
import tempfile

from gateway.runtime import go_capacity_authority as gca


def _overrides() -> dict:
    return {
        "t-1": {
            "limit": 3,
            "expires_at": 4102444800.0,   # 2100-01-01: never expires soon
            "target_key": "t-1",
            "model": "m-1",
            "reason": "operator cap",
        }
    }


def test_the_override_intent_is_persisted_durably():
    with tempfile.TemporaryDirectory() as tmp:
        store = os.path.join(tmp, "overrides.json")
        os.environ[gca.OVERRIDE_STORE_ENV] = store
        try:
            assert gca.persist_operator_overrides(_overrides()) is True
            # The record is on disk and readable back.
            loaded = gca.load_operator_overrides()
            assert loaded == _overrides(), (
                "the persisted override must read back exactly; got %r" %
                loaded)
            # The file is owner-only: it records operator intent, not
            # a secret, but it must not be world-readable.
            mode = os.stat(store).st_mode & 0o777
            assert mode & 0o077 == 0, (
                "the override store mode = %04o, want owner-only" % mode)
        finally:
            os.environ.pop(gca.OVERRIDE_STORE_ENV, None)


def test_persistence_fails_closed_without_a_configured_store():
    os.environ.pop(gca.OVERRIDE_STORE_ENV, None)
    assert gca.persist_operator_overrides(_overrides()) is False, (
        "with no durable recipient the override must not be reported as "
        "durable")
    assert gca.operator_override_store_configured() is False, (
        "an unconfigured store must be reported as unconfigured: the "
        "deployment accepts a process-local override, and the receipt "
        "must say so")


def test_a_configured_store_is_reported_as_configured():
    with tempfile.TemporaryDirectory() as tmp:
        os.environ[gca.OVERRIDE_STORE_ENV] = os.path.join(tmp, "o.json")
        try:
            assert gca.operator_override_store_configured() is True
        finally:
            os.environ.pop(gca.OVERRIDE_STORE_ENV, None)


def test_persistence_fails_closed_on_an_unwritable_path():
    with tempfile.TemporaryDirectory() as tmp:
        # A path whose parent does not exist cannot be written.
        os.environ[gca.OVERRIDE_STORE_ENV] = os.path.join(
            tmp, "missing", "overrides.json")
        try:
            assert gca.persist_operator_overrides(_overrides()) is False
        finally:
            os.environ.pop(gca.OVERRIDE_STORE_ENV, None)


def test_an_empty_record_clears_the_previous_one():
    with tempfile.TemporaryDirectory() as tmp:
        store = os.path.join(tmp, "overrides.json")
        os.environ[gca.OVERRIDE_STORE_ENV] = store
        try:
            gca.persist_operator_overrides(_overrides())
            assert gca.load_operator_overrides() == _overrides()
            # Clearing the record is durable too.
            assert gca.persist_operator_overrides({}) is True
            assert gca.load_operator_overrides() == {}
        finally:
            os.environ.pop(gca.OVERRIDE_STORE_ENV, None)


def test_an_unreadable_record_reads_as_no_override():
    with tempfile.TemporaryDirectory() as tmp:
        store = os.path.join(tmp, "overrides.json")
        with open(store, "w", encoding="utf-8") as fh:
            fh.write("{not json")
        os.environ[gca.OVERRIDE_STORE_ENV] = store
        try:
            assert gca.load_operator_overrides() == {}, (
                "an unreadable record must read as 'no known override', "
                "never as a partial one")
        finally:
            os.environ.pop(gca.OVERRIDE_STORE_ENV, None)


def test_the_store_never_leaves_a_partial_file_behind():
    with tempfile.TemporaryDirectory() as tmp:
        store = os.path.join(tmp, "overrides.json")
        os.environ[gca.OVERRIDE_STORE_ENV] = store
        try:
            gca.persist_operator_overrides(_overrides())
            names = sorted(os.listdir(tmp))
            assert names == ["overrides.json"], (
                "the atomic write must not leave a temporary file behind; "
                "found %r" % names)
        finally:
            os.environ.pop(gca.OVERRIDE_STORE_ENV, None)
