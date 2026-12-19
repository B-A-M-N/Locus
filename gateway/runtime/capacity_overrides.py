"""The durable record of operator capacity overrides.

Operator capacity overrides are normally process-local: the record and
its TTL timer live in the running gateway. A full process restart loses
both, so the override silently disappears while the sidecar may still be
enforcing it.

The override INTENT and its expiry are therefore persisted BEFORE
publication, so a restart can reconcile the recorded intent with the
caps the sidecar actually enforces. The store is a separate file from
the liability journal: the two hold different facts and have different
lifetimes.

This module owns that record. The authority client lives in
``gateway.runtime.go_capacity_client``; the operator role lives in
``gateway.runtime.go_operator_client``.
"""

from __future__ import annotations

import json
import os
from typing import Any, Dict


#: The env var that names the durable override store file. Unset (the
#: default) means NO durable recipient: the override stays
#: process-local and the receipt must say so.
OVERRIDE_STORE_ENV = "LOCUS_CAPACITY_OVERRIDE_STORE"


def operator_override_store_configured() -> bool:
    """Whether a durable override store is CONFIGURED.

    The distinction matters:

    - a CONFIGURED store is a deployment's explicit request for the
      override intent to survive a restart, so a failed persistence is
      fail-closed: the override is not applied;
    - an UNCONFIGURED store means the deployment accepts a
      process-local override. The override is still applied (the
      sidecar enforces it), but the receipt SAYS it is not durable, so
      the loss on restart is a deliberate, visible reset rather than a
      silent one.
    """
    try:
        return bool(os.environ.get(OVERRIDE_STORE_ENV, "") or "")
    except Exception:
        return False


def persist_operator_overrides(overrides: Any) -> bool:
    """Persist the operator override intent durably. True only after fsync.

    The ENTIRE record is written atomically: the file is replaced by a
    rename, so a crash never leaves a half-written record that would
    be read back as a different set of overrides.

    Returns False when the record could not be persisted. The caller
    must then treat the override as NOT durable and say so, rather
    than reporting an override that a restart would silently drop.
    """
    if not isinstance(overrides, dict) or not overrides:
        # An empty record is a valid state (no overrides in force).
        # It is still written, so the previous record is cleared
        # durably.
        pass
    try:
        path = os.environ.get(OVERRIDE_STORE_ENV, "") or ""
    except Exception:
        path = ""
    if not path:
        # No durable recipient configured: the override stays
        # process-local, and the caller must say so.
        return False
    try:
        payload = json.dumps({"overrides": overrides}, sort_keys=True,
                             default=str)
    except Exception:
        return False
    tmp = "%s.tmp.%d" % (path, os.getpid())
    try:
        fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as fh:
                fh.write(payload)
                fh.flush()
                os.fsync(fh.fileno())
        except Exception:
            return False
        # Rename is atomic: a reader sees either the old record or
        # the new one, never a partial write.
        os.replace(tmp, path)
    except Exception:
        try:
            os.unlink(tmp)
        except Exception:
            pass
        return False
    # The directory entry must be durable too, or a crash could lose
    # the rename.
    try:
        dirfd = os.open(os.path.dirname(path) or ".", os.O_RDONLY)
        try:
            os.fsync(dirfd)
        finally:
            os.close(dirfd)
    except Exception:
        return False
    return True


def load_operator_overrides() -> Dict[str, Any]:
    """Read the persisted operator override intent.

    Returns an empty dict when there is no store, no record, or the
    record is unreadable. Never raises: an unreadable record means
    "no known override", and the reconciliation path then reports the
    override as not in force rather than assuming it survived.
    """
    try:
        path = os.environ.get(OVERRIDE_STORE_ENV, "") or ""
    except Exception:
        return {}
    if not path:
        return {}
    try:
        with open(path, "r", encoding="utf-8") as fh:
            data = json.loads(fh.read() or "{}")
    except Exception:
        return {}
    if not isinstance(data, dict):
        return {}
    overrides = data.get("overrides")
    if not isinstance(overrides, dict):
        return {}
    return dict(overrides)
