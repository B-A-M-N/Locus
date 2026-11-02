"""Append-only spend ledger.

Retains, per provider attempt: the normalized observation, the computed cost
(exact Decimal), the price-table version that priced it, and the identity
references (client, provider, account, model, route, credential ID + VERSION,
attempt number, wasted-attempt flag).

Security invariant: a credential VALUE is never stored. Only
``credential_id`` and ``credential_version`` identity strings are recorded.

Thread-safety: the gateway is threaded, so all mutations and aggregations run
under one re-entrant lock.
"""
from __future__ import annotations

import json
import os
import sqlite3
import threading
import time
import uuid
import weakref
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any, Dict, List, Mapping, Optional, Union



#: Same-process exclusive-claim registry: ``realpath -> weakref`` of the
#: live holder. A second exclusive open of the same file in this process
#: shares the holder (reference counted) instead of creating an
#: independently enforced second handle whose in-process state would
#: silently split limits.
_EXCLUSIVE_HOLDERS: Dict[str, Any] = {}
_EXCLUSIVE_HOLDERS_LOCK = threading.Lock()



from gateway.accounting.ledger_types import (
    SpendEntry, SpendQuery, IdempotencyConflictError, _parse_stored_ts,
    _store_ts, _audit_conflict, _canonical_key, _identity_observation,
    _row_to_entry, _reject_negative_cost,
)
