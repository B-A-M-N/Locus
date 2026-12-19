"""The Go capacity authority client -- compatibility surface.

This module used to hold the client, the operator operations, the
override record and the client registry in one file. Each of those now
has its own owner:

* ``gateway.runtime.go_protocol`` -- the wire contract (operation
  names, versions, the wire-level classification);
* ``gateway.runtime.go_capacity_client`` -- the worker role (acquire,
  release, renew, observe, wait);
* ``gateway.runtime.go_operator_client`` -- the operator role (policy
  installation, drain, recovery reconcile);
* ``gateway.runtime.go_capacity_types`` -- the wire data types;
* ``gateway.runtime.capacity_overrides`` -- the durable operator
  override record;
* ``gateway.runtime.capacity_registry`` -- the process-wide client
  registry.

This module re-exports the names callers already import, so the move
changed no call site. It defines nothing: there is still exactly one
owner per symbol.
"""

from __future__ import annotations

# -- the wire contract -------------------------------------------------------
from gateway.runtime.go_protocol import (  # noqa: F401
    ERROR_CODES,
    MAX_FRAME_BYTES,
    OP_ACQUIRE,
    OP_ACTIVATE_POLICY,
    OP_CANCEL,
    OP_CLAIM_RECOVERY,
    OP_GET_CAPACITY,
    OP_GET_HEALTH,
    OP_GET_QUEUE_STATE,
    OP_OBSERVE,
    OP_OBSERVE_OP,
    OP_OBSERVE_TICKET,
    OP_PREPARE_POLICY,
    OP_PREVIEW,
    OP_PUBLISH_POLICY,
    OP_RECONCILE,
    OP_RECOVER_AUTHORITY,
    OP_RELEASE,
    OP_RENEW,
    OP_RESOLVE,
    OP_SET_DRAIN,
    OP_STATUS_GRANTED,
    OP_STATUS_NOT_COMMITTED,
    OP_STATUS_SETTLED,
    OP_STATUS_UNKNOWN,
    OP_UPDATE_GENERATION,
    OP_WAIT_GRANT,
    OPERATIONS,
    OP_STATUSES,
    PROTOCOL_VERSION,
    SUPPORTED_PROTOCOL_VERSIONS,
    TICKET_STATUSES,
    GONE_CANCEL_CODES,
    GONE_SETTLED_CODES,
    OUTCOMES,
    _GONE_OBSERVE_CODES,
    _OBSERVE_UNKNOWN_CODES,
    _OPERATOR_OPS,
    _PRESEND_CANCEL_CODES,
)

# -- the worker role ---------------------------------------------------------
from gateway.runtime.go_capacity_client import (  # noqa: F401
    DEFAULT_TIMEOUT_S,
    MAX_LIVE_TICKETS,
    MAX_UNRESOLVED_LIABILITIES,
    OPERATOR_SOCKET_ENV,
    SOCKET_ENV,
    TIMEOUT_ENV,
    GoCapacityAuthority,
    _POST_SEND_AMBIGUOUS,
    _RETRYABLE_TRANSPORT,
)

# -- the operator role -------------------------------------------------------
from gateway.runtime.go_operator_client import GoOperatorAuthority  # noqa: F401

# -- the wire data types -----------------------------------------------------
from gateway.runtime.go_capacity_types import (  # noqa: F401
    GoTicket,
    OpObservation,
    TicketObservation,
    _PendingAcquire,
    _classify_observe,
    _new_op_id,
    _recv_exact,
    _request_fingerprint,
    _same_liability_target,
    _same_operation,
)

# -- the client registry -----------------------------------------------------
from gateway.runtime.capacity_registry import (  # noqa: F401
    MAX_DOMAIN_CLIENTS,
    _DOMAIN_CLIENTS,
    _DOMAIN_LOCK,
    _probe_sidecar,
    authority_for_domain,
    reset_shared_go_authorities,
    shared_go_authority,
)

# -- the operator override record --------------------------------------------
from gateway.runtime.capacity_overrides import (  # noqa: F401
    OVERRIDE_STORE_ENV,
    load_operator_overrides,
    operator_override_store_configured,
    persist_operator_overrides,
)

# -- the liability journal (its helpers, its bounds, its env) ---------------
from gateway.runtime.go_liability_journal import (  # noqa: F401
    JOURNAL_CHECKPOINT_SUFFIX,
    JOURNAL_LOCK_SUFFIX,
    LIABILITY_LEDGER_ENV,
    MAX_JOURNAL_COMPACT_ATTEMPTS,
    MAX_JOURNAL_RECORDS_PER_PASS,
    MAX_JOURNAL_RECORDS_SCANNED_PER_PASS,
    _JOURNAL_LOCK_TLS,
    _JournalLock,
    _JournalLockUnavailable,
    _append_ledger_records,
    _append_to_journal,
    _bytes_consumed,
    _checkpoint_path,
    _clear_journal_checkpoint,
    _journal_lock_path,
    _journal_lock_state,
    _journal_size,
    _liability_identity,
    _liability_record_id,
    _observer_identity,
    _read_journal_checkpoint,
    _read_journal_tail,
    _recover_one_liability,
    _recovered_ticket,
    _resolve_observing_authority,
    _restore_recovered_liability,
    _same_acknowledged_liability,
    _tail_lines,
    _write_journal_checkpoint,
    compact_liability_journal,
    recover_liabilities_from_ledger,
    transfer_shared_liabilities_to_recovery,
)
