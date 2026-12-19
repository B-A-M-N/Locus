"""The wire contract between the gateway and the Go capacity authority.

There is ONE owner for this contract on each side of the socket:

* the Go sidecar implements the server (``concurrency/protocol.go``);
* ``concurrency/protocol_manifest.json`` records the contract both sides
  must satisfy;
* THIS module is the Python side of it.

``concurrency/protocol_manifest_test.go`` asserts the Go constants against
the manifest, and ``verify/check_protocol_conformance.py`` asserts this
module against the manifest. A name that is not in the manifest is not on
the wire, and a name that is in the manifest cannot be spelled
differently on one side.

Change order: the Go source first, then the manifest, then this module.
"""

from __future__ import annotations

import json

#: The wire version this client speaks. The sidecar accepts exactly
#: ``SUPPORTED_PROTOCOL_VERSIONS``.
PROTOCOL_VERSION = 1
SUPPORTED_PROTOCOL_VERSIONS = (1,)

#: The largest frame the sidecar will read or write.
MAX_FRAME_BYTES = 64 * 1024

# -- scope keys -----------------------------------------------------------


def scope_key(*parts: str) -> str:
    """Render a composite scope key exactly as the Go side marshals it.

    Go scope keys are JSON arrays of the scope parts
    (``["provider","account"]``) with no whitespace. Python's
    ``json.dumps`` default separators include spaces, so the compact
    separators are required for the fingerprint-relevant rendering.

    The authority renders its scope CAPS under the same keys, so a
    reader that looks a scope cap up by this key finds the cap the
    authority actually enforces.
    """
    return json.dumps(list(parts), separators=(",", ":"))

# -- operations -----------------------------------------------------------

OP_ACQUIRE = "Acquire"
OP_ACTIVATE_POLICY = "ActivatePolicy"
OP_CANCEL = "CancelPending"
OP_CLAIM_RECOVERY = "ClaimRecovery"
OP_GET_CAPACITY = "GetCapacity"
OP_GET_HEALTH = "GetHealth"
OP_GET_QUEUE_STATE = "GetQueueState"
OP_OBSERVE = "ObserveAttempt"
OP_OBSERVE_OP = "ObserveOp"
OP_OBSERVE_TICKET = "ObserveTicket"
OP_PREPARE_POLICY = "PreparePolicy"
OP_PREVIEW = "PreviewAcquire"
OP_PUBLISH_POLICY = "PublishPolicy"
OP_RECONCILE = "Reconcile"
OP_RECOVER_AUTHORITY = "RecoverAuthority"
OP_RELEASE = "Release"
OP_RENEW = "RenewLease"
OP_RESOLVE = "ResolveReservation"
OP_SET_DRAIN = "SetDrain"
OP_UPDATE_GENERATION = "UpdateGeneration"
OP_WAIT_GRANT = "WaitGrant"

#: Every operation name, in manifest order. The conformance check
#: compares this set with the manifest's, so an operation added on one
#: side only cannot slip through.
OPERATIONS = (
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
    OP_UPDATE_GENERATION,
    OP_WAIT_GRANT,
)

# -- operation outcomes (ObserveOp) --------------------------------------

OP_STATUS_GRANTED = "granted"
OP_STATUS_SETTLED = "settled"
OP_STATUS_NOT_COMMITTED = "not_committed"
OP_STATUS_UNKNOWN = "unknown"

OP_STATUSES = (
    OP_STATUS_GRANTED,
    OP_STATUS_SETTLED,
    OP_STATUS_NOT_COMMITTED,
    OP_STATUS_UNKNOWN,
)

# -- ticket states --------------------------------------------------------

TICKET_STATUS_QUEUED = "queued"
TICKET_STATUS_GRANTED = "granted"
TICKET_STATUS_CANCELLED = "cancelled"
TICKET_STATUS_EXPIRED = "expired"
TICKET_STATUS_UNKNOWN = "unknown"

TICKET_STATUSES = (
    TICKET_STATUS_QUEUED,
    TICKET_STATUS_GRANTED,
    TICKET_STATUS_CANCELLED,
    TICKET_STATUS_EXPIRED,
    TICKET_STATUS_UNKNOWN,
)

#: The verdict a wait reports when the authority cannot grant right now.
#: It is not a ticket state: the ticket stays queued.
GRANT_UNAVAILABLE = "authority_unavailable"

# -- machine-readable error codes -----------------------------------------

ERR_UNSUPPORTED_VERSION = "UNSUPPORTED_VERSION"
ERR_BAD_FRAME = "BAD_FRAME"
ERR_OVERSIZE = "OVERSIZE_MESSAGE"
ERR_INVALID_REQUEST = "INVALID_REQUEST"
ERR_STALE_GENERATION = "STALE_GENERATION"
ERR_STALE_EPOCH = "STALE_EPOCH"
ERR_CAPACITY = "CAPACITY_EXHAUSTED"
ERR_RESERVE = "FOREGROUND_RESERVE"
ERR_RETRY_BUDGET = "RETRY_BUDGET_EXHAUSTED"
ERR_QUEUE_FULL = "QUEUE_FULL"
ERR_DRAINING = "DRAINING"
ERR_NOT_FOUND = "NOT_FOUND"
ERR_ALREADY_RELEASED = "ALREADY_RELEASED"
ERR_DEADLINE_EXCEEDED = "DEADLINE_EXCEEDED"
ERR_PEER_DENIED = "PEER_DENIED"
ERR_ALREADY_GRANTED = "ALREADY_GRANTED"
ERR_AUTHORITY_UNAVAILABLE = "AUTHORITY_UNAVAILABLE"
ERR_OP_INDEX_FULL = "OP_INDEX_FULL"
ERR_OWNERSHIP_UNAVAILABLE = "OWNERSHIP_UNAVAILABLE"
ERR_RECOVERY_PENDING = "RECOVERY_PENDING"

ERROR_CODES = (
    ERR_UNSUPPORTED_VERSION,
    ERR_BAD_FRAME,
    ERR_OVERSIZE,
    ERR_INVALID_REQUEST,
    ERR_STALE_GENERATION,
    ERR_STALE_EPOCH,
    ERR_CAPACITY,
    ERR_RESERVE,
    ERR_RETRY_BUDGET,
    ERR_QUEUE_FULL,
    ERR_DRAINING,
    ERR_NOT_FOUND,
    ERR_ALREADY_RELEASED,
    ERR_DEADLINE_EXCEEDED,
    ERR_PEER_DENIED,
    ERR_ALREADY_GRANTED,
    ERR_AUTHORITY_UNAVAILABLE,
    ERR_OP_INDEX_FULL,
    ERR_OWNERSHIP_UNAVAILABLE,
    ERR_RECOVERY_PENDING,
)


# -- wire-level classification -------------------------------------------

#: The outcomes a release may report. A release outcome is the CALLER's
#: statement about what it observed, never an inference. This is the ONE
#: owner of the release-outcome vocabulary: the manifest declares it
#: (``vocabularies.outcomes``), the Go side asserts itself against the
#: manifest, and ``verify/check_protocol_conformance.py`` asserts this
#: module against it. A second copy of this vocabulary is a second
#: contract, and the check refuses one.
OUTCOME_SUCCEEDED = "succeeded"
OUTCOME_FAILED = "failed"
OUTCOME_UNCERTAIN = "uncertain"
OUTCOME_CANCELLED = "cancelled"

OUTCOMES = (
    OUTCOME_SUCCEEDED,
    OUTCOME_FAILED,
    OUTCOME_UNCERTAIN,
    OUTCOME_CANCELLED,
)

#: The states the authority reports for a ticket. These are the WIRE's
#: own states -- the manifest declares them, the Go side asserts itself
#: against the manifest, and this check asserts this module against it.
#: A second copy of the vocabulary is a second contract.
TICKET_STATE_QUEUED = "queued"
TICKET_STATE_GRANTED = "granted"
TICKET_STATE_CANCELLED = "cancelled"
TICKET_STATE_EXPIRED = "expired"
TICKET_STATE_UNKNOWN = "unknown"

TICKET_STATES = (
    TICKET_STATE_QUEUED,
    TICKET_STATE_GRANTED,
    TICKET_STATE_CANCELLED,
    TICKET_STATE_EXPIRED,
    TICKET_STATE_UNKNOWN,
)

#: The decisions the authority returns for an acquire.
DECISION_ADMITTED = "admitted"
DECISION_QUEUED = "queued"
DECISION_REJECTED = "rejected"

DECISIONS = (
    DECISION_ADMITTED,
    DECISION_QUEUED,
    DECISION_REJECTED,
)

#: The verdicts the authority reports for a GRANT: what the entry is,
#: as opposed to what the acquire decision was. "queued" is the
#: pending verdict, "granted" the live one, and "cancelled"/"expired"
#: the terminal ones.
GRANT_GRANTED = "granted"
GRANT_CANCELLED = "cancelled"
GRANT_EXPIRED = "expired"
GRANT_PENDING = "queued"

GRANT_VERDICTS = (
    GRANT_GRANTED,
    GRANT_CANCELLED,
    GRANT_EXPIRED,
    GRANT_PENDING,
    GRANT_UNAVAILABLE,
)

#: The operations the sidecar serves on its OPERATOR socket. They are
#: the authority's own policy and administrative mutations, not the
#: serving worker's admission traffic.
_OPERATOR_OPS = frozenset({
    "SetDrain",
    "RecoverAuthority",
    "Reconcile",
    "PreparePolicy",
    "ActivatePolicy",
    "PublishPolicy",
    "UpdateGeneration",
})

#: Error codes this module RECOGNISES that the sidecar does not emit.
#:
#: They are defensive: a rejection carrying one of them still proves the
#: entry is gone, and the client must not mistake such a rejection for a
#: live reservation. A name that is not in the manifest is not on the
#: wire, so these are listed HERE, in one place, where a reviewer can see
#: exactly which names are not: ``verify/check_protocol_conformance.py``
#: refuses any OTHER undeclared name in a classification set.
RESERVED_ERROR_CODES = frozenset({
    "ALREADY_SETTLED",
    "UNKNOWN_RESERVATION",
})

#: The rejections that prove the server-side unit is GONE: the
#: reservation was never issued, or it was already settled. One
#: vocabulary for the release path and the cancel path, so the two can
#: never disagree about what "already settled" means.
GONE_SETTLED_CODES = frozenset({
    "NOT_FOUND",
    "ALREADY_RELEASED",
    "ALREADY_SETTLED",
    "UNKNOWN_RESERVATION",
})

# ObserveAttempt outcomes that prove the entry will never grant
# (reservation-based observe, used by the release/wait paths where a
# reservation id exists — NOT for queue-ticket reconcile).
_GONE_OBSERVE_CODES = frozenset({
    "NOT_FOUND",
    "UNKNOWN_RESERVATION",
    "ALREADY_RELEASED",
    "ALREADY_SETTLED",
    "STALE_EPOCH",
})

# Server rejections on the read-only observe path that mean "the
# authority holds no actionable record for this ticket": never issued,
# tombstone evicted, or owned by another worker. All map to the typed
# "unknown" outcome — reconcile nothing, claim nothing.
_OBSERVE_UNKNOWN_CODES = frozenset({
    "NOT_FOUND",
    "UNKNOWN_RESERVATION",
    "ALREADY_RELEASED",
    "ALREADY_SETTLED",
    "STALE_EPOCH",
    "PEER_DENIED",
})

# Cancel faults raised before a single byte could have committed
# server-side: there is nothing to reconcile, so they propagate
# instead of entering the promotion-race reconcile below.
_PRESEND_CANCEL_CODES = frozenset({
    "socket_down",
    "encode_failed",
    "frame_oversize",
})

# Cancel outcomes that already prove nothing is held. The SAME
# vocabulary as the release path: a cancellation that finds the entry
# gone and a release that finds it already settled are one contract.
GONE_CANCEL_CODES = GONE_SETTLED_CODES
