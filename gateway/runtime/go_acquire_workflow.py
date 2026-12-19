"""Worker-side acquire RPC, policy retry, and ambiguous-outcome workflow."""
from __future__ import annotations

from typing import Any, Callable, Dict

from gateway.runtime.capacity_authority import (
    AcquireResult,
    CapacityAuthorityError,
    CapacityBinding,
    CapacityRequest,
)
from gateway.runtime.go_acquire_lifecycle import (
    register_acquired_ticket,
    replay_live_acquire,
)
from gateway.runtime.go_capacity_types import (
    GoTicket,
    _new_op_id,
    _request_fingerprint,
)
from gateway.runtime.go_protocol import (
    DECISION_ADMITTED,
    DECISION_QUEUED,
    DECISION_REJECTED,
    ERR_STALE_GENERATION,
    OP_ACQUIRE,
    TICKET_STATE_GRANTED,
)

_TERMINAL_DUPLICATE_PREFIX = "duplicate: attempt already "
_ACQUIRE_RECONCILE_ERRORS = frozenset({
    # These may be raised while parsing a response envelope after Acquire
    # was sent. They lack a trustworthy decision but can follow a commit.
    "bad_frame", "bad_response", "short_read", "transport_failure",
    "version_mismatch",
})


def acquire_with_generation_retry(
    *, request: CapacityRequest, timeout_s: float, generation_retry: int,
    lock, live: Dict[str, GoTicket], socket_domain: str, max_live: int,
    get_policy_revision: Callable[[], int],
    set_policy_revision: Callable[[int], None],
    validated_revision: Any,
    rpc_with_op: Callable[..., Dict[str, Any]],
    snapshot: Callable[[], Any],
    observe_op: Callable[[str], Any],
    adopt_granted: Callable[..., AcquireResult],
    settle_loser: Callable, stash_unresolved: Callable,
) -> AcquireResult:
    """Execute one bounded acquire generation using existing state owners.

    The caller supplies the worker's live map, lock, revision accessors and
    transport/recovery ports. This workflow owns retry/reconciliation policy
    but creates no second state store or transport.
    """
    replay = replay_live_acquire(lock=lock, live=live, request=request)
    if replay is not None:
        return replay
    current_revision = get_policy_revision()
    body = request.identity_fields()
    body["lease_ttl_ms"] = int(request.lease_ttl_ms or 60000)
    body["policy_generation"] = int(current_revision or 0)

    def refresh_policy_revision() -> None:
        snap = snapshot()
        try:
            revision = int(snap.detail.get("policy_revision", 0) or 0)
        except (TypeError, ValueError, AttributeError):
            revision = 0
        set_policy_revision(revision)
        body["policy_generation"] = int(revision or 0)

    def reconcile_malformed_response(reason: str) -> AcquireResult:
        """Reconcile a malformed success before releasing its owner slot."""
        try:
            observation = observe_op(op_id)
        except Exception as exc:
            observation = None
            observation_error = exc
        else:
            observation_error = None
        status = str(getattr(observation, "status", "unknown") or "unknown")
        if status in ("settled", "not_committed"):
            raise CapacityAuthorityError(
                "bad_response", reason) from observation_error
        if status == TICKET_STATE_GRANTED and (
                getattr(observation, "reservation_id", "")
                or getattr(observation, "queue_token", "")):
            try:
                return adopt_granted(request, observation, op_id=op_id)
            except CapacityAuthorityError as exc:
                if exc.code == "ambiguous_acquire":
                    exc.op_id = op_id
                raise
        failure = CapacityAuthorityError(
            "ambiguous_acquire",
            "%s; acquire operation %s remains unresolved" % (reason, op_id))
        failure.op_id = op_id
        if observation_error is not None:
            raise failure from observation_error
        raise failure

    def reconcile_retry_failure(exc: CapacityAuthorityError,
                                failed_op_id: str):
        """Reconcile post-send failures from policy-refresh retries."""
        if (not getattr(exc, "ambiguous_commit", False)
                and exc.code not in _ACQUIRE_RECONCILE_ERRORS):
            raise exc
        try:
            observation = observe_op(failed_op_id)
        except Exception as observe_error:
            failure = CapacityAuthorityError(
                "ambiguous_acquire",
                "Acquire op %s could not be reconciled after %s"
                % (failed_op_id, exc.code))
            failure.op_id = failed_op_id
            raise failure from observe_error
        status = str(getattr(observation, "status", "unknown") or "unknown")
        if status == "granted":
            if (getattr(observation, "reservation_id", "")
                    or getattr(observation, "queue_token", "")):
                return adopt_granted(
                    request, observation, op_id=failed_op_id)
            failure = CapacityAuthorityError(
                "ambiguous_acquire",
                "granted op %s names no handle" % failed_op_id)
            failure.op_id = failed_op_id
            raise failure from exc
        if status == "settled":
            return AcquireResult(
                verdict=DECISION_REJECTED, reason="settled")
        if status == "not_committed":
            # No server-side ticket exists; preserve the original typed
            # failure without keeping a phantom owner slot.
            return None
        failure = CapacityAuthorityError(
            "ambiguous_acquire",
            "Acquire op %s remains unresolved after %s"
            % (failed_op_id, exc.code))
        failure.op_id = failed_op_id
        raise failure from exc

    learned = bool(current_revision or validated_revision is not None)
    refreshed = False
    op_id = _new_op_id()
    try:
        response = rpc_with_op(
            OP_ACQUIRE, body, op_id, timeout_s=timeout_s)
    except CapacityAuthorityError as exc:
        if (getattr(exc, "ambiguous_commit", False)
                or exc.code in _ACQUIRE_RECONCILE_ERRORS):
            try:
                observation = observe_op(op_id)
            except Exception as observe_error:
                failure = CapacityAuthorityError(
                    "ambiguous_acquire",
                    "Acquire op %s could not be reconciled after %s"
                    % (op_id, exc.code))
                failure.op_id = op_id
                raise failure from observe_error
            if observation.status == TICKET_STATE_GRANTED:
                return adopt_granted(request, observation, op_id=op_id)
            if observation.status == "settled":
                return AcquireResult(
                    verdict=DECISION_REJECTED, reason="settled")
            if observation.status == "not_committed":
                if observation.reason.startswith(_TERMINAL_DUPLICATE_PREFIX):
                    return AcquireResult(
                        verdict=DECISION_REJECTED,
                        reason=observation.reason)
                if ERR_STALE_GENERATION in (observation.reason or ""):
                    if validated_revision is not None or learned:
                        raise CapacityAuthorityError(
                            "publication_mismatch",
                            "request pinned to policy revision, authority "
                            "moved on; republish before dispatch")
                    refresh_policy_revision()
                if generation_retry < 1:
                    return acquire_with_generation_retry(
                        request=request, timeout_s=timeout_s,
                        generation_retry=generation_retry + 1,
                        lock=lock, live=live, socket_domain=socket_domain,
                        max_live=max_live,
                        get_policy_revision=get_policy_revision,
                        set_policy_revision=set_policy_revision,
                        validated_revision=validated_revision,
                        rpc_with_op=rpc_with_op, snapshot=snapshot,
                        observe_op=observe_op, adopt_granted=adopt_granted,
                        settle_loser=settle_loser,
                        stash_unresolved=stash_unresolved)
            failure = CapacityAuthorityError(
                "ambiguous_acquire",
                "acquire outcome unknown for op %s; nothing verified" % op_id)
            failure.op_id = op_id
            raise failure from exc
        if exc.code != ERR_STALE_GENERATION:
            raise
        if validated_revision is not None or learned:
            raise CapacityAuthorityError(
                "publication_mismatch",
                "request pinned to policy revision %d, authority moved on; "
                "republish before dispatch"
                % int(body.get("policy_generation", 0) or 0))
        refresh_policy_revision()
        refreshed = True
        op_id = _new_op_id()
        try:
            response = rpc_with_op(
                OP_ACQUIRE, body, op_id, timeout_s=timeout_s)
        except CapacityAuthorityError as retry_exc:
            recovered = reconcile_retry_failure(retry_exc, op_id)
            if recovered is not None:
                return recovered
            raise

    decision = str(response.get("decision", ""))
    reason = str(response.get("reason", ""))[:256]
    if (decision == DECISION_REJECTED and reason == ERR_STALE_GENERATION
            and not refreshed):
        if validated_revision is not None or learned:
            raise CapacityAuthorityError(
                "publication_mismatch",
                "request pinned to policy revision %d, authority moved on; "
                "republish before dispatch"
                % int(body.get("policy_generation", 0) or 0))
        refresh_policy_revision()
        refreshed = True
        op_id = _new_op_id()
        try:
            response = rpc_with_op(
                OP_ACQUIRE, body, op_id, timeout_s=timeout_s)
        except CapacityAuthorityError as retry_exc:
            recovered = reconcile_retry_failure(retry_exc, op_id)
            if recovered is not None:
                return recovered
            raise
        decision = str(response.get("decision", ""))
        reason = str(response.get("reason", ""))[:256]

    if decision not in (DECISION_ADMITTED, DECISION_QUEUED,
                        DECISION_REJECTED):
        return reconcile_malformed_response(
            "unknown acquire decision %r" % decision)
    if decision == DECISION_REJECTED:
        return AcquireResult(verdict=DECISION_REJECTED, reason=reason)
    try:
        epoch = int(response.get("epoch", 0) or 0)
    except (TypeError, ValueError):
        return reconcile_malformed_response("bad acquire epoch")
    try:
        revision = int(response.get("policy_revision", 0) or 0)
    except (TypeError, ValueError):
        revision = 0
    if revision:
        set_policy_revision(revision)
    ticket = GoTicket(
        logical_request_id=request.logical_request_id,
        reservation_id=str(response.get("reservation_id", "") or ""),
        epoch=epoch,
        queue_token=str(response.get("queue_token", "") or ""),
        verdict=decision,
        attempt_id=request.attempt_id or "",
        idempotency_key=request.idempotency_key or "",
        authority_instance_id=str(
            response.get("authority_instance_id") or ""))
    try:
        ticket.binding = CapacityBinding.from_request(request)
    except Exception:
        ticket.binding = None
    ticket.op_id = op_id
    ticket.fingerprint = _request_fingerprint(request)
    ticket.socket_domain = socket_domain or ""
    try:
        ticket.queue_position = int(response.get("queue_position", -1))
    except (TypeError, ValueError):
        ticket.queue_position = -1
    try:
        ticket.lease_deadline_unix_nano = int(
            response.get("lease_deadline_unix_nano", 0) or 0)
    except (TypeError, ValueError):
        ticket.lease_deadline_unix_nano = 0
    try:
        ticket.deadline_unix_nano = int(request.deadline_unix_nano or 0)
    except (TypeError, ValueError):
        ticket.deadline_unix_nano = 0
    if decision == DECISION_ADMITTED and not ticket.reservation_id:
        return reconcile_malformed_response(
            "admitted response without reservation")
    if decision == DECISION_QUEUED and not ticket.queue_token:
        return reconcile_malformed_response(
            "queued response without queue token")
    ticket = register_acquired_ticket(
        lock=lock, live=live, request=request, ticket=ticket,
        max_live=max_live, settle_loser=settle_loser,
        stash_unresolved=stash_unresolved, op_id=op_id)
    return AcquireResult(
        verdict=decision, reason=reason, ticket=ticket,
        reservation_id=ticket.reservation_id,
        queue_token=ticket.queue_token,
        queue_position=ticket.queue_position, epoch=epoch)
