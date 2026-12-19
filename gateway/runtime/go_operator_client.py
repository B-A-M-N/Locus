"""The operator-role client for the Go capacity authority.

The sidecar serves the authority's own policy and administrative
mutations on a SEPARATE operator socket, under a separate identity.
Those operations are not admission traffic: the serving worker never
performs them on its own connection.

This module owns that role. The worker role (acquire, release, renew,
observe, wait) lives in ``gateway.runtime.go_capacity_client``; the wire
contract lives in ``gateway.runtime.go_protocol``; the wire itself
(socket, framing, timeout, stable op IDs, read-only views) lives in
``gateway.runtime.go_capacity_transport`` and is shared by both roles.

A client of this class connects to the operator socket when one is
configured, and falls back to the single-connection layout otherwise
(the sidecar then serves both roles on one socket, which is only
correct when there is ONE identity in the deployment).
"""

from __future__ import annotations

from typing import Any, Dict

from gateway.runtime.capacity_authority import CapacityAuthorityError
from gateway.runtime.go_capacity_transport import AuthorityConnection
from gateway.runtime.go_capacity_types import _new_op_id


class GoOperatorAuthority(AuthorityConnection):
    """The authority's operator role: policy, drain and recovery.

    Every method here is an OPERATOR-path operation. The sidecar gates
    them on operator peers, so a worker identity is refused; that
    refusal is the deployment working, not an error to work around.

    The operator role does NOT inherit the worker role: it holds no
    admission handles and exposes no admission operation. It shares
    the wire, not the protocol.
    """

    def set_drain(self, draining: bool) -> Dict[str, Any]:
        """Set authority drain (operator-path only).

        While draining, new grants and grant waits fail fast with
        DRAINING; live grants remain releasable/observable. Returns
        the drain-state body.
        """
        return self._rpc("SetDrain", {"draining": bool(draining)})

    def publish_policy(self, revision: int) -> Dict[str, Any]:
        """Publish a new capacity-policy revision (operator-path only).

        The revision must exceed the current one or the authority
        rejects with STALE_GENERATION. Stale-revision queued entries
        are dropped and reported; admitted grants keep their
        protection and stay releasable. Returns the publication
        body (policy_revision, dropped).
        """
        try:
            rev = int(revision)
        except (TypeError, ValueError):
            raise CapacityAuthorityError("invalid_request",
                                         "revision must be an integer")
        return self._rpc("PublishPolicy", {"revision": rev})

    def prepare_policy(self, snapshot: Dict[str, Any]) -> Dict[str, Any]:
        """Validate a policy snapshot without installing it.

        Operator-path only. Returns the prepare body
        (policy_revision, fingerprint, valid, violations). A non-empty
        violations list means the snapshot is rejected and the active
        policy is untouched.
        """
        if not isinstance(snapshot, dict) or not snapshot:
            raise CapacityAuthorityError("invalid_request",
                                         "policy snapshot required")
        return self._prepare_with_op(snapshot)

    def _prepare_with_op(self, snapshot: Dict[str, Any],
                         _retried: bool = False) -> Dict[str, Any]:
        """Validate a policy snapshot under a stable op ID.

        A repeat loss reconciles via observe_op (settled rebuilds the
        recorded validation, not_committed retries once under a fresh
        op ID); anything else propagates.
        """
        op_id = _new_op_id()
        try:
            return self._rpc_with_op("PreparePolicy",
                                     {"policy": snapshot}, op_id)
        except CapacityAuthorityError as exc:
            if getattr(exc, "ambiguous_commit", False) and not _retried:
                obs = self.observe_op(op_id)
                if obs.status == "settled":
                    return {"policy_revision": obs.policy_revision,
                            "fingerprint": obs.fingerprint,
                            "valid": True}
                if obs.status == "not_committed":
                    return self._prepare_with_op(snapshot, True)
            raise

    def activate_policy(self, snapshot: Dict[str, Any],
                        expected_revision: int) -> Dict[str, Any]:
        """Install a prepared snapshot via compare-and-swap.

        Operator-path only. ``expected_revision`` must equal the
        authority's current revision or activation fails with
        STALE_GENERATION consuming nothing. Returns the activation
        body (policy_revision, fingerprint, dropped). Old admitted
        reservations stay releasable under the new revision.
        """
        if not isinstance(snapshot, dict) or not snapshot:
            raise CapacityAuthorityError("invalid_request",
                                         "policy snapshot required")
        try:
            expected = int(expected_revision)
        except (TypeError, ValueError):
            raise CapacityAuthorityError("invalid_request",
                                         "expected revision must be "
                                         "an integer")
        return self._activate_with_op(snapshot, expected)

    def _activate_with_op(self, snapshot: Dict[str, Any],
                          expected: int,
                          _retried: bool = False) -> Dict[str, Any]:
        """Install a prepared snapshot under a stable op ID.

        A replayed activation returns the recorded install instead of a
        spurious STALE_GENERATION; a repeat loss reconciles via
        observe_op (settled rebuilds the recorded install,
        not_committed retries once under a fresh op ID).
        """
        op_id = _new_op_id()
        try:
            return self._rpc_with_op(
                "ActivatePolicy", {"policy": snapshot,
                                   "expected_revision": expected}, op_id)
        except CapacityAuthorityError as exc:
            if getattr(exc, "ambiguous_commit", False) and not _retried:
                obs = self.observe_op(op_id)
                if obs.status == "settled":
                    return {"policy_revision": obs.policy_revision,
                            "fingerprint": obs.fingerprint,
                            "dropped": obs.dropped}
                if obs.status == "not_committed":
                    return self._activate_with_op(snapshot, expected,
                                                  True)
            raise

    def publish_snapshot_policy(
            self, snapshot: Dict[str, Any]) -> Dict[str, Any]:
        """Prepare, activate, and verify a full policy snapshot.

        Operator-path only. Runs PreparePolicy (fail-closed on
        violations), then ActivatePolicy compare-and-swapped on the
        current revision, then verifies the installed revision and
        fingerprint match the activation report. On success records
        the installed revision as this client's validated revision,
        so subsequent acquires stamp a verified policy instead of
        bootstrapping. The installed revision names install order;
        the fingerprint names the limit set.
        """
        prep = self.prepare_policy(snapshot)
        if not prep.get("valid", False):
            raise CapacityAuthorityError(
                "policy_rejected",
                "snapshot invalid: %s" % (prep.get("violations", []),))
        current = prep.get("policy_revision", 0)
        try:
            current = int(current or 0)
        except (TypeError, ValueError):
            current = 0
        act = self.activate_policy(snapshot, current)
        installed = act.get("policy_revision", 0)
        try:
            installed = int(installed or 0)
        except (TypeError, ValueError):
            installed = 0
        if installed != current + 1:
            raise CapacityAuthorityError(
                "publication_mismatch",
                "activation did not advance revision %d (got %r)"
                % (current, act.get("policy_revision")))
        if act.get("fingerprint") != prep.get("fingerprint"):
            raise CapacityAuthorityError(
                "publication_mismatch",
                "installed fingerprint differs from prepared snapshot")
        self._policy_revision = installed
        self._validated_revision = installed
        return {"policy_revision": installed,
                "fingerprint": act.get("fingerprint"),
                "dropped": act.get("dropped", 0)}

    def reconcile(self, reservation_ids, *,
                  recovery_claim_id: str = "") -> Dict[str, Any]:
        """Run authority recovery reconciliation for restored state.

        Operator-path only (the sidecar gates Reconcile on operator
        peers): binds each still-live confirmed reservation to the
        RECOVERING WORKER and lowers the fail-closed recovery gate so
        new grants flow again. Retained-but-unconfirmed entries keep
        holding capacity until their owners settle them.

        ``recovery_claim_id`` is the id returned by
        :meth:`claim_recovery`. When it is supplied, the reservations
        are bound to the WORKER that made the claim -- not to the
        operator's connection -- and only the reservations that worker
        claimed may be transferred to it. When it is omitted, the
        reconciling connection's own peer is the worker (the
        single-identity deployment).
        """
        try:
            ids = [i for i in list(reservation_ids or []) if i]
        except TypeError:
            raise CapacityAuthorityError("invalid_request",
                                         "reservation ids must be a list")
        payload: Dict[str, Any] = {"reservation_ids": ids}
        if recovery_claim_id:
            payload["recovery_claim_id"] = str(recovery_claim_id)
        return self._rpc("Reconcile", payload)
