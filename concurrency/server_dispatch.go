package concurrency

import (
	"bytes"
	"encoding/json"
	"fmt"
	"time"
)

// Operation dispatch: the wire operations and their classification.
//
// The dispatch is the ONLY place that maps an operation name to an
// engine call, so the role classification lives here too: an
// operator operation is refused on the worker socket and a worker
// operation is refused on the operator socket.
//
// Every dispatch here checks the peer's role BEFORE it mutates
// anything, and a malformed body is refused rather than coerced.

// isControlOp reports whether an operation is CONTROL-PLANE traffic:
// the operations that free capacity or administer the authority
// (release, cancel, renew, and the operator control set).
//
// These must always be able to reach the server. A WaitGrant may hold
// a connection for up to maxWaitGrantHold; if waiters could take every
// connection slot, the operations that FREE capacity could not get a
// connection, and the authority would deadlock on exactly the cleanup
// it needs.
//
// This is a CLASSIFICATION of one request, not a second scheduler: the
// connection budget stays one bounded pool.
func isControlOp(op string) bool {
	switch op {
	case OpRelease, OpCancelPending, OpRenewLease,
		OpSetDrain, OpRecoverAuthority, OpReconcile,
		OpClaimRecovery,
		OpPreparePolicy, OpActivatePolicy, OpPublishPolicy,
		OpUpdateGen:
		return true
	}
	return false
}

// isControlReadOp reports whether an operation is a CONTROL-PLANE READ:
// the reads an operator or a reconciling worker uses to observe the
// authority's state.
//
// These are reads, not mutations, but they are on the critical path of
// recovery and administration: the readiness probe, the reconcile
// evidence, and the exact-ticket observation all use them. They must
// not be starved by long waits either, so they share the reserved

// isControlReadOp reports whether an operation is a CONTROL-PLANE READ:
// the reads an operator or a reconciling worker uses to observe the
// authority's state.
//
// These are reads, not mutations, but they are on the critical path of
// recovery and administration: the readiness probe, the reconcile
// evidence, and the exact-ticket observation all use them. They must
// not be starved by long waits either, so they share the reserved
// region.
func isControlReadOp(op string) bool {
	switch op {
	case OpGetHealth, OpObserveTicket, OpObserve, OpObserveOp,
		OpGetCapacity, OpGetQueueState, OpResolve:
		return true
	}
	return false
}

// isOperatorOnlyOp reports whether an operation belongs EXCLUSIVELY to
// the operator role.
//
// These are the operations that change the AUTHORITY's own policy or
// administrative state: they are what an operator does, not what a
// serving gateway worker does. They are served on the OPERATOR socket.
//
// The worker socket refuses them even when the worker's UID also holds
// the operator role on the worker socket path: the two sockets are
// distinct authorities with distinct access policies. That is what
// lets the deployment separate the gateway's serving identity from the
// operator control plane without the serving process acquiring

// isOperatorOnlyOp reports whether an operation belongs EXCLUSIVELY to
// the operator role.
//
// These are the operations that change the AUTHORITY's own policy or
// administrative state: they are what an operator does, not what a
// serving gateway worker does. They are served on the OPERATOR socket.
//
// The worker socket refuses them even when the worker's UID also holds
// the operator role on the worker socket path: the two sockets are
// distinct authorities with distinct access policies. That is what
// lets the deployment separate the gateway's serving identity from the
// operator control plane without the serving process acquiring
// unrestricted operator privileges.
func isOperatorOnlyOp(op string) bool {
	switch op {
	case OpSetDrain, OpRecoverAuthority, OpReconcile,
		OpPreparePolicy, OpActivatePolicy, OpPublishPolicy,
		OpUpdateGen:
		return true
	}
	return false
}

// recoveryClaim is one worker's request to have restored reservations
// rebound to it.
//
// The claim is bound to the worker's OWN peer identity (observed from
// its connection), never to a PID supplied in a request body: an
// unverified PID would let any peer claim another's reservation.
//
// The claim is LIFECYCLE-BOUNDED: it expires, it is counted against
// per-worker and total budgets, and it is removed when the recovery
// transaction that consumes it fails. An unbounded claim map would let

func (s *Server) dispatch(env *Envelope, peer peerCred, cs *connState) *Response {
	worker := cs.peer
	okResp := func(body map[string]any) *Response {
		return &Response{V: ProtocolVersion, Op: env.Op, ID: env.ID, Ok: true, Body: body}
	}
	fail := func(code, reason string) *Response {
		return errorResp(env.Op, env.ID, code, reason)
	}
	toaka := func(v any) map[string]any {
		raw, _ := json.Marshal(v)
		var m map[string]any
		_ = json.Unmarshal(raw, &m)
		return m
	}
	denyUnowned := func(kind, id string) *Response {
		if !s.ownCheck(worker, kind, id) {
			// Promotion-created reservations carry no per-RPC
			// ownership record: extend the acquiring worker's
			// recorded logical-request ownership to them. A forged
			// or foreign id still denies — the engine knows no
			// live reservation for it, or its logical request
			// belongs to another worker.
			if kind == ownRes {
				if lid, ok := s.eng.ReservationLogicalRequest(
					id); ok && s.ownCheck(worker, ownLid, lid) {
					// The worker owns the logical request, so the
					// promotion-created reservation extends to it — unless
					// another worker already owns this reservation key
					// (denied, never overwritten) or the index is full
					// (denied: no unprotected executable grant).
					switch s.ownRecord(worker, ownRes, id) {
					case ownOK:
						return nil
					case ownConflict:
						return fail(ErrPeerDenied, "not owner of referenced entry")
					default:
						return fail(ErrOwnershipUnavailable,
							"ownership index full; grant unprotected")
					}
				}
			}
			return fail(ErrPeerDenied, "not owner of referenced entry")
		}
		return nil
	}

	switch env.Op {
	case OpAcquire:
		id, ttlMs, err := identityFromBody(env.Body)
		if err != nil {
			return fail(ErrInvalidRequest, "malformed acquire body")
		}
		if verr := id.Validate(); verr != nil {
			return fail(ErrInvalidRequest, sanitizeReason(verr.Error()))
		}
		ttl := DefaultLeaseTTL
		if ttlMs > 0 {
			ttl = time.Duration(ttlMs) * time.Millisecond
		}
		// The envelope correlation ID is the stable op ID: a replay with
		// the identical ID returns the recorded grant instead of minting
		// a second reservation.
		r, replayed := s.eng.AcquireWithOp(env.ID, id, ttl)
		body := map[string]any{
			"decision": r.Decision, "reason": r.Reason, "epoch": r.Epoch,
			"policy_revision":       r.PolicyRevision,
			"authority_instance_id": r.AuthorityInstanceID,
		}
		if replayed {
			body["replayed"] = true
		}
		if r.ReservationID != "" {
			// Ownership is protection, not bookkeeping: if the
			// index cannot record it, unwind the grant instead of
			// leaving it executable without an owner. A duplicate
			// key owned by a different worker is a cross-owner
			// replay (idempotent-replay of a foreign grant, or a
			// logical-ID collision): deny with PEER_DENIED, never
			// success. Unwind only a grant this RPC minted; a
			// replayed handle belongs to its owner — leave it live.
			resV := s.ownRecord(worker, ownRes, r.ReservationID)
			lidV := s.ownRecord(worker, ownLid, id.LogicalRequestID)
			if resV == ownConflict || lidV == ownConflict {
				if r.Reason != "idempotent-replay" {
					s.eng.Release(r.ReservationID, r.Epoch,
						OutcomeCancelled)
				}
				return fail(ErrPeerDenied,
					"not owner of referenced entry")
			}
			if resV == ownFull || lidV == ownFull {
				if r.Reason != "idempotent-replay" {
					s.eng.Release(r.ReservationID, r.Epoch,
						OutcomeCancelled)
				}
				return fail(ErrOwnershipUnavailable,
					"ownership index full; grant unwound")
			}
			body["reservation_id"] = r.ReservationID
			body["acquired_at_unix_nano"] = r.AcquiredAt.UnixNano()
			body["lease_deadline_unix_nano"] = r.LeaseDeadline.UnixNano()
		}
		if r.QueueToken != "" {
			// Same duplicate-key discipline as reservations: a queue
			// ticket owned by a different worker is denied, never
			// success. Withdraw only a ticket this RPC queued; a
			// replayed (duplicate-ticket) handle belongs to its
			// owner — leave it queued.
			tokV := s.ownRecord(worker, ownTok, r.QueueToken)
			lidV := s.ownRecord(worker, ownLid, id.LogicalRequestID)
			if tokV == ownConflict || lidV == ownConflict {
				if r.Reason != "duplicate-ticket" {
					s.eng.CancelPending(r.QueueToken,
						id.LogicalRequestID)
				}
				return fail(ErrPeerDenied,
					"not owner of referenced entry")
			}
			if tokV == ownFull || lidV == ownFull {
				if r.Reason != "duplicate-ticket" {
					s.eng.CancelPending(r.QueueToken,
						id.LogicalRequestID)
				}
				return fail(ErrOwnershipUnavailable,
					"ownership index full; ticket withdrawn")
			}
			body["queue_token"] = r.QueueToken
			body["queue_position"] = r.QueuePosition
		}
		return okResp(body)

	case OpPreviewAcquire:
		{
			id, _, err := identityFromBody(env.Body)
			if err != nil {
				return fail(ErrInvalidRequest, "malformed acquire body")
			}
			if verr := id.Validate(); verr != nil {
				return fail(ErrInvalidRequest, sanitizeReason(verr.Error()))
			}
			r := s.eng.PreviewAcquire(id)
			body := map[string]any{
				"decision": r.Decision, "reason": r.Reason, "epoch": r.Epoch,
				"policy_revision": r.PolicyRevision,
			}
			if r.Decision == "queued" {
				body["queue_position"] = r.QueuePosition
			}
			return okResp(body)
		}

	case OpResolve:
		{
			lid, _ := env.Body["logical_request_id"].(string)
			if denied := denyUnowned(ownLid, lid); denied != nil {
				return denied
			}
			rsvID, epoch, werr := s.eng.ResolveReservation(lid)
			if werr != nil {
				return fail(werr.Code, werr.Reason)
			}
			return okResp(map[string]any{"reservation_id": rsvID, "epoch": epoch})
		}

	case OpCancelPending:
		tok, _ := env.Body["queue_token"].(string)
		lid, _ := env.Body["logical_request_id"].(string)
		if len(tok) > MaxIDLength || len(lid) > MaxIDLength {
			return fail(ErrInvalidRequest, "bad cancel selector")
		}
		if denied := denyUnowned(ownTok, tok); denied != nil {
			return denied
		}
		if denied := denyUnowned(ownLid, lid); denied != nil {
			return denied
		}
		n, werr, replayed := s.eng.CancelPendingWithOp(env.ID, tok, lid)
		if werr != nil {
			return fail(werr.Code, werr.Reason)
		}
		// The cancelled ticket is terminal: mark its ownership
		// bindings so they can be reclaimed once the replay window has
		// passed.
		s.ownMarkTerminal(cs.peer, ownTok, tok)
		s.ownMarkTerminal(cs.peer, ownLid, lid)
		body := map[string]any{"removed": n}
		if replayed {
			body["replayed"] = true
		}
		return okResp(body)

	case OpWaitGrant:
		// Exact-ticket grant wait. Ownership-checked like cancel: only the
		// worker that owns the ticket may wait on it. A zero deadline is a
		// non-blocking poll. A single wait may not hold a server slot for
		// more than maxWaitGrantHold — longer waits are rejected so the
		// client polls (matching the Go client's short-wait discipline).
		tok, _ := env.Body["queue_token"].(string)
		if len(tok) == 0 || len(tok) > MaxIDLength {
			return fail(ErrInvalidRequest, "bad queue token")
		}
		if denied := denyUnowned(ownTok, tok); denied != nil {
			return denied
		}
		var deadline time.Time
		if dns, ok := env.Body["deadline_unix_nano"]; ok && dns != nil {
			deadline = time.Unix(0, int64(numField(env.Body, "deadline_unix_nano")))
			if time.Until(deadline) > maxWaitGrantHold {
				return fail(ErrInvalidRequest, "wait deadline exceeds single-hold cap; poll instead")
			}
		}
		// A LONG HOLD parks this connection. The connection pool
		// already reserves slots for control-plane traffic, so a
		// parked waiter never takes the last reachable slot: the
		// operations that FREE capacity and the operator controls can
		// always get a connection.
		g, werr, replayed := s.eng.WaitGrantWithOp(env.ID, tok, deadline)
		if werr != nil {
			return fail(werr.Code, werr.Reason)
		}
		body := map[string]any{
			"decision": g.Decision, "reason": g.Reason,
			"queue_token":    g.Ticket.Token,
			"queue_position": g.QueuePosition,
		}
		if replayed {
			body["replayed"] = true
		}
		if g.ReservationID != "" {
			if resV := s.ownRecord(worker, ownRes, g.ReservationID); resV == ownConflict {
				// Unreachable through the ticket gate above (only the
				// ticket owner gets here), but fail closed without
				// touching another owner's grant.
				return fail(ErrPeerDenied, "not owner of referenced entry")
			} else if resV == ownFull {
				s.eng.Release(g.ReservationID, g.Epoch,
					OutcomeCancelled)
				return fail(ErrOwnershipUnavailable,
					"ownership index full; grant unwound")
			}
			body["reservation_id"] = g.ReservationID
			body["attempt_id"] = g.AttemptID
			body["epoch"] = g.Epoch
			body["policy_revision"] = g.PolicyRevision
			body["acquired_at_unix_nano"] = g.AcquiredAt.UnixNano()
			body["lease_deadline_unix_nano"] = g.LeaseDeadline.UnixNano()
		}
		return okResp(body)

	case OpObserveTicket:
		// Read-only ticket reconcile: same ownership gate as WaitGrant —
		// only the worker that owns the ticket may observe it. An
		// unknown (never-issued, forged) token denies via the ownership
		// index before reaching the engine. No wait, no mutation.
		tok, _ := env.Body["queue_token"].(string)
		if len(tok) == 0 || len(tok) > MaxIDLength {
			return fail(ErrInvalidRequest, "bad queue token")
		}
		if denied := denyUnowned(ownTok, tok); denied != nil {
			return denied
		}
		lid, _ := env.Body["logical_request_id"].(string)
		st := s.eng.TicketStatus(tok, lid)
		body := map[string]any{
			"status": st.Status, "queue_token": tok,
		}
		if lid != "" {
			body["logical_request_id"] = lid
		}
		switch st.Status {
		case GrantGranted:
			body["reservation_id"] = st.ReservationID
			body["epoch"] = st.Epoch
		case GrantPending:
			body["queue_position"] = st.QueuePosition
		}
		return okResp(body)

	case OpObserveOp:
		// Read-only reconcile for one stable op ID: never executes, never
		// mutates. A malformed op selector is rejected; a well-formed but
		// unseen op ID reports unknown (fail closed — the client reconciles
		// nothing and claims nothing).
		opID, _ := env.Body["op_id"].(string)
		if cleanOpID(opID) != nil {
			return fail(ErrInvalidRequest, "bad op id")
		}
		rep := s.eng.ObserveOp(opID)
		obsBody := map[string]any{"status": rep.Status}
		if rep.Op != "" {
			obsBody["op"] = rep.Op
		}
		if rep.Reason != "" {
			obsBody["reason"] = rep.Reason
		}
		if rep.ReservationID != "" {
			obsBody["reservation_id"] = rep.ReservationID
		}
		if rep.Epoch != 0 {
			obsBody["epoch"] = rep.Epoch
		}
		if rep.QueueToken != "" {
			obsBody["queue_token"] = rep.QueueToken
		}
		if rep.Status == OpStatusGranted && rep.QueueToken != "" {
			obsBody["queue_position"] = rep.QueuePosition
		}
		if rep.LeaseDeadlineUnixNano != 0 {
			obsBody["lease_deadline_unix_nano"] = rep.LeaseDeadlineUnixNano
		}
		if rep.PolicyRevision != 0 {
			obsBody["policy_revision"] = rep.PolicyRevision
		}
		if rep.Fingerprint != "" {
			obsBody["fingerprint"] = rep.Fingerprint
		}
		if rep.Removed != 0 {
			obsBody["removed"] = rep.Removed
		}
		if rep.Dropped != 0 {
			obsBody["dropped"] = rep.Dropped
		}
		return okResp(obsBody)

	case OpRelease:
		rsv, _ := env.Body["reservation_id"].(string)
		if denied := denyUnowned(ownRes, rsv); denied != nil {
			return denied
		}
		epoch := uint64(numField(env.Body, "epoch"))
		outcome, _ := env.Body["outcome"].(string)
		if werr, replayed := s.eng.ReleaseWithOp(env.ID, rsv, epoch, outcome); werr != nil {
			// ALREADY_RELEASED is idempotent success for retried frames:
			// report ok with settled=true so callers converge.
			if werr.Code == ErrAlreadyReleased {
				return okResp(map[string]any{"settled": true, "duplicate": true, "reservation_id": rsv, "authority_instance_id": s.eng.Authority().InstanceID})
			}
			return fail(werr.Code, werr.Reason)
		} else if replayed {
			return okResp(map[string]any{"settled": true, "replayed": true, "reservation_id": rsv, "authority_instance_id": s.eng.Authority().InstanceID})
		}
		// The reservation is terminal: mark its ownership binding so
		// it can be reclaimed once the replay window has passed.
		s.ownMarkTerminal(cs.peer, ownRes, rsv)
		return okResp(map[string]any{"settled": true, "reservation_id": rsv, "authority_instance_id": s.eng.Authority().InstanceID})

	case OpRenewLease:
		rsv, _ := env.Body["reservation_id"].(string)
		if denied := denyUnowned(ownRes, rsv); denied != nil {
			return denied
		}
		epoch := uint64(numField(env.Body, "epoch"))
		ttlMs := numField(env.Body, "additional_ttl_ms")
		ttl := time.Duration(ttlMs) * time.Millisecond
		dl, werr := s.eng.RenewLease(rsv, epoch, ttl)
		if werr != nil {
			return fail(werr.Code, werr.Reason)
		}
		return okResp(map[string]any{"lease_deadline_unix_nano": dl.UnixNano()})

	case OpObserve:
		rsv, _ := env.Body["reservation_id"].(string)
		if denied := denyUnowned(ownRes, rsv); denied != nil {
			return denied
		}
		obs, werr := s.eng.Observe(rsv)
		if werr != nil {
			return fail(werr.Code, werr.Reason)
		}
		return okResp(toaka(obs))

	case OpGetCapacity:
		return okResp(toaka(s.eng.GetCapacity()))

	case OpGetQueueState:
		return okResp(toaka(s.eng.GetQueueState()))

	case OpSetDrain:
		if !peer.operator {
			return fail(ErrPeerDenied, "operator role required")
		}
		draining, _ := env.Body["draining"].(bool)
		msg, _ := env.Body["message"].(string)
		s.eng.SetDrain(draining, msg)
		return okResp(map[string]any{"draining": draining})

	case OpUpdateGen:
		if !peer.operator {
			return fail(ErrPeerDenied, "operator role required")
		}
		gen := uint64(numField(env.Body, "generation"))
		n, werr := s.eng.UpdateGeneration(gen)
		if werr != nil {
			return fail(werr.Code, werr.Reason)
		}
		return okResp(map[string]any{"epoch": gen, "invalidated": n})

	case OpGetHealth:
		return okResp(toaka(s.eng.GetHealth()))

	case OpPreparePolicy:
		if !peer.operator {
			return fail(ErrPeerDenied, "operator role required")
		}
		prep, verr := policySnapshotFromBody(env.Body)
		if verr != nil {
			return fail(ErrInvalidRequest, "malformed prepare-policy body")
		}
		rev, _ := s.eng.PolicyInfo()
		fp, violations, werr, replayed := s.eng.PreparePolicyWithOp(env.ID, prep)
		if werr != nil {
			return &Response{V: ProtocolVersion, Op: env.Op, ID: env.ID, Ok: false,
				Body: map[string]any{
					"policy_revision": rev, "fingerprint": fp,
					"valid": false, "violations": violations,
				},
				Error: &WireError{Code: werr.Code, Reason: sanitizeReason(werr.Reason)}}
		}
		prepBody := map[string]any{
			"policy_revision": rev, "fingerprint": fp, "valid": true,
		}
		if replayed {
			prepBody["replayed"] = true
		}
		return okResp(prepBody)

	case OpActivatePolicy:
		if !peer.operator {
			return fail(ErrPeerDenied, "operator role required")
		}
		act, verr := policySnapshotFromBody(env.Body)
		if verr != nil {
			return fail(ErrInvalidRequest, "malformed activate-policy body")
		}
		expected := uint64(numField(env.Body, "expected_revision"))
		res, werr, replayed := s.eng.ActivatePolicyWithOp(env.ID, expected, act)
		if werr != nil {
			if werr.Code == ErrStaleGeneration {
				return fail(werr.Code, werr.Reason)
			}
			return &Response{V: ProtocolVersion, Op: env.Op, ID: env.ID, Ok: false,
				Body:  map[string]any{"violations": res.Violations},
				Error: &WireError{Code: werr.Code, Reason: sanitizeReason(werr.Reason)}}
		}
		actBody := map[string]any{
			"policy_revision": res.Revision, "fingerprint": res.Fingerprint,
			"dropped": res.Dropped,
		}
		if replayed {
			actBody["replayed"] = true
		}
		return okResp(actBody)

	case OpPublishPolicy:
		if !peer.operator {
			return fail(ErrPeerDenied, "operator role required")
		}
		rev := uint64(numField(env.Body, "revision"))
		if rev == 0 {
			return fail(ErrInvalidRequest, "malformed publish-policy body")
		}
		dropped, werr := s.eng.PublishPolicy(rev)
		if werr != nil {
			return fail(werr.Code, werr.Reason)
		}
		return okResp(map[string]any{"policy_revision": rev, "dropped": dropped})

	case OpRecoverAuthority:
		if !peer.operator {
			return fail(ErrPeerDenied, "operator role required")
		}
		epoch := uint64(numField(env.Body, "epoch"))
		if epoch == 0 {
			return fail(ErrInvalidRequest, "malformed recover-authority body")
		}
		n, werr := s.eng.RecoverAuthority(epoch)
		if werr != nil {
			return fail(werr.Code, werr.Reason)
		}
		return okResp(map[string]any{"epoch": epoch, "invalidated": n})

	case OpClaimRecovery:
		// The WORKER half of a recovery ownership transfer.
		//
		// The worker proves its identity by its own connection: the
		// claim is recorded against the connection's SO_PEERCRED peer
		// identity. A PID in the request body would be an unverified
		// claim and is ignored.
		ids, verr := reconcileIDsFromBody(env.Body)
		if verr != nil {
			return fail(ErrInvalidRequest, sanitizeReason(verr.Error()))
		}
		if len(ids) == 0 {
			return fail(ErrInvalidRequest, "recovery claim names no reservation")
		}
		// The claimed ids must be within the WORKER's authorized
		// recovery scope. A worker may claim a reservation it already
		// owns, or one it holds a logical-request binding for. It may
		// NOT name an arbitrary reservation: that would let a worker
		// ask the operator to hand it somebody else's permit.
		//
		// An unknown id is NOT refused here: a reservation restored
		// from the WAL after a restart has no ownership record on this
		// authority instance (the ownership index is per-instance), so
		// the recovering worker legitimately cannot own it yet. The
		// claim is exactly the mechanism that gives it ownership.
		//
		// What IS refused is a claim that names a reservation OWNED BY
		// ANOTHER WORKER: that reservation is already accounted for,
		// and transferring it would move a live permit away from its
		// owner.
		if denied := s.claimScopeDenied(worker, ids); denied != nil {
			return denied
		}
		claimID := recoveryClaimID(worker, ids)
		s.ownMu.Lock()
		cerr := s.recordRecoveryClaimLocked(worker, ids, claimID)
		s.ownMu.Unlock()
		if cerr != nil {
			return fail(cerr.Code, cerr.Reason)
		}
		return okResp(map[string]any{
			"claim_id":   claimID,
			"worker_uid": worker.uid,
			"worker_pid": worker.pid,
			"claimed":    len(ids),
		})

	case OpReconcile:
		if !peer.operator {
			return fail(ErrPeerDenied, "operator role required")
		}
		ids, verr := reconcileIDsFromBody(env.Body)
		if verr != nil {
			return fail(ErrInvalidRequest, sanitizeReason(verr.Error()))
		}
		// The ownership transfer is authorized against a WORKER CLAIM,
		// not against the operator's own connection: the operator
		// approves, the CLAIMED worker receives the ownership.
		//
		// A reconcile with no claim keeps the historical behaviour: the
		// operator's own connection is the reconciling worker. That
		// path is only correct when the operator IS the worker (the
		// single-identity deployment).
		claimID := stringField(env.Body, "recovery_claim_id")
		target := worker
		claimed := []string{}
		if claimID != "" {
			s.ownMu.Lock()
			claim, ok := s.takeRecoveryClaimLocked(claimID, time.Now())
			if ok {
				// The claiming worker must STILL BE THE SAME LIVE
				// PROCESS. A claim whose worker has exited is a dead
				// intent: transferring the reservation to it would
				// hand the ownership to nobody, and the recovering
				// worker could never settle it.
				if !peerStillLive(claim.worker) {
					ok = false
				} else {
					target = claim.worker
					claimed = append(claimed, claim.ids...)
				}
			}
			s.ownMu.Unlock()
			if !ok {
				return fail(ErrInvalidRequest,
					"unknown, expired, already-consumed or superseded "+
						"recovery claim")
			}
		}
		// The transfer set is computed BEFORE the engine reconciles,
		// and a claim SCOPES it: an operator may not hand a worker a
		// reservation the worker did not claim, and may not smuggle
		// an unclaimed reservation into the engine-level reconcile
		// either. Every requested id outside the claim is REFUSED
		// outright, so the engine never sees a reservation that was
		// not authorized for this transaction.
		transferSet := ids
		if claimID != "" {
			outside := subtractIDs(ids, claimed)
			if len(outside) > 0 {
				return fail(ErrInvalidRequest,
					"reconcile names a reservation outside the recovery claim")
			}
			transferSet = intersectIDs(claimed, ids)
		}
		// Validate the COMPLETE proposed transfer BEFORE committing it:
		// every reservation must still be live and mappable to its
		// logical request. A transfer that cannot be completed in
		// full is refused, never partially applied.
		bindings, berr := s.planRecoveryTransfer(target, transferSet)
		if berr != nil {
			return fail(berr.Code, berr.Reason)
		}
		rep, werr := s.eng.Reconcile(transferSet)
		if werr != nil {
			return fail(werr.Code, werr.Reason)
		}
		// Commit the validated bindings. ownRecord is idempotent for
		// the SAME worker and refuses a conflicting owner, so a
		// surviving old-worker binding is reported as a conflict
		// rather than silently overwritten.
		transferred := 0
		for _, b := range bindings {
			resV := s.ownRecord(target, ownRes, b.reservationID)
			if resV != ownOK {
				continue
			}
			if b.logicalRequestID != "" {
				lidV := s.ownRecord(target, ownLid, b.logicalRequestID)
				if lidV != ownOK {
					// The reservation was bound but its logical
					// request was not: the pair is INCOMPLETE. Roll
					// the reservation binding back so the transfer
					// is atomic -- a half-transferred identity would
					// leave the logical request owned by nobody.
					s.ownUnbind(target, ownRes, b.reservationID)
					continue
				}
			}
			transferred++
		}
		body := toaka(rep)
		body["recovered_worker_uid"] = target.uid
		body["recovered_worker_pid"] = target.pid
		body["transferred"] = transferred
		body["requested"] = len(transferSet)
		if transferred != len(transferSet) {
			// Some identities could not be rebound. The engine's
			// recovery gate must NOT be lowered on the strength of a
			// partial transfer: the untransferred reservations are
			// still unaccounted for.
			return fail(ErrOwnershipUnavailable,
				"recovery ownership transfer was incomplete")
		}
		return okResp(body)
	}
	return fail(ErrInvalidRequest, "unknown operation")
}

func errorResp(op, id, code, reason string) *Response {
	return &Response{V: ProtocolVersion, Op: op, ID: id, Ok: false,
		Error: &WireError{Code: code, Reason: sanitizeReason(reason)}}
}

func numField(body map[string]any, key string) int64 {
	if body == nil {
		return 0
	}
	switch v := body[key].(type) {
	case float64:
		return int64(v)
	case int64:
		return v
	case int:
		return int64(v)
	}
	return 0
}

// policySnapshotFromBody extracts the full limits snapshot for
// PreparePolicy/ActivatePolicy. The snapshot must be present as an object
// under the "policy" key; unknown fields are rejected fail-closed.
// Durations are integer nanoseconds (the canonical PolicySnapshot

// policySnapshotFromBody extracts the full limits snapshot for
// PreparePolicy/ActivatePolicy. The snapshot must be present as an object
// under the "policy" key; unknown fields are rejected fail-closed.
// Durations are integer nanoseconds (the canonical PolicySnapshot
// encoding); scope maps use the unambiguous observability keys.
func policySnapshotFromBody(body map[string]any) (PolicySnapshot, error) {
	var p PolicySnapshot
	if body == nil {
		return p, fmt.Errorf("policy: snapshot required")
	}
	rawObj, ok := body["policy"]
	if !ok || rawObj == nil {
		return p, fmt.Errorf("policy: snapshot required")
	}
	raw, err := json.Marshal(rawObj)
	if err != nil {
		return p, err
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&p); err != nil {
		return p, err
	}
	return p, nil
}

// reconcileIDsFromBody extracts the worker-confirmed live reservation set
// for Reconcile. A missing (or null) body means an empty live set, which
// is a no-op success when the recovery gate is down; every present entry

// reconcileIDsFromBody extracts the worker-confirmed live reservation set
// for Reconcile. A missing (or null) body means an empty live set, which
// is a no-op success when the recovery gate is down; every present entry
// must be a well-formed reservation ID.
func reconcileIDsFromBody(body map[string]any) ([]string, error) {
	if body == nil {
		return nil, nil
	}
	raw, ok := body["reservation_ids"]
	if raw == nil {
		return nil, nil
	}
	arr, ok := raw.([]any)
	if !ok {
		return nil, fmt.Errorf("reservation_ids: must be an array")
	}
	ids := make([]string, 0, len(arr))
	for _, v := range arr {
		s, ok := v.(string)
		if !ok {
			return nil, fmt.Errorf("reservation_ids: entries must be strings")
		}
		if err := cleanID(s, MaxIDLength, "reservation_id"); err != nil {
			return nil, err
		}
		ids = append(ids, s)
	}
	return ids, nil
}
