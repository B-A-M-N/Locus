package concurrency

import (
	"encoding/binary"
	"fmt"
	"hash/fnv"
	"time"
)

// The operation journal: stable operation IDs, their recorded
// outcomes, and the replay rules.
//
// A mutating RPC carries ONE stable client-issued operation ID, so a
// lost response can be reconciled instead of replayed blindly. The
// journal records what each operation did, bounded in size, so a
// replay returns the recorded verdict verbatim -- and a replay of an
// operation whose capacity was already settled returns a terminal
// duplicate rather than minting new capacity.
//
// The journal is bookkeeping over the Engine's state, never a second
// owner of it: every method here runs under the Engine's single lock
// and reads or writes the Engine's own records.

// maxOpRecords bounds the stable-op-ID journal. When full, an arbitrary
// entry is evicted; a later replay of the evicted op executes fresh,
// backstopped by the attempt-triple idempotency (Acquire) and the
// exactly-once settlement verdicts (Release/CancelPending) — eviction
// degrades to current behavior, never to a second grant.
const maxOpRecords = 4096

// opRecord journals one state-changing RPC under its stable client-issued
// op ID so a lost response is recoverable by replaying the identical op
// ID. Result fields are op-specific (only the executed op's fields are
// populated); Status classifies the outcome for ObserveOp reconcile:
// granted (holds a live reservation or queued ticket), settled
// (terminal — nothing held), or not_committed (rejected or never ran —
// safe to issue a fresh op ID). Code/Reason carry the recorded failure

// opRecord journals one state-changing RPC under its stable client-issued
// op ID so a lost response is recoverable by replaying the identical op
// ID. Result fields are op-specific (only the executed op's fields are
// populated); Status classifies the outcome for ObserveOp reconcile:
// granted (holds a live reservation or queued ticket), settled
// (terminal — nothing held), or not_committed (rejected or never ran —
// safe to issue a fresh op ID). Code/Reason carry the recorded failure
// for rejections (empty Code means the op succeeded).
type opRecord struct {
	Op          string
	Fingerprint string
	Status      string
	Acquire     AcquireResult
	Grant       GrantResult
	Removed     int
	PrepareFP   string
	Violations  []string
	Activate    PolicyResult
	Code        string
	Reason      string
	// Reconcile detail: the exact handle the op granted or settled, plus
	// the policy identity for Prepare/Activate replays.
	ReservationID         string
	Epoch                 uint64
	QueueToken            string
	QueuePosition         int
	LeaseDeadlineUnixNano int64
	PolicyRevision        uint64
	PolicyFP              string
	Dropped               int
	// StoredAtUnixNano is the wall time the outcome was journaled
	// (replay preserves the original value): lifecycle retention
	// evicts only terminal records older than opReplayWindow.
	StoredAtUnixNano int64
	// Redundant marks a record that journals an operation against
	// ALREADY-TERMINAL state: a duplicate settlement of an
	// already-settled reservation, or a rejection that committed
	// nothing. Such a record is NOT a liability — the authoritative
	// terminal truth lives in the reservation or tombstone record.
	// It never consumes the settlement reserve, and it is the first
	// evidence dropped when the journal must make room for a real
	// liability.
	Redundant bool
}

// opReplayWindow bounds how long terminal op evidence is retained.
// Active reservations, queued tickets, and uncertain settlements are
// always retained regardless of age; terminal outcomes older than

// opReplayWindow bounds how long terminal op evidence is retained.
// Active reservations, queued tickets, and uncertain settlements are
// always retained regardless of age; terminal outcomes older than
// this window may compact once recovery no longer needs them.
const opReplayWindow = 30 * time.Minute

// maxOpSettlementReserve bounds the operation-journal capacity that is
// GUARANTEED to terminal cleanup.
//
// A saturated journal must refuse NEW work (a fresh Acquire, a policy
// activation) — that is correct fail-closed behavior. It must never
// refuse the releases and cancellations that FREE capacity: refusing
// those deadlocks the authority, because the only way to make room
// is the operation being refused.
//
// The split is therefore:
//
//   - maxOpRecords bounds NEW-WORK op records. New work may never
//     consume the settlement reserve.
//   - maxOpSettlementReserve is a hard ceiling on the total op journal
//     size, leaving guaranteed room for terminal cleanup.
//
// Every admitted reservation holds one settlement slot, and an
// admission that would exceed the settlement budget is refused
// fail-closed BEFORE it commits. That makes "every admitted
// reservation has sufficient durable settlement capacity reserved"
// true by construction rather than by hope.
//
// The settlement record itself is durable regardless: release and
// cancel fsync their WAL record (carrying the op identity) BEFORE
// acknowledging. A settlement that cannot be journaled in memory
// still has its durable evidence, and the op journal is a replay

// maxOpSettlementReserve bounds the operation-journal capacity that is
// GUARANTEED to terminal cleanup.
//
// A saturated journal must refuse NEW work (a fresh Acquire, a policy
// activation) — that is correct fail-closed behavior. It must never
// refuse the releases and cancellations that FREE capacity: refusing
// those deadlocks the authority, because the only way to make room
// is the operation being refused.
//
// The split is therefore:
//
//   - maxOpRecords bounds NEW-WORK op records. New work may never
//     consume the settlement reserve.
//   - maxOpSettlementReserve is a hard ceiling on the total op journal
//     size, leaving guaranteed room for terminal cleanup.
//
// Every admitted reservation holds one settlement slot, and an
// admission that would exceed the settlement budget is refused
// fail-closed BEFORE it commits. That makes "every admitted
// reservation has sufficient durable settlement capacity reserved"
// true by construction rather than by hope.
//
// The settlement record itself is durable regardless: release and
// cancel fsync their WAL record (carrying the op identity) BEFORE
// acknowledging. A settlement that cannot be journaled in memory
// still has its durable evidence, and the op journal is a replay
// convenience — never the authority for "was this settled".
const maxOpSettlementReserve = 512

// opCommit carries one stable client op into a physical commit so the
// WAL record and the journal entry share a single fsync. Nil for

// opCommit carries one stable client op into a physical commit so the
// WAL record and the journal entry share a single fsync. Nil for
// plain (non-op) paths, which behave exactly as before.
type opCommit struct {
	OpID        string
	Op          string
	Fingerprint string
}

// hashOpFields hashes length-prefixed strings and little-endian integers

// hashOpFields hashes length-prefixed strings and little-endian integers
// so IDs containing delimiter bytes stay unambiguous. Stdlib-only.
func hashOpFields(strs []string, nums []uint64) string {
	h := fnv.New64a()
	var lb [8]byte
	for _, s := range strs {
		binary.LittleEndian.PutUint64(lb[:], uint64(len(s)))
		h.Write(lb[:])
		h.Write([]byte(s))
	}
	for _, n := range nums {
		binary.LittleEndian.PutUint64(lb[:], n)
		h.Write(lb[:])
	}
	return fmt.Sprintf("%016x", h.Sum64())
}

// Stable-op fingerprints bind a replay to the exact operation it
// recorded: a reused op ID with a different operation or different
// request identity is a fail-closed mismatch, never a second execution.
// WaitGrant binds the ticket only — never the client wait deadline, which

// Stable-op fingerprints bind a replay to the exact operation it
// recorded: a reused op ID with a different operation or different
// request identity is a fail-closed mismatch, never a second execution.
// WaitGrant binds the ticket only — never the client wait deadline, which
// legitimately varies across replays of the same hold.
func opFingerprintAcquire(id *RequestIdentity) string { return fingerprintOf(id) }

func opFingerprintRelease(reservationID string, epoch uint64, outcome string) string {
	return hashOpFields([]string{reservationID, outcome}, []uint64{epoch})
}

func opFingerprintCancel(queueToken, logicalRequestID string) string {
	return hashOpFields([]string{queueToken, logicalRequestID}, nil)
}

func opFingerprintWait(queueToken string) string {
	return hashOpFields([]string{queueToken}, nil)
}

func opFingerprintPrepare(p PolicySnapshot) string { return PolicyFingerprint(p) }

func opFingerprintActivate(expectedRevision uint64, p PolicySnapshot) string {
	return hashOpFields([]string{PolicyFingerprint(p)}, []uint64{expectedRevision})
}

// storeOpLocked records a fresh op outcome, first-wins: a concurrent
// duplicate that lost the race returns the winner's record instead of
// overwriting it, so identical replays always converge. Callers hold mu.
//
// Retention is lifecycle-aware, never arbitrary: when the index is
// full, only terminal records older than opReplayWindow whose capacity
// is provably no longer held may be evicted. Active reservations,
// queued tickets, and uncertain settlements are always retained. The
// returned bool is false when nothing could be retained (the caller
// must fail closed without changing capacity — reserveOpSlotLocked

// storeOpLocked records a fresh op outcome, first-wins: a concurrent
// duplicate that lost the race returns the winner's record instead of
// overwriting it, so identical replays always converge. Callers hold mu.
//
// Retention is lifecycle-aware, never arbitrary: when the index is
// full, only terminal records older than opReplayWindow whose capacity
// is provably no longer held may be evicted. Active reservations,
// queued tickets, and uncertain settlements are always retained. The
// returned bool is false when nothing could be retained (the caller
// must fail closed without changing capacity — reserveOpSlotLocked
// exists so mutating paths check before they commit).
func (e *Engine) storeOpLocked(opID string, rec *opRecord, kind int) (*opRecord, bool) {
	if existing, ok := e.opLog[opID]; ok {
		return existing, true
	}
	if rec.StoredAtUnixNano == 0 {
		rec.StoredAtUnixNano = e.now().UnixNano()
	}
	if kind == opKindSettlement {
		// Terminal cleanup draws on the settlement reserve: the
		// journal may exceed maxOpRecords up to the hard ceiling, so
		// a saturated journal can never refuse to record the
		// settlement of a liability it admitted. (The durable
		// evidence is the fsync'd WAL record either way; this
		// journal entry only makes the replay cheap.)
		//
		if len(e.opLog) >= maxOpRecords+maxOpSettlementReserve {
			e.compactOpLocked()
		}
		// The hard ceiling is a CEILING, not a hint: when compaction
		// could not free a slot the record is not journaled. The
		// settlement still proceeds on its durable WAL evidence, so
		// declining the entry can never strand a liability.
		if len(e.opLog) >= maxOpRecords+maxOpSettlementReserve {
			return nil, false
		}
		e.opLog[opID] = rec
		return rec, true
	}
	if len(e.opLog) >= maxOpRecords {
		if e.compactOpLocked() == 0 {
			return nil, false
		}
	}
	e.opLog[opID] = rec
	return rec, true
}

// opIsRedundantTerminalLocked reports whether a terminal operation
// targets state that is ALREADY terminal, so it admits NO new liability.
//
// The distinction is the whole point of the settlement reserve. The
// FIRST required terminal settlement of a LIVE reservation is a real
// liability the engine admitted, and it must always be journalable -- a
// saturated journal can never refuse the release that frees capacity.
// A redundant operation against already-terminal state is NOT such a
// liability: nothing new is held, so the authoritative answer comes
// from the reservation/tombstone record and the operation must not
// consume journal capacity.
//
// The decision is made from the PRE-operation state, never from the
// post-operation state: the first release of a live reservation flips
// Released to true, so a post-state test would classify the required
// settlement as redundant and strand the liability it owed.
//

// opIsRedundantTerminalLocked reports whether a terminal operation
// targets state that is ALREADY terminal, so it admits NO new liability.
//
// The distinction is the whole point of the settlement reserve. The
// FIRST required terminal settlement of a LIVE reservation is a real
// liability the engine admitted, and it must always be journalable -- a
// saturated journal can never refuse the release that frees capacity.
// A redundant operation against already-terminal state is NOT such a
// liability: nothing new is held, so the authoritative answer comes
// from the reservation/tombstone record and the operation must not
// consume journal capacity.
//
// The decision is made from the PRE-operation state, never from the
// post-operation state: the first release of a live reservation flips
// Released to true, so a post-state test would classify the required
// settlement as redundant and strand the liability it owed.
//
// Callers hold mu.
func (e *Engine) opIsRedundantTerminalLocked(op string, reservationID string,
	queueToken string, epoch uint64) bool {
	switch op {
	case OpRelease:
		// A release settles the named reservation. It is redundant
		// only when that reservation is ALREADY TERMINAL (released or
		// fenced).
		//
		// An UNKNOWN reservation is NOT redundant: the release commits
		// no transition and is rejected (NOT_FOUND). That rejection is
		// journaled as not_committed so a reconcile can tell a typo
		// from a terminal duplicate, so it keeps its journal slot.
		if reservationID == "" {
			return true
		}
		rsv, ok := e.reservations[reservationID]
		if !ok {
			return false
		}
		return rsv.Released || rsv.Fenced
	case OpCancelPending:
		// A cancel withdraws a queued ticket. It is redundant when
		// the ticket is no longer queued and no promotion won.
		if queueToken == "" {
			return true
		}
		if _, queued := e.tickets[queueToken]; queued {
			return false
		}
		if g, ok := e.grants[queueToken]; ok {
			if g.Status == GrantGranted && !g.Settled {
				return false // the promotion won: the caller now holds it
			}
		}
		return true
	}
	return false
}

// reserveOpSlotLocked fails closed BEFORE a state-changing operation
// commits when the op journal cannot durably represent one more
// record and nothing is safely evictable. A journaled op ID needs no
// slot: replays converge on the existing record without new capacity.
//
// opKind selects the budget:
//
//   - opKindNewWork (Acquire, policy ops) may use the ordinary journal
//     region only. It may NEVER consume the settlement reserve, so a
//     saturated journal refuses new work instead of consuming the
//     capacity that terminal cleanup needs.
//   - opKindSettlement (Release, CancelPending) may use the settlement
//     reserve, so cleanup stays executable during saturation.
//
// A settlement that still cannot be journaled is not refused: its
// durable evidence is the WAL record (fsync'd before acknowledgment),
// and the op journal is only a replay convenience. Refusing a release

// reserveOpSlotLocked fails closed BEFORE a state-changing operation
// commits when the op journal cannot durably represent one more
// record and nothing is safely evictable. A journaled op ID needs no
// slot: replays converge on the existing record without new capacity.
//
// opKind selects the budget:
//
//   - opKindNewWork (Acquire, policy ops) may use the ordinary journal
//     region only. It may NEVER consume the settlement reserve, so a
//     saturated journal refuses new work instead of consuming the
//     capacity that terminal cleanup needs.
//   - opKindSettlement (Release, CancelPending) may use the settlement
//     reserve, so cleanup stays executable during saturation.
//
// A settlement that still cannot be journaled is not refused: its
// durable evidence is the WAL record (fsync'd before acknowledgment),
// and the op journal is only a replay convenience. Refusing a release
// would strand the very capacity the release frees.
func (e *Engine) reserveOpSlotLocked(opID string, kind int) error {
	if _, ok := e.opLog[opID]; ok {
		return nil
	}
	if kind == opKindSettlement {
		// Terminal cleanup: guaranteed room below the hard ceiling.
		if len(e.opLog) < maxOpRecords+maxOpSettlementReserve {
			return nil
		}
		// Even the reserve is exhausted (more outstanding settlements
		// than the reserve allows — impossible while the admission
		// budget holds, but never assumed). Try compaction; if nothing
		// is evictable the settlement still proceeds on its durable
		// WAL evidence.
		e.compactOpLocked()
		return nil
	}
	// New work: the ordinary region only.
	if len(e.opLog) < maxOpRecords {
		return nil
	}
	if e.compactOpLocked() > 0 {
		return nil
	}
	return &WireError{Code: ErrOpIndexFull, Reason: "operation journal saturated; reconcile liabilities before retrying"}
}

// Op-journal budget kinds. New work and terminal cleanup draw on
// separate budgets so a saturated journal can never strand a

// opBackingLiveLocked reports whether an op journal entry still names
// capacity the engine holds: a live reservation, a live queue ticket,
// or an unsettled grant. Such entries are never evicted — dropping
// them would abandon a possibly-live permit.
func (e *Engine) opBackingLiveLocked(rec *opRecord) bool {
	if rec == nil {
		return false
	}
	if rec.ReservationID != "" {
		if rsv, ok := e.reservations[rec.ReservationID]; ok && !rsv.Released && !rsv.Fenced {
			return true
		}
	}
	if rec.QueueToken != "" {
		if _, ok := e.tickets[rec.QueueToken]; ok {
			return true
		}
		if g, ok := e.grants[rec.QueueToken]; ok && !g.Settled {
			return true
		}
	}
	return false
}

// compactOpLocked evicts at most enough terminal journal entries to
// admit one record: only settled or not_committed outcomes older than
// opReplayWindow whose capacity is provably released, plus granted
// outcomes whose backing is provably dead and old. Returns the number

// compactOpLocked evicts at most enough terminal journal entries to
// admit one record: only settled or not_committed outcomes older than
// opReplayWindow whose capacity is provably released, plus granted
// outcomes whose backing is provably dead and old. Returns the number
// evicted. A full index of live or recent evidence compacts nothing.
func (e *Engine) compactOpLocked() int {
	cutoff := e.now().UnixNano() - int64(opReplayWindow)
	evicted := 0
	for id, rec := range e.opLog {
		if len(e.opLog)-evicted < maxOpRecords {
			break
		}
		if rec == nil {
			delete(e.opLog, id)
			evicted++
			continue
		}
		if rec.StoredAtUnixNano == 0 || rec.StoredAtUnixNano > cutoff {
			continue
		}
		if e.opBackingLiveLocked(rec) {
			continue
		}
		delete(e.opLog, id)
		evicted++
	}
	return evicted
}

// stampOpLocked attaches one stable op to a physical WAL record before
// it is fsync'd, so the transition and its recoverable journal entry
// share a single atomic commit. No-op for nil op (plain paths keep

// stampOpLocked attaches one stable op to a physical WAL record before
// it is fsync'd, so the transition and its recoverable journal entry
// share a single atomic commit. No-op for nil op (plain paths keep
// their exact current records).
func (e *Engine) stampOpLocked(rec *LedgerRecord, op *opCommit, status string) {
	if op == nil || rec == nil {
		return
	}
	rec.OpID = op.OpID
	rec.OpType = op.Op
	rec.OpFingerprint = op.Fingerprint
	rec.OpStatus = status
	rec.OpStoredAtUnixNano = e.now().UnixNano()
}

// matchOpLocked verifies a journal hit names the same operation with the
// same request fingerprint. A mismatch is a fail-closed reuse, never an

// matchOpLocked verifies a journal hit names the same operation with the
// same request fingerprint. A mismatch is a fail-closed reuse, never an
// execution. Callers hold mu.
func (e *Engine) matchOpLocked(op, opID, fingerprint string) (*opRecord, *WireError) {
	rec, ok := e.opLog[opID]
	if !ok {
		return nil, nil
	}
	if rec.Op != op || rec.Fingerprint != fingerprint {
		return nil, &WireError{Code: ErrInvalidRequest, Reason: "op id reuse with different operation or request"}
	}
	return rec, nil
}

func opErrToWire(code, reason string) *WireError {
	if code == "" {
		return nil
	}
	return &WireError{Code: code, Reason: reason}
}

// AcquireWithOp executes one Acquire under a stable client-issued op ID.
// A replay with the identical op ID and request returns the recorded
// grant or rejection verbatim without minting a second reservation; a
// reused op ID with a different request is rejected fail-closed. The

// AcquireWithOp executes one Acquire under a stable client-issued op ID.
// A replay with the identical op ID and request returns the recorded
// grant or rejection verbatim without minting a second reservation; a
// reused op ID with a different request is rejected fail-closed. The
// returned bool reports a journal replay (true) versus a fresh execution.
func (e *Engine) AcquireWithOp(opID string, id RequestIdentity, leaseTTL time.Duration) (AcquireResult, bool) {
	if err := cleanOpID(opID); err != nil {
		return AcquireResult{Decision: "rejected", Reason: ErrInvalidRequest + ": bad op id"}, false
	}
	fp := opFingerprintAcquire(&id)
	e.mu.Lock()
	defer e.mu.Unlock()
	if rec, werr := e.matchOpLocked(OpAcquire, opID, fp); werr != nil {
		return AcquireResult{Decision: "rejected", Reason: werr.Code + ": " + sanitizeReason(werr.Reason)}, false
	} else if rec != nil {
		// State-aware replay: the recorded result is only valid
		// while its capacity still exists. A released, fenced,
		// cancelled, or expired attempt replays as a terminal
		// duplicate — never as a fresh executable permit.
		return e.resolveOpAcquireLocked(rec), true
	}
	// Reserve journal capacity BEFORE changing capacity: a saturated
	// index with nothing safely evictable refuses the mutation
	// fail-closed instead of committing an unreconcilable grant.
	if rerr := e.reserveOpSlotLocked(opID, opKindNewWork); rerr != nil {
		if w, ok := rerr.(*WireError); ok {
			return AcquireResult{Decision: "rejected", Reason: w.Code + ": " + sanitizeReason(w.Reason)}, false
		}
		return AcquireResult{Decision: "rejected", Reason: ErrAuthorityUnavailable + ": op journal unavailable"}, false
	}
	opc := &opCommit{OpID: opID, Op: OpAcquire, Fingerprint: fp}
	r := e.acquireLocked(id, leaseTTL, opc)
	status := OpStatusNotCommitted
	var rsv, tok string
	if r.Decision == DecisionAdmitted {
		status, rsv = OpStatusGranted, r.ReservationID
	} else if r.Decision == DecisionQueued {
		status, tok = OpStatusGranted, r.QueueToken
	}
	rec := &opRecord{
		Op: OpAcquire, Fingerprint: fp, Status: status,
		Acquire: r, ReservationID: rsv, Epoch: r.Epoch,
		QueueToken: tok, QueuePosition: r.QueuePosition,
	}
	if r.Decision == DecisionRejected {
		// Record the rejection reason so reconcile can tell a
		// correctable rejection (stale policy) from a terminal
		// attempt (already settled) from a momentary one. Rejections
		// commit no physical transition, so the outcome is journaled
		// as a standalone op record (same fsync discipline).
		rec.Code, rec.Reason = "rejected", r.Reason
		opRec := LedgerRecord{Kind: LedgerKindOp}
		e.stampOpLocked(&opRec, opc, OpStatusNotCommitted)
		opRec.OpCode, opRec.OpReason = rec.Code, rec.Reason
		if werr := e.walLocked(opRec); werr != nil {
			e.metrics.totalRejected++
			return AcquireResult{Decision: "rejected", Reason: ErrAuthorityUnavailable}, false
		}
	}
	if !r.LeaseDeadline.IsZero() {
		rec.LeaseDeadlineUnixNano = r.LeaseDeadline.UnixNano()
	}
	stored, ok := e.storeOpLocked(opID, rec, opKindNewWork)
	if !ok {
		// Reserved slot lost to a concurrent unlock-gap op; the
		// physical outcome already committed, so report it honestly:
		// a same-op retry re-derives safely via attempt identity.
		return r, false
	}
	if stored != rec {
		return stored.Acquire, true
	}
	return r, false
}

// resolveOpAcquireLocked replays a recorded Acquire op against CURRENT
// authority state (caller holds Engine.mu). It mirrors ObserveOp's
// granted-recheck: a live reservation replays the original grant, a
// live ticket replays the original queue token, a promoted ticket
// replays the verified live grant, and anything released, fenced,
// cancelled, expired, or tombstone-evicted replays as a terminal
// duplicate — never as an executable permit. A recorded rejection has
// no state transition and replays verbatim. No reservation is created

// resolveOpAcquireLocked replays a recorded Acquire op against CURRENT
// authority state (caller holds Engine.mu). It mirrors ObserveOp's
// granted-recheck: a live reservation replays the original grant, a
// live ticket replays the original queue token, a promoted ticket
// replays the verified live grant, and anything released, fenced,
// cancelled, expired, or tombstone-evicted replays as a terminal
// duplicate — never as an executable permit. A recorded rejection has
// no state transition and replays verbatim. No reservation is created
// here; the fingerprint and ownership gates already ran in matchOpLocked.
func (e *Engine) resolveOpAcquireLocked(rec *opRecord) AcquireResult {
	if rec.ReservationID != "" {
		if rsv, ok := e.reservations[rec.ReservationID]; ok && !rsv.Released && !rsv.Fenced {
			return rec.Acquire
		}
		e.metrics.totalRejected++
		return AcquireResult{Decision: "rejected", Reason: "duplicate: attempt already settled"}
	}
	if rec.QueueToken != "" {
		if _, ok := e.tickets[rec.QueueToken]; ok {
			return rec.Acquire
		}
		if g, ok := e.grants[rec.QueueToken]; ok {
			if g.Status == GrantGranted && !g.Settled {
				if rsv, ok2 := e.reservations[g.ReservationID]; ok2 && !rsv.Released && !rsv.Fenced {
					return AcquireResult{Decision: "admitted", ReservationID: rsv.ID,
						Epoch: rsv.Epoch, AcquiredAt: rsv.AcquiredAt,
						PolicyRevision: rsv.PolicyRevision, AuthorityInstanceID: e.instanceID,
						LeaseDeadline: rsv.LeaseDeadline, Reason: "op-replay-promoted",
						RetrySlot: rsv.Identity.AttemptKind == AttemptRetry}
				}
			}
			e.metrics.totalRejected++
			return AcquireResult{Decision: "rejected", Reason: "duplicate: attempt already settled"}
		}
		// No ticket and no grant record: cancelled/expired (or
		// tombstone-evicted terminal). Either way not executable.
		e.metrics.totalRejected++
		return AcquireResult{Decision: "rejected", Reason: "duplicate: attempt already cancelled"}
	}
	return rec.Acquire
}

// ReleaseWithOp settles one reservation under a stable op ID. A replayed
// Release returns the recorded settlement without touching capacity
// twice; an unknown reservation fails closed as not_committed (a typo'd

// ReleaseWithOp settles one reservation under a stable op ID. A replayed
// Release returns the recorded settlement without touching capacity
// twice; an unknown reservation fails closed as not_committed (a typo'd
// ID must never read as proof the real grant settled).
func (e *Engine) ReleaseWithOp(opID, reservationID string, epoch uint64, outcome string) (*WireError, bool) {
	if err := cleanOpID(opID); err != nil {
		return &WireError{Code: ErrInvalidRequest, Reason: "bad op id"}, false
	}
	fp := opFingerprintRelease(reservationID, epoch, outcome)
	e.mu.Lock()
	defer e.mu.Unlock()
	if rec, werr := e.matchOpLocked(OpRelease, opID, fp); werr != nil {
		return werr, false
	} else if rec != nil {
		return opErrToWire(rec.Code, rec.Reason), true
	}
	if rerr := e.reserveOpSlotLocked(opID, opKindSettlement); rerr != nil {
		if w, ok := rerr.(*WireError); ok {
			return w, false
		}
		return &WireError{Code: ErrAuthorityUnavailable, Reason: "op journal unavailable"}, false
	}
	opc := &opCommit{OpID: opID, Op: OpRelease, Fingerprint: fp}
	// Redundancy is decided from the PRE-state: the FIRST release of a
	// live reservation is a required settlement (a real liability the
	// engine admitted) and must stay journalable; a release of an
	// ALREADY-terminal reservation settles nothing new, so its
	// authoritative answer is the reservation record and it must not
	// consume journal capacity.
	redundant := e.opIsRedundantTerminalLocked(OpRelease, reservationID, "", epoch)
	werr := e.releaseLocked(reservationID, epoch, outcome, opc)
	rec := &opRecord{Op: OpRelease, Fingerprint: fp, ReservationID: reservationID, Epoch: epoch}
	if werr == nil || werr.Code == ErrAlreadyReleased {
		rec.Status = OpStatusSettled
	} else {
		// No transition committed: journal the rejection standalone so
		// ObserveOp answers not_committed durably.
		rec.Status, rec.Code, rec.Reason = OpStatusNotCommitted, werr.Code, werr.Reason
		opRec := LedgerRecord{Kind: LedgerKindOp}
		e.stampOpLocked(&opRec, opc, OpStatusNotCommitted)
		opRec.OpCode, opRec.OpReason = rec.Code, rec.Reason
		if werr2 := e.walLocked(opRec); werr2 != nil {
			return &WireError{Code: ErrAuthorityUnavailable, Reason: "durability unavailable"}, false
		}
	}
	if redundant {
		// A redundant terminal operation is not journaled: it holds no
		// liability, so it must not consume journal capacity. The
		// terminal verdict is still reported honestly, and the durable
		// WAL record (written above for a committed release) remains
		// the authority.
		return werr, false
	}
	stored, ok := e.storeOpLocked(opID, rec, opKindSettlement)
	if !ok {
		return werr, false
	}
	if stored != rec {
		return opErrToWire(stored.Code, stored.Reason), true
	}
	return werr, false
}

// CancelPendingWithOp withdraws queued entries under a stable op ID. A
// replayed Cancel returns the recorded removal count; a promotion that
// won the race records ALREADY_GRANTED with the exact reservation so the
// client retains and settles it; an unknown selector records settled
// (nothing held for it — the grants index is checked first, so a live

// CancelPendingWithOp withdraws queued entries under a stable op ID. A
// replayed Cancel returns the recorded removal count; a promotion that
// won the race records ALREADY_GRANTED with the exact reservation so the
// client retains and settles it; an unknown selector records settled
// (nothing held for it — the grants index is checked first, so a live
// grant can never hide behind NOT_FOUND).
func (e *Engine) CancelPendingWithOp(opID, queueToken, logicalRequestID string) (int, *WireError, bool) {
	if err := cleanOpID(opID); err != nil {
		return 0, &WireError{Code: ErrInvalidRequest, Reason: "bad op id"}, false
	}
	fp := opFingerprintCancel(queueToken, logicalRequestID)
	e.mu.Lock()
	defer e.mu.Unlock()
	if rec, werr := e.matchOpLocked(OpCancelPending, opID, fp); werr != nil {
		return 0, werr, false
	} else if rec != nil {
		return rec.Removed, opErrToWire(rec.Code, rec.Reason), true
	}
	if rerr := e.reserveOpSlotLocked(opID, opKindSettlement); rerr != nil {
		if w, ok := rerr.(*WireError); ok {
			return 0, w, false
		}
		return 0, &WireError{Code: ErrAuthorityUnavailable, Reason: "op journal unavailable"}, false
	}
	opc := &opCommit{OpID: opID, Op: OpCancelPending, Fingerprint: fp}
	// Redundancy is decided from the PRE-state: a cancel that withdraws
	// a still-queued ticket is a required terminal settlement, while a
	// cancel of an already-terminal ticket settles nothing new and must
	// not consume journal capacity.
	redundant := e.opIsRedundantTerminalLocked(OpCancelPending, "", queueToken, 0)
	n, werr := e.cancelPendingLocked(queueToken, logicalRequestID, opc)
	rec := &opRecord{Op: OpCancelPending, Fingerprint: fp}
	standalone := false
	if werr == nil {
		rec.Status, rec.Removed = OpStatusSettled, n
	} else if werr.Code == ErrAlreadyGranted {
		// The promotion won the race but this op withdrew nothing:
		// journal the granted handle standalone so the caller retains
		// and settles the exact reservation.
		standalone = true
		rec.Status, rec.Code, rec.Reason = OpStatusGranted, werr.Code, werr.Reason
		if queueToken != "" {
			if g, ok := e.grants[queueToken]; ok {
				rec.ReservationID, rec.Epoch = g.ReservationID, g.Epoch
			}
		}
	} else if werr.Code == ErrNotFound {
		standalone = true
		rec.Status = OpStatusSettled
	} else {
		standalone = true
		rec.Status, rec.Code, rec.Reason = OpStatusNotCommitted, werr.Code, werr.Reason
	}
	if standalone {
		opRec := LedgerRecord{Kind: LedgerKindOp}
		e.stampOpLocked(&opRec, opc, rec.Status)
		opRec.OpCode, opRec.OpReason = rec.Code, rec.Reason
		opRec.OpRemoved = rec.Removed
		opRec.ReservationID, opRec.Epoch = rec.ReservationID, rec.Epoch
		opRec.QueueToken = queueToken
		if werr2 := e.walLocked(opRec); werr2 != nil {
			return 0, &WireError{Code: ErrAuthorityUnavailable, Reason: "durability unavailable"}, false
		}
	}
	if redundant {
		// A redundant terminal operation holds no liability, so it must
		// not consume journal capacity. The terminal verdict is still
		// reported honestly.
		return n, werr, false
	}
	stored, ok := e.storeOpLocked(opID, rec, opKindSettlement)
	if !ok {
		return n, werr, false
	}
	if stored != rec {
		return stored.Removed, opErrToWire(stored.Code, stored.Reason), true
	}
	return n, werr, false
}

// WaitGrantWithOp waits on one queue ticket under a stable op ID. A
// replay returns the recorded verdict without re-waiting; only the
// ticket binds the op, never the client wait deadline. Terminal verdicts
// (granted/cancelled/expired) record settled-or-granted; a still-queued
// poll records not_committed so a later hold with a fresh op ID waits

// WaitGrantWithOp waits on one queue ticket under a stable op ID. A
// replay returns the recorded verdict without re-waiting; only the
// ticket binds the op, never the client wait deadline. Terminal verdicts
// (granted/cancelled/expired) record settled-or-granted; a still-queued
// poll records not_committed so a later hold with a fresh op ID waits
// normally instead of replaying a stale queue position.
func (e *Engine) WaitGrantWithOp(opID, ticket string, deadline time.Time) (GrantResult, *WireError, bool) {
	if err := cleanOpID(opID); err != nil {
		return GrantResult{}, &WireError{Code: ErrInvalidRequest, Reason: "bad op id"}, false
	}
	fp := opFingerprintWait(ticket)
	e.mu.Lock()
	if rec, werr := e.matchOpLocked(OpWaitGrant, opID, fp); werr != nil {
		e.mu.Unlock()
		return GrantResult{}, werr, false
	} else if rec != nil {
		// State-aware replay like Acquire: a recorded grant is only
		// valid while its reservation still holds capacity. A
		// since-released grant replays as terminal, never as a live
		// permit a client could dispatch against.
		g := e.resolveOpWaitLocked(rec)
		e.mu.Unlock()
		return g, nil, true
	}
	// Reserve before blocking: a saturated journal refuses the wait
	// fail-closed instead of holding a connection slot for an
	// unreconcilable outcome.
	if rerr := e.reserveOpSlotLocked(opID, opKindSettlement); rerr != nil {
		e.mu.Unlock()
		if w, ok := rerr.(*WireError); ok {
			return GrantResult{}, w, false
		}
		return GrantResult{}, &WireError{Code: ErrAuthorityUnavailable, Reason: "op journal unavailable"}, false
	}
	opc := &opCommit{OpID: opID, Op: OpWaitGrant, Fingerprint: fp}
	e.mu.Unlock()
	g := e.WaitGrant(ticket, deadline)
	rec := &opRecord{Op: OpWaitGrant, Fingerprint: fp, Grant: g}
	switch g.Decision {
	case GrantGranted:
		rec.Status, rec.ReservationID, rec.Epoch = OpStatusGranted, g.ReservationID, g.Epoch
		if !g.LeaseDeadline.IsZero() {
			rec.LeaseDeadlineUnixNano = g.LeaseDeadline.UnixNano()
		}
	case GrantCancelled, GrantExpired:
		rec.Status = OpStatusSettled
	default:
		rec.Status = OpStatusNotCommitted
	}
	// The promotion (if any) belongs to the ticket lifecycle and was
	// committed under its own record; the hold op is journaled here as
	// a standalone record. A crash between the two is benign: the
	// retry re-waits the ticket and converges without minting new
	// capacity.
	opRec := LedgerRecord{Kind: LedgerKindOp}
	e.mu.Lock()
	e.stampOpLocked(&opRec, opc, rec.Status)
	opRec.OpCode, opRec.OpReason = rec.Code, rec.Reason
	opRec.OpGrantDecision = string(g.Decision)
	opRec.OpReason = g.Reason
	opRec.ReservationID, opRec.Epoch = rec.ReservationID, rec.Epoch
	opRec.QueueToken = ticket
	opRec.OpLeaseDeadlineUnixNano = rec.LeaseDeadlineUnixNano
	if werr := e.walLocked(opRec); werr != nil {
		e.mu.Unlock()
		return GrantResult{}, &WireError{Code: ErrAuthorityUnavailable, Reason: "durability unavailable"}, false
	}
	// A wait poll that observed a TERMINAL ticket (cancelled or
	// expired) holds nothing new: the ticket's own tombstone is the
	// authority, so the poll is a redundant terminal operation and must
	// not consume journal capacity. A poll that observed a GRANT names a
	// reservation the caller may hold, so that record IS retained. A
	// poll that is still PENDING is journaled: replaying the identical
	// operation ID must return the recorded observation instead of
	// re-waiting.
	if rec.Status == OpStatusSettled && rec.ReservationID == "" {
		e.mu.Unlock()
		return g, nil, false
	}
	stored, ok := e.storeOpLocked(opID, rec, opKindSettlement)
	e.mu.Unlock()
	if !ok {
		// Slot lost across the unlock gap; the verdict is still
		// honest — a same-op retry re-derives it safely.
		return g, nil, false
	}
	if stored != rec {
		return stored.Grant, nil, true
	}
	return g, nil, false
}

// resolveOpWaitLocked replays a recorded WaitGrant op against CURRENT
// authority state (caller holds Engine.mu). A recorded grant whose
// reservation is still live replays verbatim; a since-released or
// fenced grant replays as a terminal cancelled verdict. A recorded
// pending poll replays as pending only while its ticket is still
// queued, else resolves terminal. Recorded terminal verdicts replay

// resolveOpWaitLocked replays a recorded WaitGrant op against CURRENT
// authority state (caller holds Engine.mu). A recorded grant whose
// reservation is still live replays verbatim; a since-released or
// fenced grant replays as a terminal cancelled verdict. A recorded
// pending poll replays as pending only while its ticket is still
// queued, else resolves terminal. Recorded terminal verdicts replay
// verbatim.
func (e *Engine) resolveOpWaitLocked(rec *opRecord) GrantResult {
	if rec.Grant.Decision == GrantGranted && rec.ReservationID != "" {
		if rsv, ok := e.reservations[rec.ReservationID]; ok && !rsv.Released && !rsv.Fenced {
			return rec.Grant
		}
		out := rec.Grant
		out.Decision = GrantCancelled
		out.Reason = "duplicate: attempt already settled"
		return out
	}
	if rec.Grant.Decision == GrantPending && rec.Grant.Ticket.Token != "" {
		if _, ok := e.tickets[rec.Grant.Ticket.Token]; ok {
			return rec.Grant
		}
		out := rec.Grant
		out.Decision = GrantCancelled
		out.Reason = "duplicate: attempt already cancelled"
		return out
	}
	return rec.Grant
}

// PreparePolicyWithOp validates one policy snapshot under a stable op ID.
// Validation is pure, so a replay returns the identical fingerprint and
// violation list; a valid snapshot records settled (nothing further to
// do), a rejected one records not_committed (safe to correct and retry

// PreparePolicyWithOp validates one policy snapshot under a stable op ID.
// Validation is pure, so a replay returns the identical fingerprint and
// violation list; a valid snapshot records settled (nothing further to
// do), a rejected one records not_committed (safe to correct and retry
// under a fresh op ID).
func (e *Engine) PreparePolicyWithOp(opID string, p PolicySnapshot) (string, []string, *WireError, bool) {
	if err := cleanOpID(opID); err != nil {
		return "", nil, &WireError{Code: ErrInvalidRequest, Reason: "bad op id"}, false
	}
	fp := opFingerprintPrepare(p)
	e.mu.Lock()
	if rec, werr := e.matchOpLocked(OpPreparePolicy, opID, fp); werr != nil {
		e.mu.Unlock()
		return "", nil, werr, false
	} else if rec != nil {
		out := *rec
		e.mu.Unlock()
		return out.PrepareFP, out.Violations, opErrToWire(out.Code, out.Reason), true
	}
	rev := e.policyRevision
	e.mu.Unlock()
	outFP, violations, werr := e.PreparePolicy(p)
	rec := &opRecord{Op: OpPreparePolicy, Fingerprint: fp, PrepareFP: outFP, Violations: violations, PolicyRevision: rev, PolicyFP: outFP}
	if werr == nil {
		rec.Status = OpStatusSettled
	} else {
		rec.Status, rec.Code, rec.Reason = OpStatusNotCommitted, werr.Code, werr.Reason
	}
	// Validation is pure (no transition): the outcome is journaled as
	// a standalone op record.
	opRec := LedgerRecord{Kind: LedgerKindOp}
	e.mu.Lock()
	if rerr := e.reserveOpSlotLocked(opID, opKindNewWork); rerr != nil {
		e.mu.Unlock()
		if w2, ok := rerr.(*WireError); ok {
			return "", nil, w2, false
		}
		return "", nil, &WireError{Code: ErrAuthorityUnavailable, Reason: "op journal unavailable"}, false
	}
	opc := &opCommit{OpID: opID, Op: OpPreparePolicy, Fingerprint: fp}
	e.stampOpLocked(&opRec, opc, rec.Status)
	opRec.OpCode, opRec.OpReason = rec.Code, rec.Reason
	opRec.OpPolicyRevision, opRec.OpPolicyFP = rev, outFP
	opRec.OpViolations = violations
	if werr2 := e.walLocked(opRec); werr2 != nil {
		e.mu.Unlock()
		return "", nil, &WireError{Code: ErrAuthorityUnavailable, Reason: "durability unavailable"}, false
	}
	stored, ok := e.storeOpLocked(opID, rec, opKindNewWork)
	e.mu.Unlock()
	if !ok {
		return outFP, violations, werr, false
	}
	if stored != rec {
		out := *stored
		return out.PrepareFP, out.Violations, opErrToWire(out.Code, out.Reason), true
	}
	return outFP, violations, werr, false
}

// ActivatePolicyWithOp installs one policy snapshot under a stable op ID
// with the same compare-and-swap on the expected revision. This is the
// case that cannot retry without dedupe: a replayed activation returns
// the recorded install instead of a spurious STALE_GENERATION conflict

// ActivatePolicyWithOp installs one policy snapshot under a stable op ID
// with the same compare-and-swap on the expected revision. This is the
// case that cannot retry without dedupe: a replayed activation returns
// the recorded install instead of a spurious STALE_GENERATION conflict
// from the revision the first execution already advanced.
func (e *Engine) ActivatePolicyWithOp(opID string, expectedRevision uint64, p PolicySnapshot) (PolicyResult, *WireError, bool) {
	if err := cleanOpID(opID); err != nil {
		return PolicyResult{}, &WireError{Code: ErrInvalidRequest, Reason: "bad op id"}, false
	}
	fp := opFingerprintActivate(expectedRevision, p)
	e.mu.Lock()
	defer e.mu.Unlock()
	if rec, werr := e.matchOpLocked(OpActivatePolicy, opID, fp); werr != nil {
		return PolicyResult{}, werr, false
	} else if rec != nil {
		return rec.Activate, opErrToWire(rec.Code, rec.Reason), true
	}
	if rerr := e.reserveOpSlotLocked(opID, opKindNewWork); rerr != nil {
		if w, ok := rerr.(*WireError); ok {
			return PolicyResult{}, w, false
		}
		return PolicyResult{}, &WireError{Code: ErrAuthorityUnavailable, Reason: "op journal unavailable"}, false
	}
	opc := &opCommit{OpID: opID, Op: OpActivatePolicy, Fingerprint: fp}
	res, werr := e.activatePolicyLocked(expectedRevision, p, opc)
	rec := &opRecord{Op: OpActivatePolicy, Fingerprint: fp, Activate: res}
	if werr == nil {
		// Committed install: the op rides the policy record's own
		// fsync (stamped inside activatePolicyLocked).
		rec.Status, rec.PolicyRevision, rec.PolicyFP, rec.Dropped =
			OpStatusSettled, res.Revision, res.Fingerprint, res.Dropped
	} else {
		// No install committed (stale revision, invalid snapshot, or
		// durability failure): journal the rejection standalone.
		rec.Status, rec.Code, rec.Reason = OpStatusNotCommitted, werr.Code, werr.Reason
		if len(res.Violations) > 0 {
			rec.Violations = res.Violations
		}
		opRec := LedgerRecord{Kind: LedgerKindOp}
		e.stampOpLocked(&opRec, opc, OpStatusNotCommitted)
		opRec.OpCode, opRec.OpReason = rec.Code, rec.Reason
		opRec.OpViolations = res.Violations
		if werr2 := e.walLocked(opRec); werr2 != nil {
			return PolicyResult{}, &WireError{Code: ErrAuthorityUnavailable, Reason: "durability unavailable"}, false
		}
	}
	stored, ok := e.storeOpLocked(opID, rec, opKindNewWork)
	if !ok {
		return res, werr, false
	}
	if stored != rec {
		return stored.Activate, opErrToWire(stored.Code, stored.Reason), true
	}
	return res, werr, false
}
