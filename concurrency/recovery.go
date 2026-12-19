// Package concurrency — restart recovery (GO-DISC-04).
//
// Restart recovery is fail-closed with authoritative worker
// reconciliation:
//
//  1. Restore adopts a snapshot WITHOUT rewriting per-reservation
//     granting epochs: a restored reservation keeps the epoch its valid
//     owner holds, so the owner is never blocked by a recovery rewrite.
//     RuntimeGeneration tags are opaque and preserved verbatim; no request
//     tag is ever compared to the authority epoch.
//  2. Any restored live reservation (active or uncertain) raises the
//     recovery gate: new grants are refused with RECOVERY_PENDING until
//     an authoritative worker reconciles. Idempotent replays of live
//     reservations and releases/renews by valid owners still succeed
//     while the gate is raised.
//  3. Reconcile takes the worker's authoritative live set, records it,
//     and lowers the gate. It NEVER auto-releases: permits the worker
//     does not confirm stay held (conservative accounting) until their
//     owners settle them explicitly.
//  4. Only an explicit RecoverAuthority (new epoch) fences old
//     reservations. Fenced stale-epoch releases return the typed
//     STALE_EPOCH conflict; capacity is untouched, never silently
//     dropped.
package concurrency

import (
	"encoding/binary"
	"encoding/json"
	"fmt"
	"hash/crc32"
	"os"
	"time"
)

// ---------------------------------------------------------------------------
// Write-ahead ledger.
//
// Durability contract: every acknowledged state transition is appended to
// the ledger file and fsync'd BEFORE the engine reports it committed. A
// SIGKILL therefore loses at most the in-flight (unacknowledged) call; the
// next start replays the fsync'd prefix and holds every outstanding
// liability, so a restarted engine can never over-admit.
//
// Framing is [4-byte big-endian length][JSON payload][4-byte CRC32-IEEE of
// the payload], with one fsync per Append. There is exactly one state
// boundary (Engine.mu) and no background scheduler: commits append while
// holding the engine lock, and replay is a start-up-only sequential scan.
//
// Tail discipline is conservative:
//   - a trailing incomplete frame (short payload/CRC) was never fsync'd
//     whole and therefore never acknowledged: it is truncated and the
//     prefix replays. Any fully written record replays, including one whose
//     acknowledgement never reached its caller (the caller retries; the
//     replayed liability makes the retry idempotent or capacity-checked).
//   - a complete frame with a bad checksum is NEVER truncated: it may be
//     acknowledged history. Replay refuses to start (hard error) rather
//     than risk discarding liability.
//
// Deliberately NOT logged (re-derived or fail-closed on replay):
//   - Reconcile (gate lowering): a restart must re-reconcile with a live
//     worker; replaying the old verdict would lower the gate without fresh
//     confirmation. The gate re-raises whenever live state replays.
//   - expiry sweeps, policy/queue drops, tombstone eviction, drain state:
//     deterministic from deadlines and replayed policy records (sweep runs
//     at the end of replay); the operator re-asserts drain after restart.
//   - PreviewAcquire and observability reads: they mutate no liability.
// ---------------------------------------------------------------------------

// Ledger record kinds: one per durable transition class.
const (
	LedgerKindGenesis   = "genesis"    // engine birth: instance, epoch, full policy image
	LedgerKindBaseline  = "baseline"   // snapshot-migration base: full snapshot + fencing epoch
	LedgerKindAdmit     = "admit"      // direct admission grant
	LedgerKindPromote   = "promote"    // queued ticket promoted to a live reservation
	LedgerKindEnqueue   = "enqueue"    // queued admission (grant pending, slot reserved in queue)
	LedgerKindRelease   = "release"    // settlement: reservation released with an outcome
	LedgerKindCancel    = "cancel"     // queue ticket cancelled or expired (terminal tombstone)
	LedgerKindPolicy    = "policy"     // policy activation: full snapshot image + new revision
	LedgerKindAuthority = "authority"  // authority recovery: new epoch (fences old reservations)
	LedgerKindRenew     = "renew"      // lease extension (deadline moves, liability unchanged)
	LedgerKindGen       = "generation" // legacy combined fence: new epoch + new policy revision
	LedgerKindOp        = "op"         // standalone op outcome with no physical transition of its own
)

// The MEASURED limits on a durable ledger.
//
// The reconstructed INDEX is already bounded (see the op-journal bound
// below). These bounds cover the two dimensions the index bound does
// not: the BYTES on disk and the TIME the replay takes.
//
// A ledger that grows without bound would make every restart slower
// and eventually exhaust the disk. A replay that takes unbounded time
// would hold the authority's startup open. Both are MEASURED limits
// with explicit refusals: the daemon refuses to start and says why,
// rather than silently truncating history or replaying forever.
const (
	// maxLedgerBytes bounds the durable ledger's size on disk.
	//
	// The bound is generous enough for a long-running deployment and
	// small enough that a runaway ledger cannot exhaust the disk the
	// durable state directory lives on (the host in this deployment
	// reports its filesystem at 100% usage).
	maxLedgerBytes = 512 << 20 // 512 MiB
	// maxLedgerReplayDuration bounds how long a replay may take.
	//
	// The check is coarse (evaluated per decoded frame), so it bounds
	// the replay to a small multiple of the limit rather than exactly
	// to it.
	maxLedgerReplayDuration = 30 * time.Second
)

// maxLedgerRecordBytes caps one decoded frame so a torn length header
// cannot drive a huge allocation. Larger than any baseline snapshot the
// sidecar can produce; exceeded only by corruption (hard error).
const maxLedgerRecordBytes = 64 << 20

// LedgerRecord is one durable transition. Only the fields for its Kind are
// populated. Epoch/Revision semantics match the engine: Epoch is the
// authority epoch, Revision the policy revision.
type LedgerRecord struct {
	Seq        uint64 `json:"seq"`
	Kind       string `json:"kind"`
	InstanceID string `json:"instance_id,omitempty"`
	Epoch      uint64 `json:"epoch,omitempty"`
	Revision   uint64 `json:"revision,omitempty"`
	NewEpoch   uint64 `json:"new_epoch,omitempty"`

	ReservationID string           `json:"reservation_id,omitempty"`
	Identity      *RequestIdentity `json:"identity,omitempty"`

	AcquiredAtUnixNano    int64  `json:"acquired_at_unix_nano,omitempty"`
	LeaseDeadlineUnixNano int64  `json:"lease_deadline_unix_nano,omitempty"`
	EnqueuedAtUnixNano    int64  `json:"enqueued_at_unix_nano,omitempty"`
	LeaseTTLNs            int64  `json:"lease_ttl_nanos,omitempty"`
	NewDeadlineUnixNano   int64  `json:"new_deadline_unix_nano,omitempty"`
	Outcome               string `json:"outcome,omitempty"`

	QueueToken       string          `json:"queue_token,omitempty"`
	QueueTokens      []string        `json:"queue_tokens,omitempty"`
	LogicalRequestID string          `json:"logical_request_id,omitempty"`
	CancelStatus     string          `json:"cancel_status,omitempty"`
	CancelReason     string          `json:"cancel_reason,omitempty"`
	Policy           *PolicySnapshot `json:"policy,omitempty"`
	Fingerprint      string          `json:"fingerprint,omitempty"`
	Snapshot         *Snapshot       `json:"snapshot,omitempty"`
	// Operation durability: every state-changing RPC executes under a
	// stable client op ID. The op identity and its recoverable result
	// ride ON the physical transition's own record (same frame, same
	// fsync), so a crash can never separate a committed transition
	// from the operation evidence required to answer its retry. Ops
	// with no physical transition of their own (pure validations,
	// rejections, WaitGrant verdicts whose promotion belongs to the
	// ticket lifecycle) use Kind LedgerKindOp.
	OpID                    string   `json:"op_id,omitempty"`
	OpType                  string   `json:"op_type,omitempty"`
	OpFingerprint           string   `json:"op_fingerprint,omitempty"`
	OpStatus                string   `json:"op_status,omitempty"`
	OpCode                  string   `json:"op_code,omitempty"`
	OpReason                string   `json:"op_reason,omitempty"`
	OpRemoved               int      `json:"op_removed,omitempty"`
	OpDropped               int      `json:"op_dropped,omitempty"`
	OpQueuePosition         int      `json:"op_queue_position,omitempty"`
	OpLeaseDeadlineUnixNano int64    `json:"op_lease_deadline_unix_nano,omitempty"`
	OpPolicyRevision        uint64   `json:"op_policy_revision,omitempty"`
	OpPolicyFP              string   `json:"op_policy_fp,omitempty"`
	OpGrantDecision         string   `json:"op_grant_decision,omitempty"`
	OpViolations            []string `json:"op_violations,omitempty"`
	OpStoredAtUnixNano      int64    `json:"op_stored_at_unix_nano,omitempty"`
}

// AttachLedger binds a (must-be-empty) ledger to the engine and writes the
// genesis record: the engine's instance identity, epoch, and full policy
// image. Every later commit appends under the engine lock before it is
// reported committed.
func (e *Engine) AttachLedger(l *Ledger) error {
	if l == nil {
		return fmt.Errorf("ledger: nil ledger")
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.ledger != nil {
		return fmt.Errorf("ledger: already attached")
	}
	if !l.Empty() {
		return fmt.Errorf("ledger: non-empty; replay with RecoverFromLedger")
	}
	snap := snapshotFromConfig(e.cfg)
	gen := LedgerRecord{
		Kind: LedgerKindGenesis, InstanceID: e.instanceID, Epoch: e.epoch,
		Revision: e.policyRevision, Policy: &snap, Fingerprint: e.policyFingerprint,
	}
	e.ledger = l
	if err := l.Append(gen); err != nil {
		e.ledger = nil
		return err
	}
	return nil
}

// Ledger returns the attached durability log, or nil when running without
// one (all existing in-memory behavior is preserved).
func (e *Engine) Ledger() *Ledger {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.ledger
}

// AppendBaseline records a snapshot-restored base into an attached ledger
// (snapshot-migration path): a later restart replays this instead of
// running fresh. newEpoch must exceed the snapshot's epoch, as in Restore.
func (e *Engine) AppendBaseline(snap Snapshot, newEpoch uint64) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.ledger == nil {
		return fmt.Errorf("ledger: not attached")
	}
	snapEpoch := snap.Epoch
	if snap.AuthorityEpoch > snapEpoch {
		snapEpoch = snap.AuthorityEpoch
	}
	if newEpoch <= snapEpoch {
		return fmt.Errorf("ledger: baseline epoch must exceed snapshot epoch")
	}
	return e.walLocked(LedgerRecord{Kind: LedgerKindBaseline, Snapshot: &snap, NewEpoch: newEpoch})
}

// walLocked appends one record and fsyncs while holding the engine lock —
// the single atomic state boundary. Callers log BEFORE mutating in-memory
// state: a failed append mutates nothing, and a crash between fsync and
// the in-memory apply still replays (the caller never got an ack, so it
// retries against the replayed liability). A nil ledger is a no-op so
// ledger-free engines behave exactly as before. On failure the fail-closed
// recovery gate rises and the caller must unwind or reject.
func (e *Engine) walLocked(rec LedgerRecord) error {
	l := e.ledger
	if l == nil {
		return nil
	}
	if err := l.Append(rec); err != nil {
		e.recoveryPending = true
		return err
	}
	return nil
}

// Record builders: pure constructors, one per commit point.

func admitLedgerRecord(rsv *reservation) LedgerRecord {
	id := rsv.Identity
	return LedgerRecord{
		Kind: LedgerKindAdmit, ReservationID: rsv.ID, Epoch: rsv.Epoch,
		Revision: rsv.PolicyRevision, Identity: &id,
		AcquiredAtUnixNano: rsv.AcquiredAt.UnixNano(), LeaseDeadlineUnixNano: rsv.LeaseDeadline.UnixNano(),
	}
}

func promoteLedgerRecord(rsv *reservation) LedgerRecord {
	rec := admitLedgerRecord(rsv)
	rec.Kind = LedgerKindPromote
	rec.QueueToken = rsv.Ticket
	return rec
}

func enqueueLedgerRecord(ent *queuedEntry) LedgerRecord {
	id := ent.Identity
	return LedgerRecord{
		Kind: LedgerKindEnqueue, QueueToken: ent.Token, Identity: &id,
		EnqueuedAtUnixNano: ent.EnqueuedAt.UnixNano(), LeaseTTLNs: int64(ent.LeaseTTL),
	}
}

func releaseLedgerRecord(reservationID string, epoch uint64, outcome string) LedgerRecord {
	return LedgerRecord{Kind: LedgerKindRelease, ReservationID: reservationID, Epoch: epoch, Outcome: outcome}
}

func cancelLedgerRecord(tokens []string, logicalID, status, reason string) LedgerRecord {
	return LedgerRecord{
		Kind: LedgerKindCancel, QueueTokens: tokens, LogicalRequestID: logicalID,
		CancelStatus: status, CancelReason: reason,
	}
}

func policyLedgerRecord(revision uint64, p PolicySnapshot, fingerprint string) LedgerRecord {
	cp := p
	return LedgerRecord{Kind: LedgerKindPolicy, Revision: revision, Policy: &cp, Fingerprint: fingerprint}
}

func authorityLedgerRecord(instanceID string, epoch uint64) LedgerRecord {
	return LedgerRecord{Kind: LedgerKindAuthority, InstanceID: instanceID, Epoch: epoch}
}

func generationLedgerRecord(epoch, revision uint64) LedgerRecord {
	return LedgerRecord{Kind: LedgerKindGen, Epoch: epoch, Revision: revision}
}

func renewLedgerRecord(reservationID string, epoch uint64, dl time.Time) LedgerRecord {
	return LedgerRecord{Kind: LedgerKindRenew, ReservationID: reservationID, Epoch: epoch, NewDeadlineUnixNano: dl.UnixNano()}
}

// LedgerReplayReport describes one ledger recovery.
type LedgerReplayReport struct {
	Records         int    `json:"records"`
	OpRecords       int    `json:"op_records"`
	Discarded       int    `json:"discarded"`
	Active          int    `json:"active"`
	Uncertain       int    `json:"uncertain"`
	Requeued        int    `json:"requeued"`
	Dropped         int    `json:"dropped"`
	Epoch           uint64 `json:"epoch"`
	InstanceID      string `json:"instance_id"`
	RecoveryPending bool   `json:"recovery_pending"`
}

// RecoverFromLedger replays a ledger file after restart: every fsync'd
// record is re-applied in order, the engine is fenced to a new epoch with
// a fresh instance identity, and the fail-closed gate rises whenever live
// liability replays. The ledger stays attached for further appends (plus
// one fsync'd fence record), so the next restart fences again. A missing
// file returns the open error (caller treats IsNotExist as a fresh start);
// an empty file is an error (attach to a fresh engine instead).
func RecoverFromLedger(path string, cfg Config, now func() time.Time) (*Engine, LedgerReplayReport, error) {
	var rep LedgerReplayReport
	if now == nil {
		now = time.Now
	}
	f, err := os.OpenFile(path, os.O_RDWR, 0o600)
	if err != nil {
		return nil, rep, err
	}
	ok := false
	defer func() {
		if !ok {
			_ = f.Close()
		}
	}()
	st, err := f.Stat()
	if err != nil {
		return nil, rep, err
	}
	if st.Size() == 0 {
		return nil, rep, fmt.Errorf("ledger: empty file %q", path)
	}
	// The MEASURED size bound: a ledger that grew past the bound is
	// refused explicitly. Truncating it would discard acknowledged
	// liability history.
	if st.Size() > maxLedgerBytes {
		return nil, rep, fmt.Errorf(
			"ledger: %q is %d bytes, above the %d byte bound; compact or checkpoint the ledger before restarting",
			path, st.Size(), int64(maxLedgerBytes))
	}
	e := NewEngine(cfg, now)
	e.mu.Lock()
	defer e.mu.Unlock()
	t := now()
	off := int64(0)
	size := st.Size()
	// The MEASURED replay-time bound. The check is evaluated per
	// decoded frame, so the replay is bounded to a small multiple of
	// the limit.
	replayStart := time.Now()
	for off < size {
		if time.Since(replayStart) > maxLedgerReplayDuration {
			return nil, rep, fmt.Errorf(
				"ledger: replay of %q exceeded the %s time bound at offset %d; compact or checkpoint the ledger before restarting",
				path, maxLedgerReplayDuration, off)
		}
		var hdr [4]byte
		n, rerr := f.ReadAt(hdr[:], off)
		if rerr != nil || n != 4 {
			// Trailing incomplete header: never fsync'd whole, never
			// acknowledged. Truncate and replay the prefix.
			if terr := f.Truncate(off); terr != nil {
				return nil, rep, terr
			}
			if serr := f.Sync(); serr != nil {
				return nil, rep, serr
			}
			size = off
			rep.Discarded++
			break
		}
		length := binary.BigEndian.Uint32(hdr[:])
		if length == 0 || length > maxLedgerRecordBytes {
			return nil, rep, fmt.Errorf("ledger: corrupt length %d at offset %d", length, off)
		}
		buf := make([]byte, int64(length)+4)
		m, rerr := f.ReadAt(buf, off+4)
		if rerr != nil || int64(m) != int64(length)+4 {
			// Trailing incomplete payload/CRC: torn tail, truncate.
			if terr := f.Truncate(off); terr != nil {
				return nil, rep, terr
			}
			if serr := f.Sync(); serr != nil {
				return nil, rep, serr
			}
			size = off
			rep.Discarded++
			break
		}
		payload, want := buf[:length], binary.BigEndian.Uint32(buf[length:])
		if crc32.ChecksumIEEE(payload) != want {
			// Complete frame, bad checksum: may be acknowledged
			// history — never silently discard. Refuse to start.
			return nil, rep, fmt.Errorf("ledger: checksum mismatch at offset %d", off)
		}
		var rec LedgerRecord
		if uerr := json.Unmarshal(payload, &rec); uerr != nil {
			return nil, rep, fmt.Errorf("ledger: bad record at offset %d: %v", off, uerr)
		}
		if aerr := e.applyLedgerLocked(&rec, t); aerr != nil {
			return nil, rep, aerr
		}
		rep.Records++
		off += 4 + int64(length) + 4
	}
	// Deterministic closeout, mirroring live closeout: expire
	// deadline-passed queue entries, mark expired leases uncertain (they
	// still hold their slot), and tally live liability.
	e.sweepLocked(t)
	// Replay-time compaction: the index must obey the same bound live
	// execution does. Compaction is lifecycle-aware — only terminal
	// records older than the replay window whose capacity is provably
	// released are dropped.
	e.compactOpLocked()
	// Explicit failure when the RETAINED LIVE evidence alone exceeds
	// the memory bound: the authority must not start while holding
	// more live evidence than it can represent, and it must never
	// silently discard that evidence to make room.
	if liveEvidence := e.liveOpEvidenceLocked(); liveEvidence > maxOpRecords+maxOpSettlementReserve {
		return nil, rep, fmt.Errorf(
			"ledger: retained live operation evidence %d exceeds the journal bound %d; reconcile the outstanding liabilities before restarting",
			liveEvidence, maxOpRecords+maxOpSettlementReserve)
	}
	// The TOTAL reconstructed index must also respect the memory bound.
	//
	// liveOpEvidenceLocked counts only the entries that back live or
	// uncertain capacity. A ledger holding more than the ceiling of
	// RECENT terminal operation records (and no live reservations at
	// all) would otherwise rebuild a larger-than-intended journal:
	// compaction cannot drop recent terminal records, so the bound
	// would be silently exceeded.
	//
	// Two outcomes are acceptable, and exactly one is chosen here:
	//   - The RECENT-TERMINAL records are bounded by a defined safe
	//     retention policy, so the reconstructed index stays within the
	//     documented memory limit; or
	//   - Startup refuses explicitly with a recovery error.
	//
	// This implementation refuses: a ledger whose reconstructed index
	// exceeds the hard ceiling is not a ledger this authority can
	// serve within its documented memory limit. Silently truncating
	// would lose the reconcile evidence a client needs to learn
	// whether its operation committed.
	if total := len(e.opLog); total > maxOpRecords+maxOpSettlementReserve {
		return nil, rep, fmt.Errorf(
			"ledger: reconstructed operation index %d exceeds the journal bound %d; the ledger holds more recent terminal operation evidence than the authority can represent; compact or checkpoint the ledger before restarting",
			total, maxOpRecords+maxOpSettlementReserve)
	}
	for _, rsv := range e.reservations {
		if !rsv.Released && !rsv.Fenced && rsv.LeaseExpiredAt.IsZero() && t.After(rsv.LeaseDeadline) {
			rsv.LeaseExpiredAt = t
		}
	}
	live, expired := 0, 0
	for _, rsv := range e.reservations {
		if rsv.Released || rsv.Fenced {
			continue
		}
		if t.After(rsv.LeaseDeadline) || !rsv.LeaseExpiredAt.IsZero() {
			expired++
		} else {
			live++
		}
	}
	rep.Active, rep.Uncertain = live, expired
	for _, q := range e.queues {
		rep.Requeued += len(q)
	}
	for _, rsv := range e.reservations {
		if rsv.Fenced && !rsv.Released {
			rep.Dropped++
		}
	}
	// Fence the replayed history: a new epoch with a fresh instance, so
	// the replaced (crashed) process can never hand out the same stamps
	// again. The fence record is fsync'd before serving.
	newEpoch := e.epoch + 1
	newInstance := freshInstanceID(now)
	e.epoch = newEpoch
	e.instanceID = newInstance
	if rep.Active+rep.Uncertain > 0 {
		e.recoveryPending = true
	}
	l := &Ledger{f: f, path: path, size: size}
	e.ledger = l
	if ferr := l.Append(authorityLedgerRecord(newInstance, newEpoch)); ferr != nil {
		e.ledger = nil
		return nil, rep, ferr
	}
	ok = true
	rep.Epoch = newEpoch
	rep.InstanceID = newInstance
	rep.OpRecords = len(e.opLog)
	rep.RecoveryPending = e.recoveryPending
	return e, rep, nil
}
