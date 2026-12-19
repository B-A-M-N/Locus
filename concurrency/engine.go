package concurrency

import (
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

// Config tunes the authority. Zero-valued per-scope caps mean "untracked"
// for that dimension, except GatewayCapacity which must be positive.
type Config struct {
	GatewayCapacity int
	// AuthorityInstanceID names this authority process lifetime. Empty
	// means "generate one at construction". A restarted authority is a
	// new instance; the authority epoch fences the replaced one.
	AuthorityInstanceID string
	// ForegroundReserve slots are kept free for foreground traffic. A
	// background acquisition is admitted only if active_after <=
	// capacity - foreground_reserve, enforced atomically inside the
	// acquisition lock. Mirrors HeadroomPermit semantics; there are no
	// synthetic foreground tickets anywhere in this package.
	ForegroundReserve int
	// MaxConcurrentBackground bounds background reservations independently
	// of the gateway-wide foreground reserve. Zero means unbounded.
	MaxConcurrentBackground int
	// Per-scope concurrency ceilings (0 = untracked for that scope).
	// Keys are composite scope identities (GO-DISC-02): an account cap
	// binds one upstream account behind one provider, a model cap binds
	// one model behind one account behind one provider, and a credential
	// cap binds one opaque credential bucket. Identical names under
	// different providers never share a limit.
	ProviderCaps       map[string]int
	AccountCaps        map[AccountScope]int
	ModelCaps          map[ModelScope]int
	CredentialCaps     map[CredentialScope]int
	TargetCaps         map[string]int
	ClientCaps         map[string]int
	DefaultProviderCap int
	// Default scope ceilings mirror the gateway's configured
	// per-client / per-credential / per-model defaults. An explicit
	// scoped entry always wins; a positive default applies where no
	// entry exists; 0 disables the default (untracked scope).
	DefaultModelCap      int
	DefaultCredentialCap int
	DefaultClientCap     int

	MaxQueueDepth       int // per-provider bounded queue; 0 = default 64
	PerClientQueueLimit int // max queued entries per client per provider; 0 = default 8
	// MaxQueuedTotal is the global queued-request ceiling across all
	// provider partitions; 0 = default 1024. Acquisitions that would
	// exceed it are rejected QUEUE_FULL even when their own partition
	// has room, so one provider's backlog cannot grow the authority's
	// queued set without bound.
	MaxQueuedTotal int
	// MaxPartitions bounds the number of distinct provider queue
	// partitions; 0 = default 64. A first-time provider whose partition
	// would exceed the bound is rejected QUEUE_FULL.
	MaxPartitions int
	// AgingStep is the queue-time quantum for priority aging: every full
	// step of waiting lowers an entry's effective priority by one (floor
	// 0), so a long-waiting background entry eventually outranks a fresh
	// foreground one (no strict-foreground-forever). 0 = default 30s.
	AgingStep time.Duration
	// TombstoneTTL bounds terminal grant memory: cancelled/expired
	// tickets and settled grants are retained for deterministic late
	// WaitGrant replay, then evicted. 0 = default 5m.
	TombstoneTTL  time.Duration
	RetryPercent  float64 // concurrent retries cap per scope, % of scope actives; 0 = default 20
	RetryMinFloor int     // never below this; 0 = default 3

	// AllowedClockSkew bounds how far a client deadline may lie in the
	// future before it is rejected as invalid (DoS guard on queue slots).
	MaxDeadlineAhead time.Duration // 0 = default 10m
}

func (c *Config) withDefaults() Config {
	out := *c
	if out.MaxQueueDepth <= 0 {
		out.MaxQueueDepth = 64
	}
	if out.PerClientQueueLimit <= 0 {
		out.PerClientQueueLimit = 8
	}
	if out.RetryPercent <= 0 {
		out.RetryPercent = 20
	}
	if out.RetryMinFloor <= 0 {
		out.RetryMinFloor = 3
	}
	if out.MaxDeadlineAhead <= 0 {
		out.MaxDeadlineAhead = 10 * time.Minute
	}
	if out.MaxQueuedTotal <= 0 {
		out.MaxQueuedTotal = 1024
	}
	if out.MaxPartitions <= 0 {
		out.MaxPartitions = 64
	}
	if out.AgingStep <= 0 {
		out.AgingStep = 30 * time.Second
	}
	if out.TombstoneTTL <= 0 {
		out.TombstoneTTL = 5 * time.Minute
	}
	return out
}

type reservation struct {
	ID string
	// Epoch is the authority_epoch at grant time. It is immutable: a
	// restored reservation keeps the epoch its valid owner holds, so the
	// owner is never blocked by a recovery rewrite.
	Epoch uint64
	// PolicyRevision is the installed policy revision at grant time.
	PolicyRevision uint64
	Identity       RequestIdentity
	AcquiredAt     time.Time
	LeaseDeadline  time.Time
	Released       bool
	Outcome        string
	LeaseExpiredAt time.Time // nonzero once observed past deadline; still holds capacity
	Fenced         bool      // set by authority recovery; fenced permits reject mutation with STALE_EPOCH
	FencedBy       uint64    // authority epoch that fenced this reservation
	// Ticket is the queue ticket this reservation promoted from ("" for
	// direct admissions). It links the grant record so a racing
	// CancelPending observes the promotion (ALREADY_GRANTED) and late
	// WaitGrant calls replay the grant deterministically.
	Ticket string
}

func (g *grantRecord) terminal() bool {
	return g.Status != GrantGranted || g.Settled
}

// AcquireResult is the decision for one acquisition.
type AcquireResult struct {
	Decision      string // admitted | queued | rejected
	ReservationID string
	QueueToken    string
	// Ticket is the queue-grant handle for queued decisions: the exact
	// key for WaitGrant/ClaimGrant, bound to the physical attempt
	// (logical_request_id + attempt_id + worker). Empty unless queued.
	Ticket        QueueTicket
	QueuePosition int
	Epoch         uint64 // authority epoch that granted this handle
	// PolicyRevision is the installed policy revision at grant time.
	PolicyRevision uint64
	// AuthorityInstanceID names the granting authority instance.
	AuthorityInstanceID string
	AcquiredAt          time.Time
	LeaseDeadline       time.Time
	Reason              string
	RetrySlot           bool
}

// Engine is the atomic admission authority. All state transitions happen
// under mu; acquisition checks every applicable scope in one critical
// section so reservations are all-or-nothing across the hierarchy.
type Engine struct {
	mu  sync.Mutex
	cfg Config
	now func() time.Time
	// epoch is the authority_epoch: it advances only on authority
	// recovery and fences every reservation granted before it.
	epoch uint64
	// policyRevision is the installed capacity-policy revision. It
	// advances on policy publication, which never fences reservations.
	policyRevision uint64
	// policyFingerprint is the canonical hash of the installed limits
	// snapshot. It changes only when ActivatePolicy installs a new
	// snapshot; epoch recovery and revision-only publication leave it
	// untouched.
	policyFingerprint string
	// instanceID is the authority_instance_id of this process lifetime.
	instanceID string
	// recoveryPending is the fail-closed gate set by Restore when live
	// reservations are reconstructed. While set, new grants are refused
	// with RECOVERY_PENDING until Reconcile runs. Idempotent replays of
	// live reservations and releases by valid owners still succeed.
	recoveryPending bool
	// ledger is the optional write-ahead durability log (recovery.go).
	// When set, every acknowledged transition is appended+fsync'd before
	// it is reported committed. All appends happen under mu — the single
	// atomic engine state boundary — with no background scheduler.
	ledger   *Ledger
	drain    bool
	drainMsg string

	startedAt time.Time
	seq       uint64

	gatewayActive    int
	backgroundActive int
	provActive       map[string]int
	// Account, model, and credential actives are keyed by composite
	// scope identities (GO-DISC-02): identical account/model names
	// under different providers occupy separate buckets, while routes
	// sharing one upstream account (or one credential bucket) share
	// the common limit.
	acctActive   map[AccountScope]int
	modelActive  map[ModelScope]int
	credActive   map[CredentialScope]int
	targetActive map[string]int
	clientActive map[string]int

	// Retry-attempt concurrency slots held by live retry reservations.
	// Budgets are enforced provider-scoped only (GO-DISC-02); the
	// gateway counter below is observability, never a gate.
	gatewayRetries int
	provRetries    map[string]int

	reservations map[string]*reservation
	// Idempotency: (logical_request_id, idempotency_key, attempt_id) ->
	// live reservation/queue ticket, so a retried Acquire frame returns
	// the same handle instead of double-admitting. The record stores an
	// immutable normalized request fingerprint captured at first store:
	// a replay with the same tuple but a different fingerprint is a
	// changed-identity reuse and is rejected fail-closed (never a second
	// grant). Fingerprint covers admission identity only — never the
	// opaque RuntimeGeneration tag, never the cancel deadline.
	idempotency engineIdempotency
	queues      map[string][]*queuedEntry // per-provider FIFO: no cross-provider head-of-line blocking
	// tickets indexes live queued entries by exact token: the only key
	// WaitGrant/ClaimGrant resolve (never logical-ID polling).
	tickets map[string]*queuedEntry
	// attemptTickets indexes the one live queued ticket per bound physical
	// attempt. The index has no lock or lifecycle ownership; Engine.mu does.
	attemptTickets queueAttemptIndex
	// opLog journals every state-changing RPC by its stable client-issued
	// op ID (the envelope correlation ID), so a lost response is
	// recoverable by replaying the identical op ID instead of minting
	// fresh server-side state. A replay returns the recorded verdict
	// verbatim; a reused op ID with a different operation or request
	// fingerprint is a fail-closed rejection. The journal is in-memory
	// for the life of this instance (like the ownership index): restart
	// recovery still rests on epoch fencing plus the durable
	// attempt-triple idempotency and exactly-once settlement below, and
	// eviction degrades a replay to a fresh execution, never to a second
	// grant. All access happens under mu.
	opLog map[string]*opRecord
	// opSettlementOutstanding counts admitted operations that still
	// owe a terminal settlement (a live reservation or a queued
	// ticket). Each one holds a guaranteed slot in the operation
	// journal's settlement reserve, so a saturated journal can never
	// strand a liability it admitted. New work may never consume this
	// budget: an admission that would exceed it is refused before it
	// commits.
	opSettlementOutstanding int
	// grants is the authoritative per-ticket grant state: live granted
	// reservations plus bounded terminal tombstones (cancelled/expired/
	// settled) retained until TombstoneTTL for deterministic replay.
	grants map[string]*grantRecord

	// Monotonic counters for observability only. Engine.mu protects them,
	// including when recovery rebuilds admission counters.
	metrics engineMetrics
}

// engineMetrics groups observational counters without changing the
// transition or synchronization authority: callers still hold Engine.mu.
type engineMetrics struct {
	totalAcquired int64
	totalRejected int64
	totalQueued   int64
	// totalPreviews counts PreviewAcquire votes. Previews never create
	// reservations, consume capacity, or queue — this counter is the
	// only state they touch, so admission counters stay pure.
	totalPreviews int64
}

// instanceSeq disambiguates generated authority instance IDs within a
// instanceSeq disambiguates generated authority instance IDs within a
// process. Stdlib-only; no wall-clock dependence beyond NewEngine's clock.
var instanceSeq uint64

// NewEngine builds an authority at epoch 1 (genesis) with policy revision
// NewEngine builds an authority at epoch 1 (genesis) with policy revision
// 1. Use Restore to adopt a snapshot after restart.
func NewEngine(cfg Config, now func() time.Time) *Engine {
	c := cfg.withDefaults()
	if now == nil {
		now = time.Now
	}
	instanceID := c.AuthorityInstanceID
	if instanceID == "" {
		n := atomic.AddUint64(&instanceSeq, 1)
		instanceID = fmt.Sprintf("auth-%d-%d", now().UnixNano(), n)
	}
	eng := &Engine{
		cfg:            c,
		now:            now,
		epoch:          1,
		policyRevision: 1,
		instanceID:     instanceID,
		provActive:     map[string]int{},
		acctActive:     map[AccountScope]int{},
		modelActive:    map[ModelScope]int{},
		credActive:     map[CredentialScope]int{},
		targetActive:   map[string]int{},
		clientActive:   map[string]int{},
		provRetries:    map[string]int{},
		reservations:   map[string]*reservation{},
		idempotency:    newEngineIdempotency(),
		queues:         map[string][]*queuedEntry{},
		tickets:        map[string]*queuedEntry{},
		attemptTickets: newQueueAttemptIndex(),
		opLog:          map[string]*opRecord{},
		grants:         map[string]*grantRecord{},
		startedAt:      now(),
	}
	eng.policyFingerprint = PolicyFingerprint(snapshotFromConfig(eng.cfg))
	return eng
}

func (e *Engine) Acquire(id RequestIdentity, leaseTTL time.Duration) AcquireResult {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.acquireLocked(id, leaseTTL, nil)
}

// acquireLocked is the Acquire transition. Callers hold mu. A non-nil op
// attaches the stable client operation to the commit record so the WAL
// frame and the journal entry share a single fsync.
func (e *Engine) acquireLocked(id RequestIdentity, leaseTTL time.Duration, op *opCommit) AcquireResult {
	if err := id.Validate(); err != nil {
		return AcquireResult{Decision: "rejected", Reason: ErrInvalidRequest + ": " + sanitizeReason(err.Error())}
	}
	if leaseTTL <= 0 {
		leaseTTL = DefaultLeaseTTL
	}
	if leaseTTL < MinLeaseTTL {
		leaseTTL = MinLeaseTTL
	}
	if leaseTTL > MaxLeaseTTL {
		leaseTTL = MaxLeaseTTL
	}

	now := e.now()

	// Settlement budget gate (A-1): every admitted reservation owes a
	// terminal settlement, and every settlement needs a journal slot.
	// Refuse the admission BEFORE it commits when the outstanding
	// settlement count would exceed the guaranteed reserve, so the
	// authority never admits a liability it could not later settle.
	// New work never consumes the reserve beyond this bound.
	if e.opSettlementOutstanding >= maxOpSettlementReserve {
		e.metrics.totalRejected++
		return AcquireResult{Decision: "rejected",
			Reason: ErrOpIndexFull + ": settlement reserve exhausted; reconcile liabilities before admitting more work"}
	}

	if id.DeadlineUnixNano > 0 {
		if now.UnixNano() >= id.DeadlineUnixNano {
			e.metrics.totalRejected++
			return AcquireResult{Decision: "rejected", Reason: ErrDeadlineExceeded}
		}
		if time.Unix(0, id.DeadlineUnixNano).Sub(now) > e.cfg.MaxDeadlineAhead {
			e.metrics.totalRejected++
			return AcquireResult{Decision: "rejected", Reason: ErrInvalidRequest + ": deadline too far ahead"}
		}
	}

	// Exactly-once keyed replay happens before expiry sweeping, preserving the
	// prior behavior for a replay that still owns a live reservation or ticket.
	if result, replayed := e.replayAcquireLocked(&id); replayed {
		return result
	}

	e.sweepLocked(now)

	// One live ticket per bound physical attempt: a retried Acquire frame
	// for an already-queued attempt re-acquires its ticket instead of
	// consuming a second queue slot.
	if tok, ok := e.attemptTickets.lookup(&id); ok {
		if ent, ok2 := e.tickets[tok]; ok2 {
			return AcquireResult{Decision: "queued", QueueToken: tok,
				Ticket:        ticketOf(ent),
				QueuePosition: e.queuePositionLocked(ent.Identity.ProviderID, ent),
				Epoch:         e.epoch, Reason: "duplicate-ticket"}
		}
	}

	if ok, reason := e.fitsLocked(&id); ok {
		return e.commitReservationLocked(id, now, leaseTTL, op)
	} else {
		// Queue on either physical-capacity or foreground-reserve
		// exhaustion. Reserve-bound work can become eligible when active
		// foreground work drains, and Python's canonical admission path
		// represents that wait as a bounded queue ticket.
		// Hard rejections (drain, recovery-pending, stale policy
		// generation, retry budget, invalid, deadline) fail closed
		// immediately and never occupy a queue slot.
		if reason != ErrCapacity && reason != ErrReserve {
			e.metrics.totalRejected++
			return AcquireResult{Decision: "rejected", Reason: reason}
		}
		availability := e.queueAdmissionLocked(&id, now)
		if !availability.allowed {
			e.metrics.totalRejected++
			return AcquireResult{Decision: "rejected", Reason: availability.reason}
		}
		return e.commitQueueLocked(id, now, leaseTTL, reason, op)
	}
}

// PreviewAcquire runs the same admission vote as Acquire without creating a
// reservation or queue entry. Expired queue entries are evaluated logically;
// only the observability-only preview counter changes.
func (e *Engine) PreviewAcquire(id RequestIdentity) AcquireResult {
	if err := id.Validate(); err != nil {
		e.mu.Lock()
		e.metrics.totalPreviews++
		e.mu.Unlock()
		return AcquireResult{Decision: "rejected", Reason: ErrInvalidRequest + ": " + sanitizeReason(err.Error())}
	}

	e.mu.Lock()
	defer e.mu.Unlock()
	now := e.now()
	e.metrics.totalPreviews++
	return e.previewAcquireLocked(&id, now)
}

// PublishPolicy installs a new capacity-policy revision without touching
// the authority epoch: every existing reservation keeps its epoch and its
// release rights, and releases by valid owners keep settling. Only queued
// entries stamped with an older policy are dropped loudly (they could
// never promote under the new policy). Revisions must increase
// RecoverAuthority fences the old authority epoch: the epoch jumps to
// newEpoch and every unreleased, unfenced reservation from an older epoch
// rejects further mutation with STALE_EPOCH (typed conflict; capacity is
// untouched, never silently dropped). The policy revision is unchanged,
// so policy-stamped callers are unaffected. Epochs must increase
// monotonically.
// maxOpRecords bounds the stable-op-ID journal. When full, an arbitrary
// entry is evicted; a later replay of the evicted op executes fresh,
// backstopped by the attempt-triple idempotency (Acquire) and the
// exactly-once settlement verdicts (Release/CancelPending) — eviction
// Op-journal budget kinds. New work and terminal cleanup draw on
// separate budgets so a saturated journal can never strand a
// liability.
const (
	opKindNewWork = iota
	opKindSettlement
)

// opBackingLiveLocked reports whether an op journal entry still names
// capacity the engine holds: a live reservation, a live queue ticket,
// or an unsettled grant. Such entries are never evicted — dropping
