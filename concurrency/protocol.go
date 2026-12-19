// Package concurrency is the Go upstream-reservation authority (Stage A).
//
// Ownership boundary: this package owns UPSTREAM RESERVATIONS ONLY —
// atomic concurrency slots, retry-attempt budgets, bounded queues, leases,
// generation fencing, and drain semantics. It never authenticates callers,
// never routes, never touches providers, never runs inference, and never
// accounts usage/spend. The Python gateway keeps auth, routing, adapters,
// lifecycle, and accounting; it calls this authority for reservation
// decisions (Stage B shadow first; this stage changes no production
// behavior).
//
// Reference semantics mirrored from the Python gateway (read-only):
//   - gateway/admission_shared*.py (hierarchical budgets, retry budgets,
//     exactly-once release, bounded identity maps)
//   - gateway/admission_controller.py (hierarchy, draining)
//   - gateway/batch/headroom.py (HeadroomPermit: background admitted only
//     if active_after <= capacity - foreground_reserve, enforced atomically
//     at acquisition; no synthetic foreground tickets)
//
// The algorithms here are independent implementations of those documented
// contracts. No third-party code is vendored; the module is stdlib-only.
package concurrency

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
)

// Protocol versioning. The server accepts exactly SupportedVersions.
const (
	ProtocolVersion    = 1
	SupportedVersions  = 1 // wire value(s) accepted; bump ProtocolVersion to add
	MaxMessageBytes    = 64 * 1024
	MaxRequestsPerConn = 4096

	MaxIDLength             = 128
	MaxIdempotencyKeyLength = 256
	MaxReasonLength         = 256
	MaxDrainMessageLength   = 512
	MaxPriority             = 7
	MinLeaseTTL             = time.Second
	MaxLeaseTTL             = 15 * time.Minute
	DefaultLeaseTTL         = 60 * time.Second
)

// Operations on the wire.
const (
	OpAcquire        = "Acquire"
	OpPreviewAcquire = "PreviewAcquire"
	OpCancelPending  = "CancelPending"
	OpRelease        = "Release"
	OpRenewLease     = "RenewLease"
	OpObserve        = "ObserveAttempt"
	OpResolve        = "ResolveReservation"
	OpGetCapacity    = "GetCapacity"
	OpGetQueueState  = "GetQueueState"
	OpSetDrain       = "SetDrain"
	OpUpdateGen      = "UpdateGeneration"
	OpGetHealth      = "GetHealth"
	// Engine-level splits of the legacy UpdateGeneration (GO-DISC-04).
	// The socket front end maps them on a later pass; the engine API is
	// authoritative today.
	OpPublishPolicy    = "PublishPolicy"
	OpRecoverAuthority = "RecoverAuthority"
	OpReconcile        = "Reconcile"
	// ClaimRecovery is the WORKER half of a recovery ownership
	// transfer: the recovering worker proves its own identity by its
	// connection and names the reservations it owns. The operator
	// then authorizes the rebind through Reconcile. The two halves may
	// not be collapsed: the operator's connection carries the
	// operator's identity, and binding a reservation to it would leave
	// the gateway worker unable to settle it.
	OpClaimRecovery = "ClaimRecovery"
	// Atomic policy transaction: PreparePolicy validates a full limits
	// snapshot without touching the installed policy; ActivatePolicy
	// installs a validated snapshot with a compare-and-swap on the
	// expected current policy revision. UpdateGeneration (authority
	// recovery) never touches policy limits; policy activation never
	// touches the authority epoch.
	OpPreparePolicy  = "PreparePolicy"
	OpActivatePolicy = "ActivatePolicy"
	// Exact-ticket grant wait: never resolve by logical-ID polling.
	OpWaitGrant = "WaitGrant"
	// Read-only ticket reconcile: reports one queued ticket's state
	// (queued/granted/cancelled/expired/unknown) without waiting and
	// without mutating authority state.
	OpObserveTicket = "ObserveTicket"
	// Read-only operation reconcile: reports one mutating operation's
	// recorded outcome by its stable client-issued op ID (the envelope
	// correlation ID it was executed under) without executing anything:
	// not_committed (rejected/never ran — safe to issue a fresh op ID),
	// granted (holds a live reservation or queued ticket — retain and
	// settle the exact handle), settled (terminal — drop the handle),
	// or unknown (no record — reconcile nothing, claim nothing).
	OpObserveOp = "ObserveOp"
)

// Workload classes. Foreground is latency-sensitive; background yields to
// the foreground reserve.
const (
	WorkloadForeground = "foreground"
	WorkloadBackground = "background"
)

// Attempt kinds for retry-budget accounting.
const (
	AttemptInitial = "initial"
	AttemptRetry   = "retry"
)

// Admission verdicts returned by Acquire and PreviewAcquire.
const (
	DecisionAdmitted = "admitted"
	DecisionQueued   = "queued"
	DecisionRejected = "rejected"
)

// Queue-grant verdicts (rereview 2C + 2E explicit queue-grant protocol).
//
// WaitGrant(queue_ticket, deadline) reports exactly one of the first four,
// keyed by the exact ticket — never by logical-ID polling:
//
//   - granted: the ticket's physical attempt now holds a live reservation
//     (ReservationID + AttemptID + granting Epoch). The caller must
//     Release it explicitly; there is no auto-settle.
//   - cancelled: the ticket was cancelled (or never existed) — no
//     reservation will ever arrive for it.
//   - expired: the client deadline or the wait deadline passed. A timed-out
//     wait removes the ticket (no orphan): either it never promoted, or a
//     racing promotion won and the result is granted (which must then be
//     released) — never a lost invisible reservation.
//   - authority_unavailable: the authority cannot grant while draining or
//     recovery-gated. The ticket stays queued; retry the wait later.
//
// ClaimGrant may additionally report "queued" (still pending — only the
// synchronous claim observes this; WaitGrant waits instead of surfacing it).
//
// TicketStatus (the ObserveTicket verdict) reports one of the first four
// plus "unknown": a token the authority holds no record for (never issued,
// or its terminal tombstone already evicted).
const (
	GrantGranted     = "granted"
	GrantCancelled   = "cancelled"
	GrantExpired     = "expired"
	GrantUnavailable = "authority_unavailable"
	GrantPending     = "queued"
	TicketUnknown    = "unknown"
)

// Release outcomes. Note there is no outcome that means "definitely never
// sent" derived from lease expiry: an expired lease is UNCERTAIN, never
// NOT_SENT. Only an explicit outcome reported by the caller settles intent.
const (
	OutcomeSucceeded = "succeeded"
	OutcomeFailed    = "failed"
	OutcomeUncertain = "uncertain"
	OutcomeCancelled = "cancelled"
)

// Identity model (GO-DISC-04): five distinct identities, never conflated.
//
//   - authority_instance_id: identifies one authority process lifetime.
//     A restarted authority is a NEW instance; the epoch fences it.
//   - authority_epoch: the fencing epoch of the authority. It advances only
//     on authority recovery (UpdateGeneration / RecoverAuthority) and fences
//     every reservation granted by a replaced authority/instance.
//   - policy_revision: the installed capacity-policy revision. Advanced by
//     policy publication (PublishPolicy), which preserves existing
//     reservations and their release rights.
//   - runtime_generation: an opaque Python request tag. It is carried
//     end-to-end for correlation but NEVER compared to the authority epoch
//     and never gates admission.
//   - reservation_id: the per-grant handle (rsv-<epoch>-<seq>).
//
// The legacy wire names runtime_generation / policy_generation are kept:
// runtime_generation is opaque, policy_generation carries policy_revision.
//
// Scope identities (GO-DISC-02 / rereview 3.2): capacity counters and caps
// are keyed by the composite structs AccountScope, ModelScope, and
// CredentialScope below — never by flat or concatenated strings — so
// identical account/model names under different providers cannot collide.
//   - credential-capacity identity: RequestIdentity.CredentialID names the
//     opaque capacity bucket for one credential slot (key-slot name or
//     credential-set fingerprint). It carries NO secret material: key
//     rotation reuses the same CredentialID, so the bucket and its limit
//     survive rotation unchanged. Empty means "untracked" at credential
//     scope and preserves backward compatibility.

// Machine-readable error codes on the wire. Reasons are short, sanitized,
// and carry no internal state and no secrets.
const (
	ErrUnsupportedVersion = "UNSUPPORTED_VERSION"
	ErrBadFrame           = "BAD_FRAME"
	ErrOversize           = "OVERSIZE_MESSAGE"
	ErrInvalidRequest     = "INVALID_REQUEST"
	ErrStaleGeneration    = "STALE_GENERATION"
	ErrStaleEpoch         = "STALE_EPOCH"
	ErrCapacity           = "CAPACITY_EXHAUSTED"
	ErrReserve            = "FOREGROUND_RESERVE"
	ErrRetryBudget        = "RETRY_BUDGET_EXHAUSTED"
	ErrQueueFull          = "QUEUE_FULL"
	ErrDraining           = "DRAINING"
	ErrNotFound           = "NOT_FOUND"
	ErrAlreadyReleased    = "ALREADY_RELEASED"
	ErrDeadlineExceeded   = "DEADLINE_EXCEEDED"
	ErrPeerDenied         = "PEER_DENIED"
	// ErrAlreadyGranted is the typed cancel-vs-promotion race verdict:
	// cancellation arrived after the ticket already promoted to a live
	// reservation. Nothing was dropped: the caller must Release the
	// reservation explicitly. The mirror is WaitGrant returning granted.
	ErrAlreadyGranted = "ALREADY_GRANTED"
	// ErrAuthorityUnavailable is the typed grant-path verdict while the
	// authority is draining or recovery-gated: queued tickets stay queued
	// and grant waits fail fast instead of hanging.
	ErrAuthorityUnavailable = "AUTHORITY_UNAVAILABLE"
	// ErrRecoveryPending is the fail-closed gate after an uncertain
	// restart: new grants are refused until an authoritative worker
	// reconciles capacity via Reconcile. It is a hard rejection and
	// never occupies a queue slot.
	ErrRecoveryPending = "RECOVERY_PENDING"
	// ErrOwnershipUnavailable is the fail-closed verdict when the
	// authority cannot record worker ownership for a new grant: the
	// grant is unwound, never left executable without protection.
	// It is a hard rejection and never occupies a queue slot.
	ErrOwnershipUnavailable = "OWNERSHIP_UNAVAILABLE"
	// ErrOpIndexFull is the fail-closed verdict when the operation
	// journal cannot durably represent one more record and nothing is
	// safely evictable: the mutation is refused before changing
	// capacity. It is a hard rejection and never occupies a queue slot.
	ErrOpIndexFull = "OP_INDEX_FULL"
)

// AuthorityIdentity is the durable authority self-description:
// authority_instance_id + authority_epoch + policy_revision.
type AuthorityIdentity struct {
	InstanceID     string `json:"authority_instance_id"`
	Epoch          uint64 `json:"authority_epoch"`
	PolicyRevision uint64 `json:"policy_revision"`
}

// Composite scope identities (GO-DISC-02). Engine counters and Config caps
// are keyed by these structs — never by flat or concatenated strings — so
// scope IDs containing delimiter bytes cannot collide or be confused, and
// identical account/model names under different providers stay separate.
//
// CredentialScope shares one bucket across key rotation: rotation changes
// secret material (which never enters this authority) while the opaque
// CredentialID stays fixed, so the scope and its limit are preserved.
type AccountScope struct {
	Provider string `json:"provider"`
	Account  string `json:"account"`
}

// ModelScope is provider-qualified down to the model: two providers
// serving the same model name are independent capacity pools.
type ModelScope struct {
	Provider string `json:"provider"`
	Account  string `json:"account"`
	Model    string `json:"model"`
}

// CredentialScope is the opaque credential-capacity identity: one bucket
// per (provider, account, credential-slot). It carries no secrets.
type CredentialScope struct {
	Provider     string `json:"provider"`
	Account      string `json:"account"`
	CredentialID string `json:"credential_id"`
}

// AccountScopeOf derives the account-capacity scope of a request.
func (id *RequestIdentity) AccountScope() AccountScope {
	return AccountScope{Provider: id.ProviderID, Account: id.AccountID}
}

// ModelScopeOf derives the model-capacity scope of a request.
func (id *RequestIdentity) ModelScope() ModelScope {
	return ModelScope{Provider: id.ProviderID, Account: id.AccountID, Model: id.ModelID}
}

// CredentialScopeOf derives the credential-capacity scope of a request.
// Meaningful only when CredentialID is non-empty; the empty scope is never
// enforced or counted.
func (id *RequestIdentity) CredentialScope() CredentialScope {
	return CredentialScope{Provider: id.ProviderID, Account: id.AccountID, CredentialID: id.CredentialID}
}

// scopeText encodes a scope tuple as a JSON array for use as an
// observability display key. JSON quoting makes the encoding unambiguous
// for arbitrary ID bytes. Display-only: the engine never parses it back;
// admission keys are always the structs themselves.
func scopeText(parts ...string) string {
	raw, err := json.Marshal(parts)
	if err != nil {
		return strings.Join(parts, "\x1f")
	}
	return string(raw)
}

// parseScopeText reverses scopeText (observability tooling only).
func parseScopeText(s string, n int) ([]string, error) {
	var parts []string
	dec := json.NewDecoder(bytes.NewReader([]byte(s)))
	if err := dec.Decode(&parts); err != nil {
		return nil, err
	}
	if len(parts) != n {
		return nil, fmt.Errorf("scope key: want %d parts, got %d", n, len(parts))
	}
	return parts, nil
}

// MarshalText renders the scope as an unambiguous observability key.
func (s AccountScope) MarshalText() ([]byte, error) {
	return []byte(scopeText(s.Provider, s.Account)), nil
}

// UnmarshalText parses an observability key back into the scope.
func (s *AccountScope) UnmarshalText(text []byte) error {
	parts, err := parseScopeText(string(text), 2)
	if err != nil {
		return err
	}
	s.Provider, s.Account = parts[0], parts[1]
	return nil
}

// MarshalText renders the scope as an unambiguous observability key.
func (s ModelScope) MarshalText() ([]byte, error) {
	return []byte(scopeText(s.Provider, s.Account, s.Model)), nil
}

// UnmarshalText parses an observability key back into the scope.
func (s *ModelScope) UnmarshalText(text []byte) error {
	parts, err := parseScopeText(string(text), 3)
	if err != nil {
		return err
	}
	s.Provider, s.Account, s.Model = parts[0], parts[1], parts[2]
	return nil
}

// MarshalText renders the scope as an unambiguous observability key.
func (s CredentialScope) MarshalText() ([]byte, error) {
	return []byte(scopeText(s.Provider, s.Account, s.CredentialID)), nil
}

// UnmarshalText parses an observability key back into the scope.
func (s *CredentialScope) UnmarshalText(text []byte) error {
	parts, err := parseScopeText(string(text), 3)
	if err != nil {
		return err
	}
	s.Provider, s.Account, s.CredentialID = parts[0], parts[1], parts[2]
	return nil
}

// WireError is the sanitized error envelope sent to clients.
type WireError struct {
	Code   string `json:"code"`
	Reason string `json:"reason"`
}

func (e *WireError) Error() string { return e.Code + ": " + e.Reason }

// Envelope is the outer frame of every request and response.
// Encoding is a length-prefixed single JSON object with named fields —
// never delimiter-joined strings — so IDs containing "|", ":", "/", "#",
// or any other delimiter byte round-trip without ambiguity.
type Envelope struct {
	V    int            `json:"v"`
	Op   string         `json:"op"`
	ID   string         `json:"id"` // client-chosen correlation ID, echoed back
	Body map[string]any `json:"body,omitempty"`
}

// Response mirrors Envelope with an Ok flag and either Body or Error.
type Response struct {
	V     int            `json:"v"`
	Op    string         `json:"op"`
	ID    string         `json:"id"`
	Ok    bool           `json:"ok"`
	Body  map[string]any `json:"body,omitempty"`
	Error *WireError     `json:"error,omitempty"`
}

// RequestIdentity identifies one admission request. All scope IDs are
// independent named fields; scope keys inside the engine are structs, so
// no concatenation — delimiter-ambiguous or otherwise — exists anywhere.
type RequestIdentity struct {
	LogicalRequestID string `json:"logical_request_id"`
	AttemptID        string `json:"attempt_id"`
	AttemptKind      string `json:"attempt_kind"` // initial | retry
	ClientID         string `json:"client_id"`    // opaque
	ProviderID       string `json:"provider_id"`
	AccountID        string `json:"account_id"`
	Environment      string `json:"environment"`
	ModelID          string `json:"model_id"`
	// CredentialID is the opaque credential-capacity identity: the
	// capacity bucket for one credential slot (key-slot name or
	// credential-set fingerprint). It carries NO secret material —
	// rotation keeps this value fixed while secrets change outside the
	// authority, so the scope survives rotation. Empty = untracked at
	// credential scope.
	CredentialID  string `json:"credential_id"`
	TargetID      string `json:"target_id"`
	WorkloadClass string `json:"workload_class"` // foreground | background
	Priority      int    `json:"priority"`       // 0 (highest) .. 7
	// DeadlineUnixNano is the client's cancel deadline; 0 = none.
	DeadlineUnixNano int64 `json:"deadline_unix_nano"`
	// RuntimeGeneration is an opaque Python request tag. It is carried for
	// correlation only: the authority NEVER compares it to the authority
	// epoch and it never gates admission.
	RuntimeGeneration uint64 `json:"runtime_generation"`
	// PolicyGeneration carries the caller's installed policy_revision and
	// MUST equal the authority's current policy revision. A mismatch is a
	// hard STALE_GENERATION rejection (never queued).
	PolicyGeneration uint64 `json:"policy_generation"`
	IdempotencyKey   string `json:"idempotency_key"`
	// WorkerID names the physical worker that owns this attempt. It binds
	// a queue ticket to the triple (logical_request_id, attempt_id,
	// worker): promotion grants the reservation to that worker, and
	// ClaimGrant verifies the presenter matches. Empty means "the client
	// identity is the worker" — the effective worker is then ClientID —
	// so callers that do not run distinct workers need not set it.
	WorkerID string `json:"worker_id"`
}

func cleanID(s string, maxLen int, name string) error {
	if s == "" {
		return fmt.Errorf("%s: empty", name)
	}
	if len(s) > maxLen {
		return fmt.Errorf("%s: exceeds %d bytes", name, maxLen)
	}
	if strings.IndexByte(s, 0) >= 0 {
		return fmt.Errorf("%s: contains NUL", name)
	}
	for _, r := range s {
		if r < 0x20 || r == 0x7f {
			return fmt.Errorf("%s: contains control character", name)
		}
	}
	return nil
}

// cleanOpID validates a stable client-issued operation ID: the envelope
// correlation ID a mutating RPC executed under. Empty, oversize, or
// control-bearing op IDs are fail-closed rejections, never executed.
func cleanOpID(s string) error {
	return cleanID(s, MaxIDLength, "op_id")
}

// Validate checks a RequestIdentity against size/shape rules and the
// caller's known epoch (generations from the future are invalid; generations
// older than the authority epoch are stale — reported by the engine, not
// here, so pure shape validation takes no epoch).
func (id *RequestIdentity) Validate() error {
	if err := cleanID(id.LogicalRequestID, MaxIDLength, "logical_request_id"); err != nil {
		return err
	}
	if err := cleanID(id.AttemptID, MaxIDLength, "attempt_id"); err != nil {
		return err
	}
	if id.AttemptKind != AttemptInitial && id.AttemptKind != AttemptRetry {
		return errors.New("attempt_kind: must be initial or retry")
	}
	if err := cleanID(id.ClientID, MaxIDLength, "client_id"); err != nil {
		return err
	}
	if err := cleanID(id.ProviderID, MaxIDLength, "provider_id"); err != nil {
		return err
	}
	if id.AccountID != "" {
		if err := cleanID(id.AccountID, MaxIDLength, "account_id"); err != nil {
			return err
		}
	}
	if id.Environment != "" {
		if err := cleanID(id.Environment, MaxIDLength, "environment"); err != nil {
			return err
		}
	}
	if id.ModelID != "" {
		if err := cleanID(id.ModelID, MaxIDLength, "model_id"); err != nil {
			return err
		}
	}
	if id.CredentialID != "" {
		if err := cleanID(id.CredentialID, MaxIDLength, "credential_id"); err != nil {
			return err
		}
	}
	if id.TargetID != "" {
		if err := cleanID(id.TargetID, MaxIDLength, "target_id"); err != nil {
			return err
		}
	}
	if id.WorkloadClass != WorkloadForeground && id.WorkloadClass != WorkloadBackground {
		return errors.New("workload_class: must be foreground or background")
	}
	if id.Priority < 0 || id.Priority > MaxPriority {
		return fmt.Errorf("priority: must be 0..%d", MaxPriority)
	}
	if len(id.IdempotencyKey) > MaxIdempotencyKeyLength {
		return fmt.Errorf("idempotency_key: exceeds %d bytes", MaxIdempotencyKeyLength)
	}
	if strings.IndexByte(id.IdempotencyKey, 0) >= 0 {
		return errors.New("idempotency_key: contains NUL")
	}
	if id.WorkerID != "" {
		if err := cleanID(id.WorkerID, MaxIDLength, "worker_id"); err != nil {
			return err
		}
	}
	return nil
}

// effectiveWorker resolves the worker a queue ticket binds to: the
// explicit WorkerID when set, otherwise the client identity.
func (id *RequestIdentity) effectiveWorker() string {
	if id.WorkerID != "" {
		return id.WorkerID
	}
	return id.ClientID
}

// QueueTicket is the opaque handle for one queued physical attempt. It is
// bound to (logical_request_id, attempt_id, worker, provider): exactly one
// live ticket exists per bound attempt, and WaitGrant/ClaimGrant resolve it
// by exact token — never by logical-ID polling.
type QueueTicket struct {
	Token            string `json:"token"`
	LogicalRequestID string `json:"logical_request_id"`
	AttemptID        string `json:"attempt_id"`
	Worker           string `json:"worker"`
	ProviderID       string `json:"provider_id"`
}

// GrantResult is the verdict for one queue ticket.
type GrantResult struct {
	Decision       string // granted | cancelled | expired | authority_unavailable (ClaimGrant: also queued)
	Ticket         QueueTicket
	ReservationID  string
	AttemptID      string
	Epoch          uint64 // granting authority epoch (granted only)
	PolicyRevision uint64
	AcquiredAt     time.Time
	LeaseDeadline  time.Time
	QueuePosition  int // ClaimGrant pending only: current partition index
	Reason         string
}

// Operation-reconcile verdicts reported by ObserveOp for one stable op
// ID. not_committed: the op never changed state (rejected or never ran)
// so the client may safely issue a fresh op ID. granted: the op holds a
// live reservation or queued ticket — retain it and settle the exact
// handle. settled: terminal — drop the handle. unknown: no record for
// this op ID — reconcile nothing, claim nothing (fail closed).
const (
	OpStatusGranted      = "granted"
	OpStatusSettled      = "settled"
	OpStatusNotCommitted = "not_committed"
	OpStatusUnknown      = "unknown"
)

// Outcome validation for Release.
func validOutcome(o string) bool {
	switch o {
	case OutcomeSucceeded, OutcomeFailed, OutcomeUncertain, OutcomeCancelled:
		return true
	}
	return false
}

// sanitizeReason truncates and strips control characters from reasons so
// error paths can never leak unbounded internal strings.
func sanitizeReason(s string) string {
	if len(s) > MaxReasonLength {
		s = s[:MaxReasonLength]
	}
	return strings.Map(func(r rune) rune {
		if r < 0x20 || r == 0x7f {
			return -1
		}
		return r
	}, s)
}
