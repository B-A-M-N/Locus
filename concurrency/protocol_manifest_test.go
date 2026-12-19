package concurrency

import (
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"testing"
)

// protocolManifest mirrors concurrency/protocol_manifest.json: the wire
// contract the Go sidecar and the Python client must both satisfy.
type protocolManifest struct {
	ProtocolVersion    int   `json:"protocol_version"`
	SupportedVersions  []int `json:"supported_versions"`
	MaxFrameBytes      int   `json:"max_frame_bytes"`
	MaxRequestsPerConn int   `json:"max_requests_per_conn"`
	Limits             struct {
		MaxIDLength             int `json:"max_id_length"`
		MaxIdempotencyKeyLength int `json:"max_idempotency_key_length"`
		MaxReasonLength         int `json:"max_reason_length"`
		MaxDrainMessageLength   int `json:"max_drain_message_length"`
		MaxPriority             int `json:"max_priority"`
	} `json:"limits"`
	Ops        map[string]string `json:"ops"`
	OpStatuses map[string]string `json:"op_statuses"`
	Vocab      struct {
		WorkloadClasses map[string]string `json:"workload_classes"`
		AttemptKinds    map[string]string `json:"attempt_kinds"`
		Decisions       map[string]string `json:"decisions"`
		GrantVerdicts   map[string]string `json:"grant_verdicts"`
		TicketStates    []string          `json:"ticket_states"`
		Outcomes        map[string]string `json:"outcomes"`
		ErrorCodes      map[string]string `json:"error_codes"`
	} `json:"vocabularies"`
}

func loadProtocolManifest(t *testing.T) protocolManifest {
	t.Helper()
	path := filepath.Join("protocol_manifest.json")
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	var manifest protocolManifest
	if err := json.Unmarshal(raw, &manifest); err != nil {
		t.Fatalf("parse %s: %v", path, err)
	}
	return manifest
}

// TestProtocolConstantsMatchManifest pins every wire constant the Go
// sidecar owns against the shared manifest. The manifest is the only
// description of the wire contract; the Python client is checked
// against it by verify/check_protocol_conformance.py.
func TestProtocolConstantsMatchManifest(t *testing.T) {
	manifest := loadProtocolManifest(t)

	if ProtocolVersion != manifest.ProtocolVersion {
		t.Fatalf("ProtocolVersion = %d, manifest = %d", ProtocolVersion, manifest.ProtocolVersion)
	}
	if len(manifest.SupportedVersions) != 1 || manifest.SupportedVersions[0] != SupportedVersions {
		t.Fatalf("SupportedVersions = %d, manifest = %v", SupportedVersions, manifest.SupportedVersions)
	}
	if MaxMessageBytes != manifest.MaxFrameBytes {
		t.Fatalf("MaxMessageBytes = %d, manifest = %d", MaxMessageBytes, manifest.MaxFrameBytes)
	}
	if MaxRequestsPerConn != manifest.MaxRequestsPerConn {
		t.Fatalf("MaxRequestsPerConn = %d, manifest = %d", MaxRequestsPerConn, manifest.MaxRequestsPerConn)
	}
	if MaxIDLength != manifest.Limits.MaxIDLength {
		t.Fatalf("MaxIDLength = %d, manifest = %d", MaxIDLength, manifest.Limits.MaxIDLength)
	}
	if MaxIdempotencyKeyLength != manifest.Limits.MaxIdempotencyKeyLength {
		t.Fatalf("MaxIdempotencyKeyLength = %d, manifest = %d", MaxIdempotencyKeyLength, manifest.Limits.MaxIdempotencyKeyLength)
	}
	if MaxReasonLength != manifest.Limits.MaxReasonLength {
		t.Fatalf("MaxReasonLength = %d, manifest = %d", MaxReasonLength, manifest.Limits.MaxReasonLength)
	}
	if MaxDrainMessageLength != manifest.Limits.MaxDrainMessageLength {
		t.Fatalf("MaxDrainMessageLength = %d, manifest = %d", MaxDrainMessageLength, manifest.Limits.MaxDrainMessageLength)
	}
	if MaxPriority != manifest.Limits.MaxPriority {
		t.Fatalf("MaxPriority = %d, manifest = %d", MaxPriority, manifest.Limits.MaxPriority)
	}
}

// TestProtocolOperationsMatchManifest pins the operation NAMES. A new
// operation added on one side only must fail here rather than at run
// time, when a client sends an op the sidecar does not serve.
func TestProtocolOperationsMatchManifest(t *testing.T) {
	manifest := loadProtocolManifest(t)

	declared := map[string]string{
		"acquire":         OpAcquire,
		"activatepolicy":  OpActivatePolicy,
		"cancelpending":   OpCancelPending,
		"claimrecovery":   OpClaimRecovery,
		"getcapacity":     OpGetCapacity,
		"gethealth":       OpGetHealth,
		"getqueuestate":   OpGetQueueState,
		"observe":         OpObserve,
		"observeop":       OpObserveOp,
		"observeticket":   OpObserveTicket,
		"preparepolicy":   OpPreparePolicy,
		"previewacquire":  OpPreviewAcquire,
		"publishpolicy":   OpPublishPolicy,
		"reconcile":       OpReconcile,
		"recoverauthority": OpRecoverAuthority,
		"release":         OpRelease,
		"renewlease":      OpRenewLease,
		"resolve":         OpResolve,
		"setdrain":        OpSetDrain,
		"updategen":       OpUpdateGen,
		"waitgrant":       OpWaitGrant,
	}
	if !reflect.DeepEqual(declared, manifest.Ops) {
		t.Fatalf("operation names differ from the manifest:\n declared: %v\nmanifest: %v", declared, manifest.Ops)
	}

	statuses := map[string]string{
		"granted":     OpStatusGranted,
		"settled":     OpStatusSettled,
		"notcommitted": OpStatusNotCommitted,
		"unknown":     OpStatusUnknown,
	}
	if !reflect.DeepEqual(statuses, manifest.OpStatuses) {
		t.Fatalf("operation statuses differ from the manifest:\n declared: %v\nmanifest: %v", statuses, manifest.OpStatuses)
	}
}

// TestProtocolVocabulariesMatchManifest pins the remaining wire
// vocabularies: the values the sidecar sends back.
func TestProtocolVocabulariesMatchManifest(t *testing.T) {
	manifest := loadProtocolManifest(t)

	workloads := map[string]string{
		"WorkloadForeground": WorkloadForeground,
		"WorkloadBackground": WorkloadBackground,
	}
	if !reflect.DeepEqual(workloads, manifest.Vocab.WorkloadClasses) {
		t.Fatalf("workload classes differ: %v vs %v", workloads, manifest.Vocab.WorkloadClasses)
	}

	attempts := map[string]string{
		"AttemptInitial": AttemptInitial,
		"AttemptRetry":   AttemptRetry,
	}
	if !reflect.DeepEqual(attempts, manifest.Vocab.AttemptKinds) {
		t.Fatalf("attempt kinds differ: %v vs %v", attempts, manifest.Vocab.AttemptKinds)
	}

	decisions := map[string]string{
		"DecisionAdmitted": DecisionAdmitted,
		"DecisionQueued":   DecisionQueued,
		"DecisionRejected": DecisionRejected,
	}
	if !reflect.DeepEqual(decisions, manifest.Vocab.Decisions) {
		t.Fatalf("decisions differ: %v vs %v", decisions, manifest.Vocab.Decisions)
	}

	grants := map[string]string{
		"GrantGranted":     GrantGranted,
		"GrantCancelled":   GrantCancelled,
		"GrantExpired":     GrantExpired,
		"GrantUnavailable": GrantUnavailable,
		"GrantPending":     GrantPending,
	}
	if !reflect.DeepEqual(grants, manifest.Vocab.GrantVerdicts) {
		t.Fatalf("grant verdicts differ: %v vs %v", grants, manifest.Vocab.GrantVerdicts)
	}

	ticketStates := []string{
		GrantPending,
		GrantGranted,
		GrantCancelled,
		GrantExpired,
		TicketUnknown,
	}
	if !reflect.DeepEqual(ticketStates, manifest.Vocab.TicketStates) {
		t.Fatalf("ticket states differ: %v vs %v", ticketStates, manifest.Vocab.TicketStates)
	}

	outcomes := map[string]string{
		"OutcomeSucceeded": OutcomeSucceeded,
		"OutcomeFailed":    OutcomeFailed,
		"OutcomeUncertain": OutcomeUncertain,
		"OutcomeCancelled": OutcomeCancelled,
	}
	if !reflect.DeepEqual(outcomes, manifest.Vocab.Outcomes) {
		t.Fatalf("outcomes differ: %v vs %v", outcomes, manifest.Vocab.Outcomes)
	}

	errors := map[string]string{
		"ErrUnsupportedVersion":    ErrUnsupportedVersion,
		"ErrBadFrame":              ErrBadFrame,
		"ErrOversize":              ErrOversize,
		"ErrInvalidRequest":        ErrInvalidRequest,
		"ErrStaleGeneration":       ErrStaleGeneration,
		"ErrStaleEpoch":            ErrStaleEpoch,
		"ErrCapacity":              ErrCapacity,
		"ErrReserve":               ErrReserve,
		"ErrRetryBudget":           ErrRetryBudget,
		"ErrQueueFull":             ErrQueueFull,
		"ErrDraining":              ErrDraining,
		"ErrNotFound":              ErrNotFound,
		"ErrAlreadyReleased":       ErrAlreadyReleased,
		"ErrDeadlineExceeded":      ErrDeadlineExceeded,
		"ErrPeerDenied":            ErrPeerDenied,
		"ErrAlreadyGranted":        ErrAlreadyGranted,
		"ErrAuthorityUnavailable":  ErrAuthorityUnavailable,
		"ErrOpIndexFull":           ErrOpIndexFull,
		"ErrOwnershipUnavailable":  ErrOwnershipUnavailable,
		"ErrRecoveryPending":       ErrRecoveryPending,
	}
	if !reflect.DeepEqual(errors, manifest.Vocab.ErrorCodes) {
		t.Fatalf("error codes differ: %v vs %v", errors, manifest.Vocab.ErrorCodes)
	}
}
