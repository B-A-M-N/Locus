package concurrency

import (
	"encoding/binary"
	"fmt"
	"hash/fnv"
)

type idemKey struct {
	Logical string
	Key     string
	Attempt string
}

type idemRecord struct {
	Fingerprint   string
	ReservationID string
	QueueToken    string
	Terminal      string
}

// engineIdempotency owns attempt-tuple identity and live reservation/ticket
// bindings. Engine callers hold Engine.mu around every operation; this index
// deliberately owns no lock and performs no WAL I/O.
type engineIdempotency struct {
	records map[idemKey]*idemRecord
}

func newEngineIdempotency() engineIdempotency {
	return engineIdempotency{records: make(map[idemKey]*idemRecord)}
}

func idemKeyOf(id *RequestIdentity) idemKey {
	return idemKey{Logical: id.LogicalRequestID, Key: id.IdempotencyKey,
		Attempt: id.AttemptID}
}

// lookup returns a value copy, presence, and fingerprint match. It never
// exposes mutable index state to the admission or preview paths.
func (i *engineIdempotency) lookup(id *RequestIdentity) (idemRecord, bool, bool) {
	if id == nil || id.IdempotencyKey == "" {
		return idemRecord{}, false, false
	}
	rec, ok := i.records[idemKeyOf(id)]
	if !ok {
		return idemRecord{}, false, true
	}
	return *rec, true, rec.Fingerprint == fingerprintOf(id)
}

// replayAcquireLocked resolves an existing keyed admission before Acquire
// sweeps expiry. The caller holds Engine.mu; the idempotency index itself has
// no lock or state authority beyond the stored binding.
func (e *Engine) replayAcquireLocked(id *RequestIdentity) (AcquireResult, bool) {
	if id == nil || id.IdempotencyKey == "" {
		return AcquireResult{}, false
	}
	rec, found, matches := e.idempotency.lookup(id)
	if !found {
		return AcquireResult{}, false
	}
	if !matches {
		e.metrics.totalRejected++
		return AcquireResult{Decision: "rejected", Reason: ErrInvalidRequest + ": idempotency key reuse with different request"}, true
	}
	// A settled or cancelled attempt is not executable: replay observes the
	// terminal duplicate verdict rather than minting fresh admission.
	if rec.Terminal != "" {
		e.metrics.totalRejected++
		return AcquireResult{Decision: "rejected", Reason: "duplicate: attempt already " + rec.Terminal}, true
	}
	if rec.ReservationID != "" {
		if reservation, ok := e.reservations[rec.ReservationID]; ok &&
			!reservation.Released && !reservation.Fenced {
			return AcquireResult{
				Decision: "admitted", ReservationID: reservation.ID,
				Epoch: reservation.Epoch, AcquiredAt: reservation.AcquiredAt,
				PolicyRevision:      reservation.PolicyRevision,
				AuthorityInstanceID: e.instanceID,
				LeaseDeadline:       reservation.LeaseDeadline,
				Reason:              "idempotent-replay",
				RetrySlot:           reservation.Identity.AttemptKind == AttemptRetry,
			}, true
		}
	}
	if rec.QueueToken != "" {
		if entry, ok := e.tickets[rec.QueueToken]; ok {
			return AcquireResult{
				Decision: "queued", QueueToken: rec.QueueToken,
				Ticket:        ticketOf(entry),
				QueuePosition: e.queuePositionLocked(entry.Identity.ProviderID, entry),
				Epoch:         e.epoch, Reason: "duplicate-ticket",
			}, true
		}
	}
	return AcquireResult{}, false
}

func (i *engineIdempotency) bindReservation(id *RequestIdentity, reservationID string) {
	if id == nil || id.IdempotencyKey == "" {
		return
	}
	k, fp := idemKeyOf(id), fingerprintOf(id)
	if rec, ok := i.records[k]; ok {
		if rec.Fingerprint == fp {
			rec.ReservationID = reservationID
			rec.QueueToken = ""
		}
		return
	}
	i.records[k] = &idemRecord{Fingerprint: fp, ReservationID: reservationID}
}

func (i *engineIdempotency) bindQueue(id *RequestIdentity, token string) {
	if id == nil || id.IdempotencyKey == "" {
		return
	}
	k, fp := idemKeyOf(id), fingerprintOf(id)
	if rec, ok := i.records[k]; ok {
		if rec.Fingerprint == fp && rec.ReservationID == "" {
			rec.QueueToken = token
		}
		return
	}
	i.records[k] = &idemRecord{Fingerprint: fp, QueueToken: token}
}

func (i *engineIdempotency) promoteQueue(id *RequestIdentity, token, reservationID string) {
	if id == nil || id.IdempotencyKey == "" {
		return
	}
	if rec, ok := i.records[idemKeyOf(id)]; ok && rec.QueueToken == token {
		rec.ReservationID = reservationID
		rec.QueueToken = ""
		rec.Terminal = ""
	}
}

func (i *engineIdempotency) queueMatches(id *RequestIdentity, token string) bool {
	if id == nil || id.IdempotencyKey == "" {
		return false
	}
	rec, ok := i.records[idemKeyOf(id)]
	return ok && rec.QueueToken == token
}

func (i *engineIdempotency) markTerminal(id *RequestIdentity, cause string) {
	if id == nil || id.IdempotencyKey == "" {
		return
	}
	if rec, ok := i.records[idemKeyOf(id)]; ok && rec.Terminal == "" {
		rec.Terminal = cause
	}
}

func (i *engineIdempotency) restoreReservation(id *RequestIdentity, reservationID string) bool {
	if id == nil || id.IdempotencyKey == "" {
		return true
	}
	k, fp := idemKeyOf(id), fingerprintOf(id)
	if prev, ok := i.records[k]; ok {
		if prev.Fingerprint != fp {
			return false
		}
		prev.ReservationID = reservationID
		prev.QueueToken = ""
		prev.Terminal = ""
		return true
	}
	i.records[k] = &idemRecord{Fingerprint: fp, ReservationID: reservationID}
	return true
}

func (i *engineIdempotency) restoreQueue(id *RequestIdentity, token string) bool {
	if id == nil || id.IdempotencyKey == "" {
		return true
	}
	k, fp := idemKeyOf(id), fingerprintOf(id)
	if prev, ok := i.records[k]; ok {
		if prev.Fingerprint != fp {
			return false
		}
		if prev.ReservationID == "" {
			prev.QueueToken = token
			prev.Terminal = ""
		}
		return true
	}
	i.records[k] = &idemRecord{Fingerprint: fp, QueueToken: token}
	return true
}

func (i *engineIdempotency) len() int { return len(i.records) }

// fingerprintOf binds the normalized admission identity. The idempotency
// tuple is the map key; runtime generation, deadline, and lease TTL are not
// identity and are intentionally excluded.
func fingerprintOf(id *RequestIdentity) string {
	h := fnv.New64a()
	var lb [8]byte
	writeStr := func(s string) {
		binary.LittleEndian.PutUint64(lb[:], uint64(len(s)))
		h.Write(lb[:])
		h.Write([]byte(s))
	}
	writeUint := func(u uint64) {
		binary.LittleEndian.PutUint64(lb[:], u)
		h.Write(lb[:])
	}
	writeStr(id.ClientID)
	writeStr(id.ProviderID)
	writeStr(id.AccountID)
	writeStr(id.Environment)
	writeStr(id.ModelID)
	writeStr(id.CredentialID)
	writeStr(id.TargetID)
	writeStr(id.WorkloadClass)
	writeUint(uint64(id.Priority))
	writeStr(id.AttemptKind)
	writeStr(id.effectiveWorker())
	writeUint(id.PolicyGeneration)
	return fmt.Sprintf("%016x", h.Sum64())
}
