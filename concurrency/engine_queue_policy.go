package concurrency

import "time"

// queueAdmission is the read-only vote for whether an identity can occupy a
// queue slot. It is computed under Engine.mu by both Acquire and PreviewAcquire.
type queueAdmission struct {
	allowed  bool
	position int
	reason   string
}

// queueAdmissionLocked applies queue bounds against logically live entries.
// Callers hold Engine.mu. Acquire calls it after sweepLocked; PreviewAcquire
// calls it without mutation, so both observe the same post-expiry queue.
func (e *Engine) queueAdmissionLocked(id *RequestIdentity, now time.Time) queueAdmission {
	var total, providerCount, clientCount, livePartitions int
	providerExists := false
	nowUnixNano := now.UnixNano()
	for provider, queue := range e.queues {
		partitionLive := 0
		for _, entry := range queue {
			if entry.Identity.DeadlineUnixNano > 0 && nowUnixNano >= entry.Identity.DeadlineUnixNano {
				continue
			}
			partitionLive++
			total++
			if provider == id.ProviderID {
				providerCount++
				if entry.Identity.ClientID == id.ClientID {
					clientCount++
				}
			}
		}
		if partitionLive > 0 {
			livePartitions++
			if provider == id.ProviderID {
				providerExists = true
			}
		}
	}
	if total >= e.cfg.MaxQueuedTotal {
		return queueAdmission{reason: ErrQueueFull}
	}
	if !providerExists && livePartitions >= e.cfg.MaxPartitions {
		return queueAdmission{reason: ErrQueueFull}
	}
	if providerCount >= e.cfg.MaxQueueDepth {
		return queueAdmission{reason: ErrQueueFull}
	}
	if clientCount >= e.cfg.PerClientQueueLimit {
		return queueAdmission{reason: ErrQueueFull}
	}
	return queueAdmission{allowed: true, position: providerCount}
}
