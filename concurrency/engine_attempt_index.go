package concurrency

// ticketTriple is the physical-attempt binding of one queue ticket:
// exactly one live ticket exists per triple.
type ticketTriple struct {
	Logical  string
	Attempt  string
	Worker   string
	Provider string
}

func tripleOf(id *RequestIdentity) ticketTriple {
	return ticketTriple{
		Logical: id.LogicalRequestID, Attempt: id.AttemptID,
		Worker: id.effectiveWorker(), Provider: id.ProviderID,
	}
}

// queueAttemptIndex owns the one-live-ticket-per-bound-attempt lookup.
// Engine.mu remains the synchronization owner; every method must be called
// while that lock is held. This index does not decide admission or own ticket
// lifecycle, queue storage, counters, or WAL writes.
type queueAttemptIndex struct {
	tokens map[ticketTriple]string
}

func newQueueAttemptIndex() queueAttemptIndex {
	return queueAttemptIndex{tokens: make(map[ticketTriple]string)}
}

func (i *queueAttemptIndex) lookup(id *RequestIdentity) (string, bool) {
	token, ok := i.tokens[tripleOf(id)]
	return token, ok
}

func (i *queueAttemptIndex) bind(id *RequestIdentity, token string) {
	if i.tokens == nil {
		i.tokens = make(map[ticketTriple]string)
	}
	i.tokens[tripleOf(id)] = token
}

// restore binds a recovered ticket only when the attempt has no live ticket.
func (i *queueAttemptIndex) restore(id *RequestIdentity, token string) bool {
	if i.tokens == nil {
		i.tokens = make(map[ticketTriple]string)
	}
	key := tripleOf(id)
	if _, exists := i.tokens[key]; exists {
		return false
	}
	i.tokens[key] = token
	return true
}

// remove only removes the binding when it still names this exact ticket.
func (i *queueAttemptIndex) remove(id *RequestIdentity, token string) bool {
	key := tripleOf(id)
	if i.tokens[key] != token {
		return false
	}
	delete(i.tokens, key)
	return true
}
