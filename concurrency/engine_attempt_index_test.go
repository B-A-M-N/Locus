package concurrency

import "testing"

func TestQueueAttemptIndexRestoreAndExactTicketRemoval(t *testing.T) {
	id := baseID("provider")
	id.LogicalRequestID = "logical"
	id.AttemptID = "attempt"

	var index queueAttemptIndex
	if !index.restore(&id, "ticket-current") {
		t.Fatal("first recovered ticket was not indexed")
	}
	if index.restore(&id, "ticket-duplicate") {
		t.Fatal("recovery accepted a second ticket for the same attempt")
	}
	if index.remove(&id, "ticket-stale") {
		t.Fatal("stale ticket removed the current attempt binding")
	}
	if got, ok := index.lookup(&id); !ok || got != "ticket-current" {
		t.Fatalf("current binding = %q, %v; want ticket-current", got, ok)
	}
	if !index.remove(&id, "ticket-current") {
		t.Fatal("exact ticket removal failed")
	}
	if _, ok := index.lookup(&id); ok {
		t.Fatal("exact ticket removal left a live binding")
	}
}
