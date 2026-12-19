package concurrency

import (
	"testing"
	"time"
)

// The worker-ownership index must not grow without bound, but the
// reclamation must NOT break the idempotency contract: within the
// replay window a duplicate release by the SAME worker is still
// idempotent success, not a PEER_DENIED refusal.
//
// So a binding is marked terminal when the selector settles, and is
// reclaimed only once it has been terminal for longer than the replay
// window.

func TestOwnMarkTerminalKeepsBindingInsideTheReplayWindow(t *testing.T) {
	srv := NewServer(ServerConfig{}, NewEngine(Config{GatewayCapacity: 4}, nil))
	worker := peerKey{uid: 1000, pid: 2000}

	srv.ownRecord(worker, ownRes, "rsv-1")
	srv.ownMarkTerminal(worker, ownRes, "rsv-1")

	// Inside the replay window the binding still resolves.
	if !srv.ownCheck(worker, ownRes, "rsv-1") {
		t.Fatal("a terminal binding must survive the replay window")
	}
	srv.ownMu.Lock()
	size := len(srv.owner)
	srv.ownMu.Unlock()
	if size != 1 {
		t.Fatalf("owner index size = %d, want 1", size)
	}
}

func TestOwnReclaimDropsBindingsPastTheReplayWindow(t *testing.T) {
	srv := NewServer(ServerConfig{}, NewEngine(Config{GatewayCapacity: 4}, nil))
	worker := peerKey{uid: 1000, pid: 2000}

	srv.ownRecord(worker, ownRes, "rsv-1")
	srv.ownMarkTerminal(worker, ownRes, "rsv-1")
	// Age the terminal marker past the retention window.
	srv.ownMu.Lock()
	srv.owner[ownKey(ownRes, "rsv-1")].terminalAt =
		time.Now().Add(-ownReplayRetention - time.Minute)
	srv.ownMu.Unlock()

	// Registering a new selector reclaims the aged binding.
	srv.ownRecord(worker, ownRes, "rsv-2")
	srv.ownMu.Lock()
	size := len(srv.owner)
	srv.ownMu.Unlock()
	if size != 1 {
		t.Fatalf("owner index size = %d, want 1 (the aged binding reclaimed)", size)
	}
	if srv.ownCheck(worker, ownRes, "rsv-1") {
		t.Fatal("an aged terminal binding must be reclaimed")
	}
}

func TestOwnReclaimNeverDropsALiveBinding(t *testing.T) {
	srv := NewServer(ServerConfig{}, NewEngine(Config{GatewayCapacity: 4}, nil))
	worker := peerKey{uid: 1000, pid: 2000}

	// A LIVE binding (never marked terminal) is never reclaimed, even
	// when the index is under pressure.
	srv.ownRecord(worker, ownRes, "rsv-live")
	srv.ownMu.Lock()
	srv.owner[ownKey(ownRes, "rsv-live")].terminalAt = time.Time{}
	srv.ownMu.Unlock()
	for i := 0; i < 10; i++ {
		srv.ownRecord(worker, ownRes, string(rune('a'+i))+"x")
	}
	if !srv.ownCheck(worker, ownRes, "rsv-live") {
		t.Fatal("a live binding must never be reclaimed")
	}
}

func TestOwnReleaseAllDropsOnlyThatWorkersBindings(t *testing.T) {
	srv := NewServer(ServerConfig{}, NewEngine(Config{GatewayCapacity: 4}, nil))
	mine := peerKey{uid: 1000, pid: 2000}
	theirs := peerKey{uid: 1000, pid: 3000}

	srv.ownRecord(mine, ownRes, "rsv-mine")
	srv.ownRecord(theirs, ownRes, "rsv-theirs")

	srv.ownReleaseAll(mine)

	if srv.ownCheck(mine, ownRes, "rsv-mine") {
		t.Fatal("the worker's own binding must be dropped")
	}
	if !srv.ownCheck(theirs, ownRes, "rsv-theirs") {
		t.Fatal("another worker's binding must survive")
	}
}
