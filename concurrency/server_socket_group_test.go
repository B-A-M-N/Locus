package concurrency

import (
	"os"
	"testing"
)

// The control socket's access policy must be EXPLICIT.
//
// The socket is 0600 by default: only the owner (and root) can
// connect. A gateway running under a different, non-root service
// identity could then never reach the authority -- the daemon would
// start, publish its socket, and the gateway would fail every call.
//
// With a socket group configured, the socket is 0660 owner:group, so
// an authorized peer in that group can REACH it. The group grants
// ACCESS only: what each peer may DO is still decided by the peer
// authorization (AllowedUIDs / OperatorUIDs).

func TestSocketIsOwnerOnlyWithoutAGroup(t *testing.T) {
	eng := NewEngine(Config{GatewayCapacity: 4}, nil)
	_, sock := startDispatchServer(t, eng, ServerConfig{
		AllowInferredOperators: true,
	})
	fi, err := os.Stat(sock)
	if err != nil {
		t.Fatal(err)
	}
	if perm := fi.Mode().Perm(); perm != 0o600 {
		t.Fatalf("socket mode = %04o, want 0600 (owner only)", perm)
	}
}

func TestSocketGrantsTheConfiguredGroup(t *testing.T) {
	eng := NewEngine(Config{GatewayCapacity: 4}, nil)
	// The daemon's own GID: granting it proves the group path is
	// applied without needing a second account on the host.
	gid := os.Getgid()
	_, sock := startDispatchServer(t, eng, ServerConfig{
		AllowInferredOperators: true,
		SocketGroup:            gid,
	})
	fi, err := os.Stat(sock)
	if err != nil {
		t.Fatal(err)
	}
	perm := fi.Mode().Perm()
	// The owner keeps full access.
	if perm&0o600 != 0o600 {
		t.Fatalf("socket mode = %04o, want the owner to keep access", perm)
	}
	// The GROUP gains access, so an authorized non-root peer can
	// reach the authority.
	if perm&0o060 != 0o060 {
		t.Fatalf("socket mode = %04o, want the configured group to have "+
			"access", perm)
	}
	// "other" NEVER gains access.
	if perm&0o007 != 0 {
		t.Fatalf("socket mode = %04o, other must never have access", perm)
	}
}
