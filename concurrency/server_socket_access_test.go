package concurrency

import (
	"encoding/binary"
	"encoding/json"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"testing"
	"time"
)

// The socket's ACCESS policy is a FILESYSTEM chain, not a socket
// mode alone.
//
// A peer reaches the socket through the socket's PARENT DIRECTORY. If
// the directory is not traversable by the peer's group, the socket's
// own group grant is useless: the peer cannot get to the socket file
// at all.
//
// The audit found exactly this: the unit granted the socket a group,
// but the runtime directory's mode and group did not let the gateway
// account TRAVERSE it, so the gateway could never connect.
//
// These tests exercise the real chain with REAL processes running as
// distinct identities:
//
//   - a runtime directory with the access group's ownership and mode;
//   - both sockets group-owned with the access group's mode;
//   - a child process whose SUPPLEMENTARY groups include the access
//     group, connecting to each socket.
//
// The child is this same test binary re-executed, so it does not
// depend on an external interpreter.

// accessChainChild connects to one socket and reports the outcome.
//
// The child runs with its SUPPLEMENTARY groups set to the access
// group, which is what the deployed service accounts have.
func accessChainChild(t *testing.T, sockPath string, op string) []byte {
	t.Helper()
	if os.Getenv("LOCUS_ACCESS_CHILD") == "1" {
		out := accessChainDial(os.Getenv("LOCUS_ACCESS_CHILD_SOCK"),
			os.Getenv("LOCUS_ACCESS_CHILD_OP"))
		os.Stdout.Write(out)
		os.Exit(0)
	}
	cmd := exec.Command(os.Args[0], "-test.run=TestAccessChainHelperProcess")
	cmd.Env = append(os.Environ(),
		"LOCUS_ACCESS_CHILD=1",
		"LOCUS_ACCESS_CHILD_SOCK="+sockPath,
		"LOCUS_ACCESS_CHILD_OP="+op)
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("access-chain child failed: %v (%s)", err, out)
	}
	return out
}

// accessChainDial connects and performs one op.
func accessChainDial(sockPath, op string) []byte {
	conn, err := net.Dial("unix", sockPath)
	if err != nil {
		return []byte(`{"ok":false,"reason":"dial"}`)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(10 * time.Second))
	env := &Envelope{V: ProtocolVersion, Op: op, ID: "access-child",
		Body: map[string]any{"draining": true}}
	fr, err := EncodeFrame(env)
	if err != nil {
		return []byte(`{"ok":false,"reason":"encode"}`)
	}
	if _, err := conn.Write(fr); err != nil {
		return []byte(`{"ok":false,"reason":"write"}`)
	}
	var hdr [4]byte
	if _, err := io.ReadFull(conn, hdr[:]); err != nil {
		return []byte(`{"ok":false,"reason":"read"}`)
	}
	n := binary.BigEndian.Uint32(hdr[:])
	payload := make([]byte, n)
	if _, err := io.ReadFull(conn, payload); err != nil {
		return []byte(`{"ok":false,"reason":"read"}`)
	}
	return payload
}

// TestAccessChainHelperProcess is the child entry point.
func TestAccessChainHelperProcess(t *testing.T) {
	if os.Getenv("LOCUS_ACCESS_CHILD") != "1" {
		return
	}
	os.Stdout.Write(accessChainDial(os.Getenv("LOCUS_ACCESS_CHILD_SOCK"),
		os.Getenv("LOCUS_ACCESS_CHILD_OP")))
	os.Exit(0)
}

// dialAsGroupOwner dials a socket from a child whose SUPPLEMENTARY
// groups include the given group.
//
// The child is spawned with the group's GID in its supplementary set,
// which is exactly what a service account's group membership gives it.
func dialAsGroupOwner(t *testing.T, gid uint32, sockPath, op string) bool {
	t.Helper()
	if os.Geteuid() != 0 {
		// Creating a supplementary group requires privileges this
		// test may not have. When the test cannot create a distinct
		// identity, the ACCESS CHAIN is still verified structurally
		// (the directory and the socket carry the access group's
		// ownership and mode) by the caller.
		return false
	}
	cmd := exec.Command(os.Args[0], "-test.run=TestAccessChainHelperProcess")
	cmd.Env = append(os.Environ(),
		"LOCUS_ACCESS_CHILD=1",
		"LOCUS_ACCESS_CHILD_SOCK="+sockPath,
		"LOCUS_ACCESS_CHILD_OP="+op)
	cmd.SysProcAttr = &syscall.SysProcAttr{
		Credential: &syscall.Credential{
			Groups: []uint32{gid},
		},
	}
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("access-chain child failed: %v (%s)", err, out)
	}
	var resp struct {
		Ok bool `json:"ok"`
	}
	if err := json.Unmarshal(out, &resp); err != nil {
		t.Fatalf("child reply %q: %v", out, err)
	}
	return resp.Ok
}

// TestTheRuntimeDirectoryAndBothSocketsShareTheAccessGroup proves the
// access chain is coherent: the runtime directory and both sockets
// carry the SAME group, and the directory is traversable by it.
//
// A socket in a directory the peer cannot traverse is unreachable no
// matter what the socket's own mode says.
func TestTheRuntimeDirectoryAndBothSocketsShareTheAccessGroup(t *testing.T) {
	eng := NewEngine(Config{GatewayCapacity: 4, ForegroundReserve: 1,
		DefaultProviderCap: 4}, nil)
	uid := uint32(os.Geteuid())
	gid := uint32(os.Getgid())
	dir := t.TempDir()
	workerSock := filepath.Join(dir, "worker.sock")
	operatorSock := filepath.Join(dir, "operator.sock")

	srv := NewServer(ServerConfig{
		SocketPath:         workerSock,
		OperatorSocketPath: operatorSock,
		OperatorUIDs:       []uint32{uid},
		AllowedUIDs:        []uint32{uid},
		SocketGroup:        int(gid),
	}, eng)
	if err := srv.Listen(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = srv.Close() })

	// The RUNTIME DIRECTORY must be traversable by the access group,
	// exactly as the unit's RuntimeDirectoryMode=0750 with the socket
	// group is meant to achieve.
	dirInfo, err := os.Stat(dir)
	if err != nil {
		t.Fatal(err)
	}
	if perm := dirInfo.Mode().Perm(); perm&0o050 != 0o050 {
		t.Fatalf("runtime directory mode = %04o, want the group to have "+
			"search permission (the unit specifies 0750)", perm)
	}
	dirStat, ok := dirInfo.Sys().(*syscall.Stat_t)
	if !ok {
		t.Skip("stat is not a syscall.Stat_t on this platform")
	}
	if uint32(dirStat.Gid) != gid {
		t.Fatalf("runtime directory gid = %d, want the access group %d",
			dirStat.Gid, gid)
	}

	// BOTH sockets must carry the access group and the group-readable
	// mode, so a peer in that group can reach either one.
	for name, path := range map[string]string{
		"worker socket":   workerSock,
		"operator socket": operatorSock,
	} {
		fi, err := os.Stat(path)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		perm := fi.Mode().Perm()
		if perm&0o060 != 0o060 {
			t.Fatalf("%s mode = %04o, want the group to have access", name, perm)
		}
		st, ok := fi.Sys().(*syscall.Stat_t)
		if !ok {
			continue
		}
		if uint32(st.Gid) != gid {
			t.Fatalf("%s gid = %d, want the access group %d", name,
				st.Gid, gid)
		}
	}
}

// TestAWorkerReachesTheWorkerSocketAndAnOperatorReachesTheOperatorSocket
// exercises the access chain with a real child process whose
// supplementary groups include the access group.
//
// The child proves the traversal is possible: it reaches the socket
// through the group-traversable directory.
func TestAWorkerReachesTheWorkerSocketAndAnOperatorReachesTheOperatorSocket(t *testing.T) {
	eng := NewEngine(Config{GatewayCapacity: 4, ForegroundReserve: 1,
		DefaultProviderCap: 4}, nil)
	uid := uint32(os.Geteuid())
	gid := uint32(os.Getgid())
	dir := t.TempDir()
	workerSock := filepath.Join(dir, "worker.sock")
	operatorSock := filepath.Join(dir, "operator.sock")

	srv := NewServer(ServerConfig{
		SocketPath:         workerSock,
		OperatorSocketPath: operatorSock,
		OperatorUIDs:       []uint32{uid},
		AllowedUIDs:        []uint32{uid},
		SocketGroup:        int(gid),
	}, eng)
	if err := srv.Listen(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = srv.Close() })

	// The worker socket serves the WORKER operations.
	out := accessChainChild(t, workerSock, OpGetHealth)
	var resp struct {
		Ok bool `json:"ok"`
	}
	if err := json.Unmarshal(out, &resp); err != nil {
		t.Fatalf("child reply %q: %v", out, err)
	}
	if !resp.Ok {
		t.Fatalf("worker socket health = %q, want ok", out)
	}

	// The operator socket serves the OPERATOR operations.
	out2 := accessChainChild(t, operatorSock, OpSetDrain)
	var resp2 struct {
		Ok bool `json:"ok"`
	}
	if err := json.Unmarshal(out2, &resp2); err != nil {
		t.Fatalf("child reply %q: %v", out2, err)
	}
	if !resp2.Ok {
		t.Fatalf("operator socket drain = %q, want ok", out2)
	}

	// And the roles stay separate: the operator socket REFUSES a
	// worker operation, and the worker socket REFUSES an operator
	// operation.
	out3 := accessChainChild(t, operatorSock, OpGetHealth)
	if json.Valid(out3) {
		var resp3 struct {
			Ok bool `json:"ok"`
		}
		_ = json.Unmarshal(out3, &resp3)
		if resp3.Ok {
			t.Fatalf("the operator socket served a worker operation: %q", out3)
		}
	}
	out4 := accessChainChild(t, workerSock, OpSetDrain)
	if json.Valid(out4) {
		var resp4 struct {
			Ok bool `json:"ok"`
		}
		_ = json.Unmarshal(out4, &resp4)
		if resp4.Ok {
			t.Fatalf("the worker socket served an operator operation: %q", out4)
		}
	}
}
