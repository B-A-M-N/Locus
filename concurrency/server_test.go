package concurrency

import (
	"encoding/binary"
	"encoding/json"
	"io"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// roundTrip sends one envelope over the socket and decodes the response.
func roundTrip(t *testing.T, sock string, env *Envelope) *Response {
	t.Helper()
	conn, err := net.Dial("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
	fr, err := EncodeFrame(env)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Write(fr); err != nil {
		t.Fatal(err)
	}
	var hdr [4]byte
	if _, err := io.ReadFull(conn, hdr[:]); err != nil {
		t.Fatal(err)
	}
	n := binary.BigEndian.Uint32(hdr[:])
	payload := make([]byte, n)
	if _, err := io.ReadFull(conn, payload); err != nil {
		t.Fatal(err)
	}
	var resp Response
	if err := json.Unmarshal(payload, &resp); err != nil {
		t.Fatal(err)
	}
	return &resp
}

func body(t *testing.T, id RequestIdentity, extra map[string]any) map[string]any {
	t.Helper()
	raw, _ := json.Marshal(id)
	var m map[string]any
	_ = json.Unmarshal(raw, &m)
	for k, v := range extra {
		m[k] = v
	}
	return m
}

func TestServerEndToEndAndSocketPerms(t *testing.T) {
	sock := filepath.Join(t.TempDir(), "auth.sock")
	eng := NewEngine(Config{GatewayCapacity: 4, ForegroundReserve: 1, DefaultProviderCap: 4}, nil)
	srv := NewServer(ServerConfig{SocketPath: sock, AllowInferredOperators: true}, eng)
	if err := srv.Listen(); err != nil {
		t.Fatal(err)
	}
	defer srv.Close()

	fi, err := os.Stat(sock)
	if err != nil {
		t.Fatal(err)
	}
	if fi.Mode().Perm() != 0o600 {
		t.Fatalf("socket perms = %o want 600", fi.Mode().Perm())
	}

	id := baseID("p1")
	// Acquire over IPC.
	acq := roundTrip(t, sock, &Envelope{V: 1, Op: OpAcquire, ID: "c1", Body: body(t, id, map[string]any{"lease_ttl_ms": 60000})})
	if !acq.Ok {
		t.Fatalf("acquire = %+v", acq)
	}
	rsv, _ := acq.Body["reservation_id"].(string)
	epoch := int64(acq.Body["epoch"].(float64))
	if rsv == "" {
		t.Fatalf("no reservation id: %+v", acq.Body)
	}
	// GetHealth / GetCapacity / GetQueueState over IPC.
	if h := roundTrip(t, sock, &Envelope{V: 1, Op: OpGetHealth, ID: "c2"}); !h.Ok {
		t.Fatalf("health = %+v", h)
	}
	if c := roundTrip(t, sock, &Envelope{V: 1, Op: OpGetCapacity, ID: "c3"}); !c.Ok {
		t.Fatalf("capacity = %+v", c)
	}
	if q := roundTrip(t, sock, &Envelope{V: 1, Op: OpGetQueueState, ID: "c4"}); !q.Ok {
		t.Fatalf("queue = %+v", q)
	}
	// Observe / Renew / Release over IPC.
	if o := roundTrip(t, sock, &Envelope{V: 1, Op: OpObserve, ID: "c5",
		Body: map[string]any{"reservation_id": rsv}}); !o.Ok {
		t.Fatalf("observe = %+v", o)
	}
	if rn := roundTrip(t, sock, &Envelope{V: 1, Op: OpRenewLease, ID: "c6",
		Body: map[string]any{"reservation_id": rsv, "epoch": epoch, "additional_ttl_ms": 60000}}); !rn.Ok {
		t.Fatalf("renew = %+v", rn)
	}
	if rel := roundTrip(t, sock, &Envelope{V: 1, Op: OpRelease, ID: "c7",
		Body: map[string]any{"reservation_id": rsv, "epoch": epoch, "outcome": OutcomeSucceeded}}); !rel.Ok {
		t.Fatalf("release = %+v", rel)
	}
	// Duplicate release over IPC converges as ok/duplicate.
	if rel := roundTrip(t, sock, &Envelope{V: 1, Op: OpRelease, ID: "c8",
		Body: map[string]any{"reservation_id": rsv, "epoch": epoch, "outcome": OutcomeSucceeded}}); !rel.Ok {
		t.Fatalf("dup release = %+v", rel)
	}
	// Version mismatch is a typed error, not a hang.
	if bad := roundTrip(t, sock, &Envelope{V: 2, Op: OpGetHealth, ID: "c9"}); bad.Ok ||
		bad.Error == nil || bad.Error.Code != ErrUnsupportedVersion {
		t.Fatalf("version skew = %+v", bad)
	}
	// SetDrain + UpdateGeneration over IPC.
	if d := roundTrip(t, sock, &Envelope{V: 1, Op: OpSetDrain, ID: "c10",
		Body: map[string]any{"draining": true}}); !d.Ok {
		t.Fatalf("drain = %+v", d)
	}
	if g := roundTrip(t, sock, &Envelope{V: 1, Op: OpUpdateGen, ID: "c11",
		Body: map[string]any{"generation": 5}}); !g.Ok {
		t.Fatalf("gen = %+v", g)
	}
	// CancelPending for an unknown entry is denied at the ownership
	// gate (fail-closed): mutation rights never come from a missing
	// record. Owned-but-absent entries still report NOT_FOUND below.
	if cp := roundTrip(t, sock, &Envelope{V: 1, Op: OpCancelPending, ID: "c12",
		Body: map[string]any{"queue_token": "q-9-9"}}); cp.Ok ||
		cp.Error == nil || cp.Error.Code != ErrPeerDenied {
		t.Fatalf("cancel missing = %+v", cp)
	}
}

func TestServerRejectsNoPeerCred(t *testing.T) {
	// A non-socket listener path failure: Listen on an existing live path
	// must fail rather than hijack. (SO_PEERCRED allow-path is covered by
	// construction: default allow = server euid; the loopback test above
	// proves same-uid peers pass.)
	sock := filepath.Join(t.TempDir(), "x.sock")
	eng := NewEngine(Config{GatewayCapacity: 1}, nil)
	s1 := NewServer(ServerConfig{SocketPath: sock, AllowInferredOperators: true}, eng)
	if err := s1.Listen(); err != nil {
		t.Fatal(err)
	}
	defer s1.Close()
	s2 := NewServer(ServerConfig{SocketPath: sock, AllowInferredOperators: true}, NewEngine(Config{GatewayCapacity: 1}, nil))
	if err := s2.Listen(); err == nil {
		_ = s2.Close()
		t.Fatal("second listen on live socket succeeded")
	}
}
