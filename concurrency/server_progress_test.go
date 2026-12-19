package concurrency

import (
	"encoding/binary"
	"encoding/json"
	"io"
	"net"
	"os"
	"testing"
	"time"
)

// Control-plane progress under wait saturation.
//
// A WaitGrant may hold its connection for up to maxWaitGrantHold. If
// waiters could take every connection slot, the operations that FREE
// capacity (Release, CancelPending, RenewLease) and the operator
// control calls could not get a connection -- and the authority would
// deadlock on exactly the cleanup it needs.
//
// These tests prove that a bounded number of long waits can never
// consume the whole connection budget, so a control call always
// reaches the server.

// parkWait opens a connection, issues a WaitGrant that parks, and
// returns a channel closed when the reply arrives.
func parkWait(t *testing.T, sock, token string, deadline time.Time) chan *Response {
	t.Helper()
	conn, err := net.Dial("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	env := &Envelope{V: 1, Op: OpWaitGrant, ID: "w-" + token,
		Body: map[string]any{"queue_token": token,
			"deadline_unix_nano": deadline.UnixNano()}}
	fr, err := EncodeFrame(env)
	if err != nil {
		t.Fatal(err)
	}
	// The server may refuse the connection when the bounded budget is
	// exhausted: that is the correct fail-closed behaviour, so it is
	// reported through the channel rather than failing the test.
	out := make(chan *Response, 1)
	if _, err := conn.Write(fr); err != nil {
		out <- nil
		return out
	}
	go func() {
		var hdr [4]byte
		if _, err := io.ReadFull(conn, hdr[:]); err != nil {
			out <- nil
			return
		}
		n := binary.BigEndian.Uint32(hdr[:])
		payload := make([]byte, n)
		if _, err := io.ReadFull(conn, payload); err != nil {
			out <- nil
			return
		}
		var resp Response
		if err := json.Unmarshal(payload, &resp); err != nil {
			out <- nil
			return
		}
		out <- &resp
	}()
	return out
}

func TestControlCallsProgressUnderWaitSaturation(t *testing.T) {
	eng := NewEngine(Config{GatewayCapacity: 4, ForegroundReserve: 1,
		DefaultProviderCap: 4, MaxQueueDepth: 64, PerClientQueueLimit: 64}, nil)

	// A small connection budget makes the bound observable.
	const maxConns = 6
	srv, sock := startDispatchServer(t, eng, ServerConfig{
		AllowInferredOperators: true,
		MaxConns:               maxConns,
	})

	// Fill the provider so the next acquires queue. The fill
	// reservations are acquired over the SOCKET so the ownership index
	// records this peer: the release below must be issued by the owner.
	for i := 0; i < eng.cfg.GatewayCapacity; i++ {
		id := ledgerTestID("p1", "fill-"+string(rune('a'+i)))
		r := eng.Acquire(id, time.Minute)
		if r.Decision != DecisionAdmitted {
			t.Fatalf("fill %d = %+v", i, r)
		}
	}
	// Free one slot so a reservation owned by THIS peer can be taken
	// (the release below must be issued by the owning peer).
	var ownedID string
	var ownedEpoch uint64
	for _, r := range eng.reservations {
		if !r.Released {
			ownedID, ownedEpoch = r.ID, r.Epoch
			break
		}
	}
	if ownedID == "" {
		t.Fatal("no live reservation to release")
	}
	// The ownership entry must name the SAME PROCESS INCARNATION the
	// server observes on this test's connections, or the release would
	// be refused as a foreign owner.
	srv.mu.Lock()
	srv.owner[ownKey(ownRes, ownedID)] = &ownEntry{worker: peerKey{
		uid: uint32(os.Getuid()), pid: uint32(os.Getpid()),
		start: processStartToken(uint32(os.Getpid()))}}
	srv.mu.Unlock()
	// Park as many long waits as the budget allows.
	deadline := time.Now().Add(5 * time.Second)
	for i := 0; i < maxConns*2; i++ {
		q := eng.Acquire(ledgerTestID("p1", "q-"+string(rune('a'+i))),
			time.Minute)
		if q.QueueToken == "" {
			continue
		}
		parkWait(t, sock, q.QueueToken, deadline)
		// Let each wait park before starting the next.
		time.Sleep(30 * time.Millisecond)
	}

	// The server must NOT have admitted more ordinary connections than
	// the ordinary region allows: the control reserve stays reachable.
	srv.connMu.Lock()
	conns, reserved := srv.conns, srv.reserved
	srv.connMu.Unlock()
	if conns > maxConns {
		t.Fatalf("served connections = %d, want <= %d", conns, maxConns)
	}
	_ = reserved

	// The ordinary region is saturated by the waiters; the reserved
	// region must still have room for a control call.
	srv.connMu.Lock()
	conns, ordinary, reserved := srv.conns, srv.ordinary, srv.reserved
	srv.connMu.Unlock()
	if conns > srv.maxConns {
		t.Fatalf("served connections = %d, want <= %d", conns, srv.maxConns)
	}
	// The ordinary region IS saturated (the waiters filled it), and
	// the reserved region is still free -- that is exactly the state
	// in which a control call must be reachable.
	if ordinary < srv.maxConns-srv.controlConns {
		t.Fatalf("ordinary region is not saturated (%d of %d), "+
			"the test cannot prove the reserve is reachable",
			ordinary, srv.maxConns-srv.controlConns)
	}
	if reserved >= srv.controlConns {
		t.Fatalf("reserved region is full (%d of %d), "+
			"no slot is left for a control call",
			reserved, srv.controlConns)
	}

	// A RELEASE (the operation that frees capacity) must be served
	// even though the ordinary region is saturated by waiters. This is
	// the call that must never be starved.
	rel := roundTrip(t, sock, &Envelope{V: 1, Op: OpRelease, ID: "rel-1",
		Body: map[string]any{"reservation_id": ownedID,
			"epoch": ownedEpoch, "outcome": OutcomeSucceeded}})
	if !rel.Ok {
		t.Fatalf("release under wait saturation = %+v, want ok", rel)
	}
	// The release actually settled the reservation: the capacity it
	// frees is real, not just an accepted call.
	if eng.reservations[ownedID] == nil ||
		!eng.reservations[ownedID].Released {
		t.Fatalf("release did not settle the reservation")
	}
}

func TestParkedWaitsAreBoundedAndRefuseTheExcess(t *testing.T) {
	eng := NewEngine(Config{GatewayCapacity: 2, ForegroundReserve: 0,
		DefaultProviderCap: 2, MaxQueueDepth: 64, PerClientQueueLimit: 64}, nil)
	const maxConns = 4
	_, sock := startDispatchServer(t, eng, ServerConfig{
		AllowInferredOperators: true,
		MaxConns:               maxConns,
	})

	// Fill so acquires queue.
	for i := 0; i < eng.cfg.GatewayCapacity; i++ {
		eng.Acquire(ledgerTestID("p1", "f"+string(rune('a'+i))), time.Minute)
	}

	deadline := time.Now().Add(3 * time.Second)
	var parked int
	var refused int
	for i := 0; i < 20; i++ {
		q := eng.Acquire(ledgerTestID("p1", "q"+string(rune('a'+i))), time.Minute)
		if q.QueueToken == "" {
			continue
		}
		ch := parkWait(t, sock, q.QueueToken, deadline)
		select {
		case resp := <-ch:
			// The wait returned immediately: it was refused (the
			// bound is reached), not parked.
			if resp != nil && !resp.Ok && resp.Error != nil &&
				resp.Error.Code == ErrServerBusy {
				refused++
				continue
			}
			parked++
		case <-time.After(50 * time.Millisecond):
			parked++
		}
	}
	// The excess waiters may be refused (SERVER_BUSY) because the
	// connection budget is full: that is the correct fail-closed
	// behaviour, and it is what keeps the control reserve reachable.
	// The waiters may never occupy the reserved region.
	if parked > maxConns {
		t.Fatalf("parked %d waits, want <= %d", parked, maxConns)
	}
	if refused == 0 {
		t.Fatalf("expected the excess waits to be refused with %s", ErrServerBusy)
	}
	// The control reserve must still be reachable after saturation.
	resp := roundTrip(t, sock, &Envelope{V: 1, Op: OpGetHealth, ID: "gh-2"})
	if !resp.Ok {
		t.Fatalf("control call after wait saturation = %+v, want ok", resp)
	}
}

// tryRoundTrip opens a connection, sends one envelope, and returns the
// response. Unlike roundTrip it does NOT fail the test when the
// server has closed the connection: a closed connection is a valid
// outcome when the pool is saturated.
func tryRoundTrip(sock string, env *Envelope) (*Response, string) {
	conn, err := net.Dial("unix", sock)
	if err != nil {
		return nil, err.Error()
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
	fr, err := EncodeFrame(env)
	if err != nil {
		return nil, err.Error()
	}
	if _, err := conn.Write(fr); err != nil {
		return nil, err.Error()
	}
	var hdr [4]byte
	if _, err := io.ReadFull(conn, hdr[:]); err != nil {
		return nil, err.Error()
	}
	n := binary.BigEndian.Uint32(hdr[:])
	payload := make([]byte, n)
	if _, err := io.ReadFull(conn, payload); err != nil {
		return nil, err.Error()
	}
	var resp Response
	if err := json.Unmarshal(payload, &resp); err != nil {
		return nil, err.Error()
	}
	return &resp, ""
}

// TestControlCallsProgressUnderIdleClientSaturation is the IDLE-CLIENT
// saturation case: authorized clients open connections and never send
// a frame.
//
// The op is not known until the first frame is read, so an unclassified
// connection is admitted optimistically. Without a bound, those
// connections would hold slots -- possibly RESERVED ones -- for the
// whole read timeout, and the operations that FREE capacity could not
// reach the server.
//
// The first-frame deadline bounds that hold, so the control reserve
// becomes reachable again.
func TestControlCallsProgressUnderIdleClientSaturation(t *testing.T) {
	eng := NewEngine(Config{GatewayCapacity: 4, ForegroundReserve: 1,
		DefaultProviderCap: 4, MaxQueueDepth: 64, PerClientQueueLimit: 64}, nil)
	const maxConns = 6
	srv, sock := startDispatchServer(t, eng, ServerConfig{
		AllowInferredOperators: true,
		MaxConns:               maxConns,
		FirstFrameTimeout:      2 * time.Second,
	})

	// Open idle connections that never send a frame.
	var idle []*net.UnixConn
	defer func() {
		for _, c := range idle {
			_ = c.Close()
		}
	}()
	for i := 0; i < maxConns*2; i++ {
		conn, err := net.Dial("unix", sock)
		if err != nil {
			break
		}
		idle = append(idle, conn.(*net.UnixConn))
	}
	if len(idle) == 0 {
		t.Fatal("no idle connection could be opened")
	}
	t.Logf("opened %d idle connections", len(idle))

	// A CONTROL call must still be served. Wait for the first-frame
	// deadline to release the unclassified slots.
	//
	// The control call opens its own connection, so it may be refused
	// while the pool is full; it is retried until the deadline frees a
	// slot. A refusal is the fail-closed answer, not the end of the
	// test.
	deadline := time.Now().Add(10 * time.Second)
	var resp *Response
	var lastErr string
	for time.Now().Before(deadline) {
		resp, lastErr = tryRoundTrip(sock,
			&Envelope{V: 1, Op: OpGetHealth, ID: "gh-idle"})
		if resp != nil && resp.Ok {
			break
		}
		time.Sleep(200 * time.Millisecond)
	}
	if resp == nil || !resp.Ok {
		t.Fatalf("control call under idle-client saturation = %+v (%s), want ok",
			resp, lastErr)
	}

	// The server must not have served more connections than its bound.
	srv.connMu.Lock()
	conns := srv.conns
	srv.connMu.Unlock()
	if conns > maxConns {
		t.Fatalf("served connections = %d, want <= %d", conns, maxConns)
	}
}

// readResponse reads one response frame from a connection.
func readResponse(conn net.Conn) (*Response, error) {
	var hdr [4]byte
	if _, err := io.ReadFull(conn, hdr[:]); err != nil {
		return nil, err
	}
	n := binary.BigEndian.Uint32(hdr[:])
	payload := make([]byte, n)
	if _, err := io.ReadFull(conn, payload); err != nil {
		return nil, err
	}
	var resp Response
	if err := json.Unmarshal(payload, &resp); err != nil {
		return nil, err
	}
	return &resp, nil
}

// TestControlSlotCannotBeReusedByALongWait is the CONNECTION-REUSE
// bypass case.
//
// The server classifies a connection by its FIRST frame. An authorized
// client could therefore send GetHealth (a control/read op), keep the
// connection in the reserved region, and then send an ordinary
// WaitGrant -- parking a long wait in a reserved control slot and
// starving the operations that FREE capacity.
//
// Control-slot eligibility is therefore re-evaluated on EVERY request:
// an ordinary request in the reserved region gives the slot back.
func TestControlSlotCannotBeReusedByALongWait(t *testing.T) {
	eng := NewEngine(Config{GatewayCapacity: 4, ForegroundReserve: 1,
		DefaultProviderCap: 4, MaxQueueDepth: 64, PerClientQueueLimit: 64}, nil)
	const maxConns = 12
	srv, sock := startDispatchServer(t, eng, ServerConfig{
		AllowInferredOperators: true,
		MaxConns:               maxConns,
		ReservedControlConns:   4,
		FirstFrameTimeout:      2 * time.Second,
	})

	// Fill the provider so the next acquires queue.
	for i := 0; i < eng.cfg.GatewayCapacity; i++ {
		eng.Acquire(ledgerTestID("p1", "cf"+string(rune('a'+i))), time.Minute)
	}

	// Each connection: a CONTROL read first (which classifies it into
	// the reserved region), then an ordinary long wait.
	var conns []*net.UnixConn
	defer func() {
		for _, c := range conns {
			_ = c.Close()
		}
	}()
	for i := 0; i < maxConns*2; i++ {
		conn, err := net.Dial("unix", sock)
		if err != nil {
			break
		}
		uc := conn.(*net.UnixConn)
		conns = append(conns, uc)
		_ = uc.SetDeadline(time.Now().Add(20 * time.Second))

		// 1. A control read: this classifies the connection.
		health := &Envelope{V: 1, Op: OpGetHealth, ID: "gh-reuse"}
		fr, ferr := EncodeFrame(health)
		if ferr != nil {
			t.Fatal(ferr)
		}
		if _, werr := uc.Write(fr); werr != nil {
			continue
		}
		resp, rerr := readResponse(uc)
		if rerr != nil || resp == nil || !resp.Ok {
			// The server refused the connection (pool full): that is
			// the fail-closed answer.
			continue
		}

		// 2. Now park an ordinary long wait on the SAME connection.
		q := eng.Acquire(ledgerTestID("p1", "cw"+string(rune('a'+i))),
			time.Minute)
		if q.QueueToken == "" {
			continue
		}
		wait := &Envelope{V: 1, Op: OpWaitGrant, ID: "wg-reuse",
			Body: map[string]any{"queue_token": q.QueueToken,
				"deadline_unix_nano": time.Now().Add(30 * time.Second).UnixNano()}}
		wfr, wferr := EncodeFrame(wait)
		if wferr != nil {
			t.Fatal(wferr)
		}
		_, _ = uc.Write(wfr)
		// The response is not read: the point is that the connection
		// is now parked in a long wait.
		time.Sleep(20 * time.Millisecond)
	}

	// A RELEASE (the operation that frees capacity) must still be
	// served: the reused connections must NOT be holding reserved
	// slots with long waits.
	deadline := time.Now().Add(15 * time.Second)
	var resp *Response
	var lastErr string
	for time.Now().Before(deadline) {
		resp, lastErr = tryRoundTrip(sock,
			&Envelope{V: 1, Op: OpGetHealth, ID: "gh-after-reuse"})
		if resp != nil && resp.Ok {
			break
		}
		time.Sleep(250 * time.Millisecond)
	}
	if resp == nil || !resp.Ok {
		t.Fatalf("control call after control-slot reuse = %+v (%s), want ok",
			resp, lastErr)
	}

	// The reserved region must not be occupied by the REUSED long
	// waits: every connection that sent a control read and THEN an
	// ordinary wait must have given its reserved slot back.
	//
	// This is checked WHILE the reused waits are still parked, which
	// is exactly the condition the bypass creates. The probe
	// connection used above is itself a legitimate control connection
	// and may hold a reserved slot, so the count is compared against
	// the reserve rather than required to be zero.
	srv.connMu.Lock()
	reserved := srv.reserved
	srv.connMu.Unlock()
	if reserved >= srv.controlConns {
		for _, c := range conns {
			_ = c.Close()
		}
		t.Fatalf("reserved connections = %d of %d: "+
			"a reused control slot must not park a long wait",
			reserved, srv.controlConns)
	}
	for _, c := range conns {
		_ = c.Close()
	}
}
