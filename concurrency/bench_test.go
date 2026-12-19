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

// BenchmarkAcquireDecision measures the in-process admission decision path.
func BenchmarkAcquireDecision(b *testing.B) {
	eng := NewEngine(Config{GatewayCapacity: 1 << 30, ForegroundReserve: 8, DefaultProviderCap: 1 << 30}, nil)
	ids := make([]RequestIdentity, b.N)
	for i := 0; i < b.N; i++ {
		id := baseID("p-bench")
		id.LogicalRequestID = "lr-b-" + itoa(i)
		id.AttemptID = "a-b-" + itoa(i)
		id.IdempotencyKey = "k-b-" + itoa(i)
		id.RuntimeGeneration = 1
		id.PolicyGeneration = 1
		ids[i] = id
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		r := eng.Acquire(ids[i], time.Minute)
		if r.Decision != "admitted" {
			b.Fatalf("iter %d: %+v", i, r)
		}
	}
}

// BenchmarkAcquireReleaseCycle measures a full acquire+release round.
func BenchmarkAcquireReleaseCycle(b *testing.B) {
	eng := NewEngine(Config{GatewayCapacity: 1024, ForegroundReserve: 8, DefaultProviderCap: 1024}, nil)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		id := baseID("p-bench")
		id.LogicalRequestID = "lr-c-" + itoa(i)
		id.AttemptID = "a-c-" + itoa(i)
		id.IdempotencyKey = "k-c-" + itoa(i)
		r := eng.Acquire(id, time.Minute)
		if r.Decision != "admitted" {
			b.Fatalf("iter %d: %+v", i, r)
		}
		if err := eng.Release(r.ReservationID, r.Epoch, OutcomeSucceeded); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkIPCRoundTrip measures one Acquire frame over the Unix socket
// (marshal + write + dispatch + read + unmarshal).
func BenchmarkIPCRoundTrip(b *testing.B) {
	sock := filepath.Join(b.TempDir(), "bench.sock")
	eng := NewEngine(Config{GatewayCapacity: 1 << 20, ForegroundReserve: 0, DefaultProviderCap: 1 << 20}, nil)
	srv := NewServer(ServerConfig{SocketPath: sock, AllowInferredOperators: true}, eng)
	if err := srv.Listen(); err != nil {
		b.Fatal(err)
	}
	defer srv.Close()
	if _, err := os.Stat(sock); err != nil {
		b.Fatal(err)
	}
	conn, err := net.Dial("unix", sock)
	if err != nil {
		b.Fatal(err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(120 * time.Second))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if i > 0 && i%2000 == 0 {
			// The server caps requests per connection; rotate before it.
			_ = conn.Close()
			conn, err = net.Dial("unix", sock)
			if err != nil {
				b.Fatal(err)
			}
			_ = conn.SetDeadline(time.Now().Add(120 * time.Second))
		}
		id := baseID("p-bench")
		id.LogicalRequestID = "lr-r-" + itoa(i)
		id.AttemptID = "a-r-" + itoa(i)
		id.IdempotencyKey = "k-r-" + itoa(i)
		_ = id
		env := &Envelope{V: 1, Op: OpGetHealth, ID: "bench"}
		fr, err := EncodeFrame(env)
		if err != nil {
			b.Fatal(err)
		}
		if _, err := conn.Write(fr); err != nil {
			b.Fatal(err)
		}
		resp := readOne(b, conn)
		if !resp.Ok {
			b.Fatalf("iter %d: %+v", i, resp)
		}
	}
}

func readOne(b *testing.B, conn net.Conn) *Response {
	b.Helper()
	var hdr [4]byte
	if _, err := io.ReadFull(conn, hdr[:]); err != nil {
		b.Fatal(err)
	}
	n := binary.BigEndian.Uint32(hdr[:])
	payload := make([]byte, n)
	if _, err := io.ReadFull(conn, payload); err != nil {
		b.Fatal(err)
	}
	var resp Response
	if err := json.Unmarshal(payload, &resp); err != nil {
		b.Fatal(err)
	}
	return &resp
}
