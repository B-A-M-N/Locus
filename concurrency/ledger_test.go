package concurrency

import (
	"encoding/binary"
	"encoding/json"
	"hash/crc32"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// ledgerTestConfig is a small deterministic authority for ledger tests.
func ledgerTestConfig() Config {
	return Config{
		GatewayCapacity: 4, ForegroundReserve: 0,
		DefaultProviderCap: 4, MaxQueueDepth: 8, PerClientQueueLimit: 8,
	}
}

// ledgerTestID returns an identity with unique logical/attempt/idem keys.
func ledgerTestID(provider, suffix string) RequestIdentity {
	id := baseID(provider)
	id.LogicalRequestID = "lr-" + suffix
	id.AttemptID = "a-" + suffix
	id.IdempotencyKey = "k-" + suffix
	return id
}

// attachTempLedger creates an engine with a fresh ledger in a temp dir.
func attachTempLedger(t *testing.T, cfg Config, now func() time.Time) (*Engine, string) {
	t.Helper()
	eng := NewEngine(cfg, now)
	path := filepath.Join(t.TempDir(), "wal")
	l, err := OpenLedger(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := eng.AttachLedger(l); err != nil {
		t.Fatal(err)
	}
	return eng, path
}

type rawLedgerRecord struct {
	offset int64
	rec    LedgerRecord
}

// readLedgerFile parses every complete frame, verifying the per-record
// checksum and that each Seq equals its byte offset.
func readLedgerFile(t *testing.T, path string) []rawLedgerRecord {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var out []rawLedgerRecord
	off := 0
	for off < len(raw) {
		if len(raw)-off < 8 {
			t.Fatalf("truncated frame at offset %d (file %d bytes)", off, len(raw))
		}
		length := int(binary.BigEndian.Uint32(raw[off:]))
		if off+8+length > len(raw) {
			t.Fatalf("frame at %d overruns file", off)
		}
		payload := raw[off+4 : off+4+length]
		if got, want := crc32.ChecksumIEEE(payload), binary.BigEndian.Uint32(raw[off+4+length:]); got != want {
			t.Fatalf("checksum mismatch at offset %d", off)
		}
		var rec LedgerRecord
		if err := json.Unmarshal(payload, &rec); err != nil {
			t.Fatal(err)
		}
		if int64(rec.Seq) != int64(off) {
			t.Fatalf("record seq %d != offset %d", rec.Seq, off)
		}
		out = append(out, rawLedgerRecord{offset: int64(off), rec: rec})
		off += 8 + length
	}
	return out
}

// Every acknowledged transition is framed with a length, JSON payload, and
// CRC32, fsync'd per record, in commit order starting with genesis.
func TestLedgerAppendFrameChecksums(t *testing.T) {
	clk := &manualClock{t: time.Unix(1_700_000_000, 0)}
	eng, path := attachTempLedger(t, ledgerTestConfig(), clk.now)

	a := eng.Acquire(ledgerTestID("p1", "a"), time.Minute)
	if a.Decision != "admitted" {
		t.Fatalf("admit = %+v", a)
	}
	// Fill the gateway so the next acquire queues (capacity-shaped).
	for _, s := range []string{"b", "c", "d"} {
		if r := eng.Acquire(ledgerTestID("p1", s), time.Minute); r.Decision != "admitted" {
			t.Fatalf("fill %s = %+v", s, r)
		}
	}
	q := eng.Acquire(ledgerTestID("p1", "q"), time.Minute)
	if q.Decision != "queued" {
		t.Fatalf("queue = %+v", q)
	}
	if n, werr := eng.CancelPending(q.QueueToken, ""); werr != nil || n != 1 {
		t.Fatalf("cancel = %d %v", n, werr)
	}
	if werr := eng.Release(a.ReservationID, a.Epoch, OutcomeSucceeded); werr != nil {
		t.Fatal(werr)
	}
	if err := eng.Ledger().Close(); err != nil {
		t.Fatal(err)
	}

	recs := readLedgerFile(t, path)
	var kinds []string
	for _, r := range recs {
		kinds = append(kinds, r.rec.Kind)
	}
	want := []string{"genesis", "admit", "admit", "admit", "admit", "enqueue", "cancel", "release"}
	if len(kinds) != len(want) {
		t.Fatalf("kinds = %v, want %v", kinds, want)
	}
	for i := range want {
		if kinds[i] != want[i] {
			t.Fatalf("kinds = %v, want %v", kinds, want)
		}
	}
}

// A torn tail (header + partial payload, as after SIGKILL mid-write) is
// truncated and the fsync'd prefix replays: acknowledged liability is
// intact, the torn record is discarded, and the repaired file keeps
// accepting appends.
func TestLedgerTornTailTruncated(t *testing.T) {
	clk := &manualClock{t: time.Unix(1_700_000_000, 0)}
	eng, path := attachTempLedger(t, ledgerTestConfig(), clk.now)

	a := eng.Acquire(ledgerTestID("p1", "a"), time.Minute)
	if a.Decision != "admitted" {
		t.Fatalf("admit = %+v", a)
	}
	if err := eng.Ledger().Close(); err != nil {
		t.Fatal(err)
	}

	// Append a torn frame: a plausible length header with a partial body.
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	var hdr [4]byte
	binary.BigEndian.PutUint32(hdr[:], 2000)
	if _, err := f.Write(hdr[:]); err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write(make([]byte, 100)); err != nil {
		t.Fatal(err)
	}
	if err := f.Sync(); err != nil {
		t.Fatal(err)
	}
	_ = f.Close()

	eng2, rep, rerr := RecoverFromLedger(path, ledgerTestConfig(), clk.now)
	if rerr != nil {
		t.Fatal(rerr)
	}
	if rep.Discarded != 1 {
		t.Fatalf("replay = %+v, want 1 discarded", rep)
	}
	if rep.Active != 1 {
		t.Fatalf("replay = %+v, want the admitted reservation held", rep)
	}
	if got := eng2.GetCapacity().GatewayActive; got != 1 {
		t.Fatalf("recovered active = %d, want 1", got)
	}
	// The valid owner still settles with its original epoch.
	if werr := eng2.Release(a.ReservationID, a.Epoch, OutcomeSucceeded); werr != nil {
		t.Fatalf("owner release after torn tail: %v", werr)
	}
	// The repaired file accepts new commits (fence + release + new grant).
	if _, werr := eng2.Reconcile(nil); werr != nil {
		t.Fatal(werr)
	}
	n := eng2.Acquire(ledgerTestID("p1", "b"), time.Minute)
	if n.Decision != "admitted" {
		t.Fatalf("grant after repair = %+v, want admitted", n)
	}
	readLedgerFile(t, path) // still well-formed
}

// A complete frame with a bad checksum may be acknowledged history: replay
// refuses to start instead of silently discarding liability.
func TestLedgerCorruptMiddleRefusesToStart(t *testing.T) {
	clk := &manualClock{t: time.Unix(1_700_000_000, 0)}
	eng, path := attachTempLedger(t, ledgerTestConfig(), clk.now)

	a := eng.Acquire(ledgerTestID("p1", "a"), time.Minute)
	if a.Decision != "admitted" {
		t.Fatalf("admit = %+v", a)
	}
	b := eng.Acquire(ledgerTestID("p1", "b"), time.Minute)
	if b.Decision != "admitted" {
		t.Fatalf("admit = %+v", b)
	}
	if err := eng.Ledger().Close(); err != nil {
		t.Fatal(err)
	}
	before, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}

	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	// Corrupt one payload byte inside the first record (offsets: 4-byte
	// header, then JSON). Length framing is untouched, so the frame is
	// complete but the checksum fails.
	raw[10] ^= 0xff
	if err := os.WriteFile(path, raw, 0o600); err != nil {
		t.Fatal(err)
	}

	if _, _, rerr := RecoverFromLedger(path, ledgerTestConfig(), clk.now); rerr == nil {
		t.Fatal("replay of checksum-corrupt ledger accepted")
	}
	after, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if after.Size() != before.Size() {
		t.Fatal("failed replay must not truncate acknowledged history")
	}
}

// Missing and empty ledgers are caller-handled, not silent fresh starts.
func TestLedgerMissingAndEmpty(t *testing.T) {
	clk := &manualClock{t: time.Unix(1_700_000_000, 0)}
	missing := filepath.Join(t.TempDir(), "nope")
	if _, _, err := RecoverFromLedger(missing, ledgerTestConfig(), clk.now); !os.IsNotExist(err) {
		t.Fatalf("missing ledger err = %v, want IsNotExist", err)
	}
	empty := filepath.Join(t.TempDir(), "empty")
	if err := os.WriteFile(empty, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, _, err := RecoverFromLedger(empty, ledgerTestConfig(), clk.now); err == nil {
		t.Fatal("empty ledger replay accepted")
	}
	// Attaching requires an empty ledger; a live engine never adopts history.
	eng := NewEngine(ledgerTestConfig(), clk.now)
	l, err := OpenLedger(empty)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	if err := eng.AttachLedger(l); err != nil {
		t.Fatal(err)
	}
	if err := eng.AttachLedger(l); err == nil {
		t.Fatal("double attach accepted")
	}
}
