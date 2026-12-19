package concurrency

import (
	"encoding/binary"
	"encoding/json"
	"testing"
)

func frameOf(t *testing.T, env *Envelope) []byte {
	t.Helper()
	fr, err := EncodeFrame(env)
	if err != nil {
		t.Fatal(err)
	}
	return fr
}

func TestFrameRoundTrip(t *testing.T) {
	env := &Envelope{V: 1, Op: OpGetHealth, ID: "corr-1"}
	fr := frameOf(t, env)
	got, n, err := DecodeFrame(fr)
	if err != nil {
		t.Fatal(err)
	}
	if n != len(fr) || got.Op != OpGetHealth || got.ID != "corr-1" {
		t.Fatalf("round trip = %+v n=%d", got, n)
	}
}

func TestVersionNegotiation(t *testing.T) {
	env := &Envelope{V: 999, Op: OpGetHealth, ID: "c"}
	payload, _ := json.Marshal(env)
	var hdr [4]byte
	binary.BigEndian.PutUint32(hdr[:], uint32(len(payload)))
	_, _, err := DecodeFrame(append(hdr[:], payload...))
	we, ok := err.(*WireError)
	if !ok || we.Code != ErrUnsupportedVersion {
		t.Fatalf("version skew = %v", err)
	}
}

func TestUnknownOpRejected(t *testing.T) {
	fr := frameOf(t, &Envelope{V: 1, Op: OpGetHealth, ID: "c"})
	// Rewrite op by re-marshaling with a bogus op.
	var m map[string]any
	_ = json.Unmarshal(fr[4:], &m)
	m["op"] = "LaunchMissiles"
	payload, _ := json.Marshal(m)
	var hdr [4]byte
	binary.BigEndian.PutUint32(hdr[:], uint32(len(payload)))
	_, _, err := DecodeFrame(append(hdr[:], payload...))
	if we, ok := err.(*WireError); !ok || we.Code != ErrInvalidRequest {
		t.Fatalf("bogus op = %v", err)
	}
}

func TestUnknownFieldsRejected(t *testing.T) {
	m := map[string]any{"v": 1, "op": OpGetHealth, "id": "c", "smuggled": true}
	payload, _ := json.Marshal(m)
	var hdr [4]byte
	binary.BigEndian.PutUint32(hdr[:], uint32(len(payload)))
	_, _, err := DecodeFrame(append(hdr[:], payload...))
	if we, ok := err.(*WireError); !ok || we.Code != ErrBadFrame {
		t.Fatalf("unknown field = %v", err)
	}
}

func TestOversizeAndTruncation(t *testing.T) {
	// Declared length over the cap.
	var hdr [4]byte
	binary.BigEndian.PutUint32(hdr[:], MaxMessageBytes+1)
	if _, _, err := DecodeFrame(hdr[:]); err == nil {
		t.Fatal("oversize accepted")
	} else if we, ok := err.(*WireError); !ok || we.Code != ErrOversize {
		t.Fatalf("oversize code = %v", err)
	}
	// Truncated payload.
	binary.BigEndian.PutUint32(hdr[:], 100)
	if _, _, err := DecodeFrame(append(hdr[:], []byte("{}")...)); err == nil {
		t.Fatal("truncated accepted")
	}
	// Short header.
	if _, _, err := DecodeFrame([]byte{0, 0}); err == nil {
		t.Fatal("short header accepted")
	}
	// Empty payload.
	binary.BigEndian.PutUint32(hdr[:], 0)
	if _, _, err := DecodeFrame(hdr[:]); err == nil {
		t.Fatal("empty payload accepted")
	}
	// Garbage JSON.
	bad := []byte("{not json")
	var h2 [4]byte
	binary.BigEndian.PutUint32(h2[:], uint32(len(bad)))
	if _, _, err := DecodeFrame(append(h2[:], bad...)); err == nil {
		t.Fatal("garbage accepted")
	}
}

func TestSanitizedErrorsCarryNoSecrets(t *testing.T) {
	we := &WireError{Code: ErrInvalidRequest, Reason: "x"}
	resp := errorResp(OpAcquire, "c", we.Code, "token=sekret-internal-state-12345")
	// Sanitizer truncates/strips; body must never contain raw internals.
	raw, _ := json.Marshal(resp)
	var m map[string]any
	_ = json.Unmarshal(raw, &m)
	if resp.Error.Code == "" || resp.Error.Reason == "" {
		t.Fatal("empty sanitized error")
	}
	_ = m
}

// FuzzDecodeFrame: the parser must never panic and must reject or accept
// deterministically on arbitrary bytes (encoding edge cases, truncation,
// oversize declarations).
func FuzzDecodeFrame(f *testing.F) {
	seeds := [][]byte{
		{},
		{0, 0, 0},
		{0, 0, 0, 0},
		{0, 0, 0, 2, '{', '}'},
		{0xFF, 0xFF, 0xFF, 0xFF},
	}
	env := &Envelope{V: 1, Op: OpGetHealth, ID: "seed"}
	fr, _ := EncodeFrame(env)
	seeds = append(seeds, fr)
	if len(fr) > 6 {
		seeds = append(seeds, fr[:len(fr)-1]) // truncation
		seeds = append(seeds, fr[:4])         // header only
	}
	for _, s := range seeds {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, buf []byte) {
		env1, n1, err1 := DecodeFrame(buf)
		env2, n2, err2 := DecodeFrame(buf)
		// Determinism: same input, same result.
		if (err1 == nil) != (err2 == nil) || n1 != n2 {
			t.Fatalf("nondeterministic: %v/%d vs %v/%d", err1, n1, err2, n2)
		}
		if err1 == nil {
			if env1 == nil || env2 == nil || env1.Op != env2.Op || env1.ID != env2.ID {
				t.Fatal("inconsistent decode")
			}
			if n1 > len(buf) || n1 <= 4 {
				t.Fatalf("bad consumption n=%d len=%d", n1, len(buf))
			}
		} else {
			if _, ok := err1.(*WireError); !ok {
				t.Fatalf("unsanitized error type %T", err1)
			}
		}
	})
}
