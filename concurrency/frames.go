package concurrency

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"fmt"
)

// EncodeFrame serializes an Envelope into a length-prefixed frame:
// 4-byte big-endian length followed by the JSON payload.
func EncodeFrame(env *Envelope) ([]byte, error) {
	payload, err := json.Marshal(env)
	if err != nil {
		return nil, err
	}
	if len(payload) > MaxMessageBytes {
		return nil, &WireError{Code: ErrOversize, Reason: "message exceeds limit"}
	}
	var buf bytes.Buffer
	var hdr [4]byte
	binary.BigEndian.PutUint32(hdr[:], uint32(len(payload)))
	buf.Write(hdr[:])
	buf.Write(payload)
	return buf.Bytes(), nil
}

// EncodeResponse serializes a Response the same way.
func EncodeResponse(resp *Response) ([]byte, error) {
	payload, err := json.Marshal(resp)
	if err != nil {
		return nil, err
	}
	if len(payload) > MaxMessageBytes {
		return nil, &WireError{Code: ErrOversize, Reason: "message exceeds limit"}
	}
	var buf bytes.Buffer
	var hdr [4]byte
	binary.BigEndian.PutUint32(hdr[:], uint32(len(payload)))
	buf.Write(hdr[:])
	buf.Write(payload)
	return buf.Bytes(), nil
}

// DecodeFrame parses one length-prefixed frame from buf. It returns the
// envelope, the total bytes consumed, or a sanitized *WireError.
func DecodeFrame(buf []byte) (*Envelope, int, error) {
	if len(buf) < 4 {
		return nil, 0, &WireError{Code: ErrBadFrame, Reason: "truncated length prefix"}
	}
	n := binary.BigEndian.Uint32(buf[:4])
	if n == 0 {
		return nil, 0, &WireError{Code: ErrBadFrame, Reason: "empty payload"}
	}
	if n > MaxMessageBytes {
		return nil, 0, &WireError{Code: ErrOversize, Reason: "message exceeds limit"}
	}
	if uint32(len(buf)-4) < n {
		return nil, 0, &WireError{Code: ErrBadFrame, Reason: "truncated payload"}
	}
	payload := buf[4 : 4+n]
	// Strict decoding: unknown fields are rejected so version skew and
	// typos fail closed instead of being silently ignored.
	dec := json.NewDecoder(bytes.NewReader(payload))
	dec.DisallowUnknownFields()
	var env Envelope
	if err := dec.Decode(&env); err != nil {
		return nil, 0, &WireError{Code: ErrBadFrame, Reason: "malformed payload"}
	}
	if env.V != ProtocolVersion {
		return nil, 0, &WireError{
			Code:   ErrUnsupportedVersion,
			Reason: fmt.Sprintf("unsupported version %d; server speaks %d", env.V, ProtocolVersion),
		}
	}
	if !validOp(env.Op) {
		return nil, 0, &WireError{Code: ErrInvalidRequest, Reason: "unknown operation"}
	}
	if env.ID == "" || len(env.ID) > MaxIDLength {
		return nil, 0, &WireError{Code: ErrInvalidRequest, Reason: "bad correlation id"}
	}
	return &env, 4 + int(n), nil
}

func validOp(op string) bool {
	switch op {
	case OpAcquire, OpPreviewAcquire, OpCancelPending, OpRelease, OpRenewLease, OpObserve, OpResolve,
		OpGetCapacity, OpGetQueueState, OpSetDrain, OpUpdateGen, OpGetHealth,
		OpPublishPolicy, OpRecoverAuthority, OpReconcile, OpClaimRecovery,
		OpPreparePolicy, OpActivatePolicy,
		OpWaitGrant, OpObserveTicket, OpObserveOp:
		return true
	}
	return false
}

// Identity extraction from an envelope body.
func identityFromBody(body map[string]any) (RequestIdentity, int64, error) {
	var id RequestIdentity
	var ttlMs int64
	raw, err := json.Marshal(body)
	if err != nil {
		return id, 0, err
	}
	var tmp struct {
		RequestIdentity
		LeaseTTLMs *int64 `json:"lease_ttl_ms"`
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&tmp); err != nil {
		return id, 0, err
	}
	id = tmp.RequestIdentity
	if tmp.LeaseTTLMs != nil {
		ttlMs = *tmp.LeaseTTLMs
	}
	return id, ttlMs, nil
}
