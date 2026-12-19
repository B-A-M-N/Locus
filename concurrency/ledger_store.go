package concurrency

import (
	"encoding/binary"
	"encoding/json"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sync"
)

// Ledger is an append-only, fsync-per-record durability log. All methods
// are safe for concurrent use; the engine calls Append while holding
// Engine.mu (a leaf lock: the ledger never calls back into the engine).
type Ledger struct {
	mu     sync.Mutex
	f      *os.File
	path   string
	size   int64 // next frame offset; also the Seq of the next record
	closed bool
}

// OpenLedger opens (creating) the ledger file for append. An existing file
// keeps its history: new records continue at end-of-file offsets.
func OpenLedger(path string) (*Ledger, error) {
	if path == "" {
		return nil, fmt.Errorf("ledger: empty path")
	}
	if dir := filepath.Dir(path); dir != "" && dir != "." {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			return nil, err
		}
	}
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		return nil, err
	}
	st, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, err
	}
	if _, err := f.Seek(0, io.SeekEnd); err != nil {
		_ = f.Close()
		return nil, err
	}
	return &Ledger{f: f, path: path, size: st.Size()}, nil
}

// Empty reports whether the ledger holds no records yet. Only an empty
// ledger may be attached to a live engine (AttachLedger writes genesis);
// non-empty ledgers replay via RecoverFromLedger.
func (l *Ledger) Empty() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.size == 0
}

// Path returns the ledger file path.
func (l *Ledger) Path() string { return l.path }

// encodeLedgerRecord frames one record: length + JSON + CRC32.
func encodeLedgerRecord(rec LedgerRecord) ([]byte, error) {
	payload, err := json.Marshal(rec)
	if err != nil {
		return nil, err
	}
	frame := make([]byte, 4+len(payload)+4)
	binary.BigEndian.PutUint32(frame, uint32(len(payload)))
	copy(frame[4:], payload)
	binary.BigEndian.PutUint32(frame[4+len(payload):], crc32.ChecksumIEEE(payload))
	return frame, nil
}

// Append writes one record and fsyncs before returning: once Append
// returns nil the record survives SIGKILL. The record Seq is its byte
// offset, so offsets are unique and monotonic across restarts without a
// scan. On failure the ledger closes fail-closed (the engine raises its
// recovery gate alongside).
func (l *Ledger) Append(rec LedgerRecord) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed || l.f == nil {
		return fmt.Errorf("ledger: closed")
	}
	rec.Seq = uint64(l.size)
	frame, err := encodeLedgerRecord(rec)
	if err != nil {
		l.closed = true
		return err
	}
	for off := 0; off < len(frame); {
		n, werr := l.f.WriteAt(frame[off:], l.size+int64(off))
		if werr != nil {
			l.closed = true
			return werr
		}
		if n == 0 {
			l.closed = true
			return fmt.Errorf("ledger: short write")
		}
		off += n
	}
	if serr := l.f.Sync(); serr != nil {
		l.closed = true
		return serr
	}
	l.size += int64(len(frame))
	return nil
}

// Close fsyncs and closes the ledger file. Further Appends fail.
func (l *Ledger) Close() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed || l.f == nil {
		return nil
	}
	l.closed = true
	serr := l.f.Sync()
	cerr := l.f.Close()
	if serr != nil {
		return serr
	}
	return cerr
}
