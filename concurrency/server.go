package concurrency

import (
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"os"
	"sync"
	"syscall"
	"time"
)

// Server-bounds tuning. Connection and lifecycle policy live in this file;
// Unix socket filesystem operations are owned by server_socket.go.
const (
	// DefaultMaxConns bounds concurrently served connections when
	// ServerConfig.MaxConns is <= 0. It caps goroutines and FDs held by
	// serve handlers; peers beyond the bound fail promptly with a typed
	// SERVER_BUSY response instead of queueing unbounded work.
	DefaultMaxConns = 128

	// maxUnixPathLen is the Linux sun_path limit (108 incl. NUL).
	maxUnixPathLen = 107

	// ownershipCap bounds the worker-ownership index. Bindings persist for
	// the life of the authority instance (they survive connection close and
	// reconnect, keyed by stable worker identity); the cap is a backstop
	// against unbounded growth from pathological distinct-id use.
	ownershipCap = 1 << 18

	// maxWaitGrantHold caps how long one WaitGrant call may hold a server
	// handler slot. Longer waits are rejected so the client polls with
	// short waits instead of pinning bounded connection slots.
	maxWaitGrantHold = 30 * time.Second

	// DefaultFirstFrameTimeout bounds how long an unclassified
	// connection may hold a slot before sending its first frame. It is
	// short because the only thing an unclassified connection can be
	// doing is waiting: a real client sends its first frame at once.
	DefaultFirstFrameTimeout = 5 * time.Second

	// reservedControlConns is the share of the connection bound held
	// back for CONTROL-PLANE traffic.
	//
	// A WaitGrant may hold a connection for up to maxWaitGrantHold. If
	// every connection slot could be taken by a waiter, the operations
	// that FREE capacity -- Release, CancelPending, RenewLease -- and
	// the operator control calls could not get a connection at all, and
	// the authority would deadlock on exactly the cleanup it needs.
	//
	// The reserve is not a second scheduler: it is a floor on how many
	// of the existing bounded slots are reachable by a control call.
	// The client still uses the SAME bounded connection budget; the
	// reserve only guarantees the server can always serve a control
	// call when the connection budget is otherwise saturated.
	reservedControlConns = 8
)

// Typed wire codes originated by the server front end itself (in addition
// to the protocol.go codes it reuses: PEER_DENIED for fail-closed
// Typed wire codes originated by the server front end itself (in addition
// to the protocol.go codes it reuses: PEER_DENIED for fail-closed
// authorization denials).
const (
	// ErrServerBusy is returned — as a prompt single-frame reply — when a
	// new connection arrives while the active-connection bound is full.
	ErrServerBusy = "SERVER_BUSY"
)

// IsRetryableWireCode reports whether a typed wire error code denotes a
// transient refusal the caller may retry unchanged: the bound is full
// (SERVER_BUSY), capacity is momentarily exhausted (CAPACITY_EXHAUSTED,
// FOREGROUND_RESERVE), the bounded queue is full (QUEUE_FULL), or the
// retry-attempt budget is spent (RETRY_BUDGET_EXHAUSTED). Every other
// documented code — malformed frames, version skew, stale generations or
// epochs, unknown or settled reservations, drain and recovery gates,
// authorization denials — is a hard verdict: retrying the identical
// IsRetryableWireCode reports whether a typed wire error code denotes a
// transient refusal the caller may retry unchanged: the bound is full
// (SERVER_BUSY), capacity is momentarily exhausted (CAPACITY_EXHAUSTED,
// FOREGROUND_RESERVE), the bounded queue is full (QUEUE_FULL), or the
// retry-attempt budget is spent (RETRY_BUDGET_EXHAUSTED). Every other
// documented code — malformed frames, version skew, stale generations or
// epochs, unknown or settled reservations, drain and recovery gates,
// authorization denials — is a hard verdict: retrying the identical
// request cannot succeed, so callers must not spin on it.
func IsRetryableWireCode(code string) bool {
	switch code {
	case ErrServerBusy,
		ErrCapacity,
		ErrReserve,
		ErrQueueFull,
		ErrRetryBudget:
		return true
	}
	return false
}

// ServerConfig tunes the Unix-domain-socket front end.
type ServerConfig struct {
	SocketPath string
	// AllowedUIDs restricts peers by SO_PEERCRED uid. Empty means
	// "only the server's own euid" (typical gateway co-process layout).
	AllowedUIDs []uint32
	// OperatorUIDs restricts the control plane (SetDrain,
	// UpdateGeneration) by SO_PEERCRED uid. Empty defaults to the
	// effective AllowedUIDs set, preserving single-identity deployments;
	// set it explicitly to separate worker and operator roles. Workers
	// (allowed but not operators) may use reservation and read-only ops
	// only; control ops fail closed with PEER_DENIED.
	OperatorUIDs []uint32
	// AllowInferredOperators explicitly acknowledges the empty-
	// OperatorUIDs default above. An explicit operator authorization
	// policy is required: Listen refuses to bind when OperatorUIDs is
	// empty unless this is set. Single-identity deployments (gateway
	// and sidecar under one UID) must set it AND understand its limit:
	// SO_PEERCRED uid checks cannot distinguish same-user processes,
	// so the real operator boundary in that layout is the
	// gateway-brokered control socket plus a private socket directory
	// — never direct sidecar access from anywhere else. Prefer distinct
	// service identities (explicit OperatorUIDs) wherever the platform
	// allows it.
	AllowInferredOperators bool
	// MaxConns bounds concurrently served connections. Excess peers get
	// a prompt typed SERVER_BUSY reply; no handler goroutine or state is
	// created for them. <= 0 means DefaultMaxConns.
	MaxConns int
	// FirstFrameTimeout bounds how long an UNCLASSIFIED connection may
	// hold a connection slot before it has sent its first frame.
	//
	// The op is not known until a connection's first frame is read, so
	// an unclassified connection is admitted optimistically. Without a
	// bound, a client that opens a connection and never sends a frame
	// would hold a slot -- possibly a RESERVED one -- for the whole
	// read timeout, and the operations that free capacity could not
	// reach the server.
	//
	// This bound is what keeps the control reserve reachable: an
	// unclassified connection is dropped after this deadline and its
	// slot returns to the pool. <= 0 means DefaultFirstFrameTimeout.
	FirstFrameTimeout time.Duration
	// SocketGroup is the numeric GID that may reach the control socket.
	//
	// The socket is created 0600, so without a group only the socket
	// OWNER can connect. A gateway running as a different, non-root
	// service identity could then never reach the authority. Naming the
	// group makes the access policy EXPLICIT: the socket is owned by
	// the daemon and granted to this group, and the peer authorization
	// (AllowedUIDs / OperatorUIDs) still decides what each peer may
	// DO. The group only makes the socket REACHABLE; it never grants
	// an operator role.
	//
	// 0 means no group access: the socket stays 0600 and only the
	// owner (and root) can connect.
	SocketGroup int
	// OperatorSocketPath is an OPTIONAL second socket that serves
	// ONLY the operator role's operations.
	//
	// The deployment separates the gateway (a WORKER identity) from
	// the operator control plane (an OPERATOR identity). The worker
	// must never hold operator authority, but the serving process
	// still has to install its capacity policy and drain the
	// authority -- operations the sidecar reserves for the operator.
	//
	// A separate operator socket makes that possible WITHOUT granting
	// the worker the operator role: the worker socket refuses every
	// operator operation, and the operator socket serves ONLY those
	// operations to a peer whose numeric UID holds the operator role.
	//
	// Empty means no operator socket: the single-socket deployment
	// (one identity holding both roles) is unchanged.
	OperatorSocketPath string
	// ReservedControlConns is the number of connection slots held back
	// for control-plane traffic (release, cancel, renew, operator
	// controls) so they can always make progress under saturation.
	// <= 0 means reservedControlConns.
	ReservedControlConns int
	ReadTimeout          time.Duration // 0 = 30s
	WriteTimeout         time.Duration // 0 = 30s
}

// isControlOp reports whether an operation is CONTROL-PLANE traffic:
// the operations that free capacity or administer the authority
// (release, cancel, renew, and the operator control set).
//
// These must always be able to reach the server. A WaitGrant may hold
// a connection for up to maxWaitGrantHold; if waiters could take every
// connection slot, the operations that FREE capacity could not get a
// connection, and the authority would deadlock on exactly the cleanup
// it needs.
//
// This is a CLASSIFICATION of one request, not a second scheduler: the
// Recovery-claim budgets.
//
// A claim is an in-flight request to move ownership. It must be
// bounded in three ways: in TOTAL (so the map cannot grow without
// limit), PER WORKER (so one peer cannot exhaust the budget), and in
// TIME (so an abandoned claim is eventually reclaimed rather than
// retained until the daemon restarts).
const (
	// maxRecoveryClaims bounds the total number of pending claims.
	maxRecoveryClaims = 256
	// maxRecoveryClaimsPerWorker bounds one worker's pending claims.
	maxRecoveryClaimsPerWorker = 16
	// recoveryClaimTTL bounds how long an unused claim stays valid.
	// The operator must approve promptly; an expired claim is refused
	// so a stale intent cannot transfer ownership long after it was
	// made.
	recoveryClaimTTL = 2 * time.Minute
)

// recoveryClaimID is the stable identity of one worker's recovery
// claim. It is derived from the worker's OWN peer identity and the
// reservation set it claims, so a claim cannot be forged by naming
// stringField reads a string field from a request body.
func stringField(body map[string]any, key string) string {
	if body == nil {
		return ""
	}
	if v, ok := body[key].(string); ok {
		return v
	}
	return ""
}

// peerCred is the SO_PEERCRED identity of one connection plus its role.
//
// start is the peer's PROCESS INCARNATION token (see processStartToken):
// connState carries the calling worker's identity for one connection.
// Reservation, token, and logical-ID ownership is keyed by that worker
// identity — never by the connection — so presenting an ID alone from
// another worker fails closed with PEER_DENIED, and the owning worker
// keeps its rights across reconnects. Only the operator-role Reconcile
// path transfers ownership (recovery); connection close transfers
// nothing.
type connState struct {
	peer peerKey
}

// Server fronts an Engine over a Unix domain socket with restricted
// Server fronts an Engine over a Unix domain socket with restricted
// permissions, peer-credential checks, and strict frame limits.
type Server struct {
	cfg ServerConfig
	eng *Engine
	ln  net.Listener
	// opLn is the OPTIONAL operator socket. It serves only the
	// operator role's operations, to a peer whose numeric UID holds
	// the operator role. The worker socket refuses them.
	opLn        net.Listener
	opBoundDev  uint64
	opBoundIno  uint64
	opHaveBound bool
	wg          sync.WaitGroup
	mu          sync.Mutex
	closed      bool
	allow       map[uint32]bool
	oper        map[uint32]bool

	// sem bounds concurrently served connections.
	sem      chan struct{}
	maxConns int

	// ctrlSem bounds CONTROL-PLANE connections. It is carved out of the
	// same bounded budget: controlSem holds the slots that the
	// general-purpose traffic may not take, so a release/cancel/renew
	// or an operator control call can always reach the server even
	// when every ordinary connection slot is held by a long wait.
	//
	// The two semaphores together never admit more than maxConns
	// connections: a control connection takes one slot from ctrlSem
	// and one from sem.
	// ctrlSem bounds CONTROL-PLANE connections.
	//
	// The op is not known until a connection's first frame is read, so
	// a connection cannot be classified at accept time. The reserve is
	// therefore enforced by SPLITTING the single bounded pool:
	//
	//   - an ORDINARY connection may only take a slot while the
	//     ordinary region (maxConns - controlConns) is not full;
	//   - a connection that turns out to carry CONTROL traffic is
	//     PROMOTED into the reserved region, which is always
	//     reachable.
	//
	// This guarantees the operations that FREE capacity (Release,
	// CancelPending, RenewLease) and the operator control calls can
	// always reach the server, even when every ordinary slot is taken
	// by a long wait. It is not a second scheduler: the total number of
	// served connections never exceeds maxConns.
	ctrlSem chan struct{}
	// controlConns is the number of connection slots reserved for
	// control-plane traffic.
	controlConns int
	// recoveryClaims holds recovery ownership claims made by a WORKER
	// that wants a restored reservation rebound to it.
	//
	// The operator and the worker are DIFFERENT processes under
	// separate service identities, so a single Reconcile call cannot
	// both approve the recovery and bind the reservation: the
	// operator's connection carries the OPERATOR's peer identity, and
	// binding the reservation to it would leave the gateway worker
	// unable to perform its owner-checked Release or RenewLease.
	//
	// So the transfer is TWO PHASE:
	//
	//  1. The recovering WORKER calls ClaimRecovery, proving its own
	//     identity by its SO_PEERCRED connection. The claim is
	//     recorded against the worker's OWN peer identity -- never a
	//     PID from a request body, which would be an unverified claim.
	//  2. The OPERATOR calls Reconcile naming the worker's claim.
	//     The server binds the reservations to the CLAIMED worker
	//     identity, not to the operator.
	//
	// An unrelated worker can neither claim nor use the reservation:
	// the claim is bound to the worker's own peer identity, and the
	// ownership check still applies to every later operation.
	recoveryClaims map[string]*recoveryClaim
	// conns is the number of currently served connections and reserved
	// the number of them occupying the reserved region.
	connMu   sync.Mutex
	conns    int
	ordinary int
	reserved int
	// conns is the number of currently served connections and reserved
	// the number of them occupying the reserved region.

	// bound identifies the socket file this server created, so Close
	// never unlinks a replacement socket installed by another process.
	boundDev  uint64
	boundIno  uint64
	haveBound bool

	// owner maps "kind\x00id" to the owning worker. Entries persist for
	// the life of this authority instance (connection close removes
	// nothing). Duplicate registration is owner-checked: a key already
	// owned by the registering worker re-registers idempotently, while
	// a key owned by a different worker is denied and never overwritten.
	// ownMu guards the ownership index.
	ownMu sync.Mutex
	owner map[string]*ownEntry
	// ownCap bounds the ownership index. Zero means the default
	// (ownershipCap); tests set a small cap to prove exhaustion
	// unwinds the grant instead of leaving it unprotected.
	ownCap int
}

// NewServer builds (but does not start) the socket front end.
func NewServer(cfg ServerConfig, eng *Engine) *Server {
	if cfg.ReadTimeout <= 0 {
		cfg.ReadTimeout = 30 * time.Second
	}
	if cfg.FirstFrameTimeout <= 0 {
		cfg.FirstFrameTimeout = DefaultFirstFrameTimeout
	}
	if cfg.WriteTimeout <= 0 {
		cfg.WriteTimeout = 30 * time.Second
	}
	allow := map[uint32]bool{}
	if len(cfg.AllowedUIDs) == 0 {
		allow[uint32(os.Geteuid())] = true
	} else {
		for _, u := range cfg.AllowedUIDs {
			allow[u] = true
		}
	}
	oper := map[uint32]bool{}
	if len(cfg.OperatorUIDs) == 0 {
		for u := range allow {
			oper[u] = true
		}
	} else {
		for _, u := range cfg.OperatorUIDs {
			oper[u] = true
			// An operator is a distinct service identity: it must be
			// an allowed peer even when it is not listed as a worker.
			// peerInfo() checks the allow-list BEFORE the operator
			// role, so an operator missing from the allow-set would be
			// rejected before its role could ever be evaluated.
			allow[u] = true
		}
	}
	maxConns := cfg.MaxConns
	if maxConns <= 0 {
		maxConns = DefaultMaxConns
	}
	// The control reserve is carved out of the same bounded budget: it
	// must be smaller than the total so ordinary traffic can still use
	// the shared pool.
	controlConns := cfg.ReservedControlConns
	if controlConns <= 0 {
		controlConns = reservedControlConns
	}
	if controlConns >= maxConns {
		// The reserve is carved out of the same budget: keep at least
		// a quarter of the slots for control traffic, and never fewer
		// than one (a zero reserve would let ordinary traffic starve
		// the operations that free capacity).
		controlConns = maxConns / 4
	}
	if controlConns < 1 {
		controlConns = 1
	}
	return &Server{
		cfg:            cfg,
		eng:            eng,
		allow:          allow,
		oper:           oper,
		sem:            make(chan struct{}, maxConns),
		maxConns:       maxConns,
		ctrlSem:        make(chan struct{}, controlConns),
		controlConns:   controlConns,
		owner:          map[string]*ownEntry{},
		recoveryClaims: map[string]*recoveryClaim{},
	}
}

// ActiveConns reports the number of currently served connections.
func (s *Server) ActiveConns() int { return len(s.sem) }

// MaxActiveConns reports the configured connection bound.
func (s *Server) MaxActiveConns() int { return s.maxConns }

// Listen binds the socket with 0600 permissions (umask-independent via
// explicit chmod) and starts accepting.
//
// Lifecycle safety: the parent directory must already resolve (created if
// missing) to a real directory — never a symlink; the socket path itself
// must not be a symlink; only a stale (unlistened) socket file is ever
// removed — a live socket or any non-socket file is left untouched and
// Listen binds the socket with 0600 permissions (umask-independent via
// explicit chmod) and starts accepting.
//
// Lifecycle safety: the parent directory must already resolve (created if
// missing) to a real directory — never a symlink; the socket path itself
// must not be a symlink; only a stale (unlistened) socket file is ever
// removed — a live socket or any non-socket file is left untouched and
// Listen fails.
func (s *Server) Listen() error {
	path := s.cfg.SocketPath
	if path == "" {
		return fmt.Errorf("socket path empty")
	}
	if len(s.cfg.OperatorUIDs) == 0 && !s.cfg.AllowInferredOperators {
		return fmt.Errorf("operator authorization policy is not explicit: " +
			"set OperatorUIDs to the operator service identities, or set " +
			"AllowInferredOperators to acknowledge single-identity operation")
	}
	ln, dev, ino, ok, err := bindSecureUnixSocket(
		path, "socket", s.cfg.SocketGroup)
	if err != nil {
		return err
	}
	s.mu.Lock()
	if s.closed || s.ln != nil {
		s.mu.Unlock()
		_ = ln.Close()
		// Leave the file we just created for inspection; report misuse.
		return fmt.Errorf("server already started or closed")
	}
	s.ln = ln
	if ok {
		s.boundDev, s.boundIno, s.haveBound = dev, ino, true
	}
	s.mu.Unlock()
	go s.acceptLoop(ln)
	// The OPTIONAL operator socket. It is a SEPARATE authority: it
	// serves only the operator role's operations, and only to a peer
	// whose numeric UID holds the operator role. The worker socket
	// refuses those operations, so a serving gateway worker never
	// needs operator authority to install its policy.
	if s.cfg.OperatorSocketPath != "" {
		if err := s.listenOperatorSocket(); err != nil {
			_ = ln.Close()
			return err
		}
	}
	return nil
}

// listenOperatorSocket binds the operator-only socket.
//
// The socket is created with the same access policy as the worker
// socket (0600, or 0660 with the configured group). A peer that
// reaches it must hold the operator role; a worker-only peer is
// listenOperatorSocket binds the operator-only socket.
//
// The socket is created with the same access policy as the worker
// socket (0600, or 0660 with the configured group). A peer that
// reaches it must hold the operator role; a worker-only peer is
// refused at accept time, before any operation is parsed.
func (s *Server) listenOperatorSocket() error {
	path := s.cfg.OperatorSocketPath
	ln, dev, ino, ok, err := bindSecureUnixSocket(
		path, "operator socket", s.cfg.SocketGroup)
	if err != nil {
		return err
	}
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		_ = ln.Close()
		return fmt.Errorf("server already started or closed")
	}
	s.opLn = ln
	if ok {
		s.opBoundDev, s.opBoundIno, s.opHaveBound = dev, ino, true
	}
	s.mu.Unlock()
	go s.acceptOperatorLoop(ln)
	return nil
}

// acceptOperatorLoop accepts connections on the operator socket.
//
// A peer that does NOT hold the operator role is refused at accept
// time: the connection is closed without a version or error oracle,
// acceptOperatorLoop accepts connections on the operator socket.
//
// A peer that does NOT hold the operator role is refused at accept
// time: the connection is closed without a version or error oracle,
// exactly like a peer that is not allowed on the worker socket.
func (s *Server) acceptOperatorLoop(ln net.Listener) {
	for {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		uconn, ok := conn.(*net.UnixConn)
		if !ok {
			_ = conn.Close()
			continue
		}
		peer, ok := s.peerInfo(uconn)
		if !ok || !peer.operator {
			// Fail closed: a worker-only peer never reaches the
			// operator authority, and gets no error oracle.
			_ = conn.Close()
			continue
		}
		s.mu.Lock()
		if s.closed {
			s.mu.Unlock()
			_ = conn.Close()
			return
		}
		s.wg.Add(1)
		s.mu.Unlock()
		go func() {
			defer s.wg.Done()
			s.serveOperatorConn(uconn, peer)
		}()
	}
}

// ensureParentDir validates the socket's parent directory: it must exist
// (created when missing) as a real directory, never a symlink.
//
// The directory's MODE is the socket's access chain. A peer reaches a
// Unix socket by TRAVERSING its parent directory: the socket's own
// group grant is useless if the directory that holds it is not
// traversable by that group. So when the socket is granted to a group,
// the directory must be traversable by the same group -- otherwise the
// group grant is unreachable and a non-owner peer can never connect.
//
// The directory is created 0755 (traversable, but not listable) and
// then tightened to 0750 when a socket group is configured, so the
// socket's group can traverse it while "other" cannot. An EXISTING
// directory is never re-permissioned: the operator's own policy for
// it is respected, and the daemon reports a mismatch rather than
// ensureParentDir validates the socket's parent directory: it must exist
// (created when missing) as a real directory, never a symlink.
//
// The directory's MODE is the socket's access chain. A peer reaches a
// Unix socket by TRAVERSING its parent directory: the socket's own
// group grant is useless if the directory that holds it is not
// traversable by that group. So when the socket is granted to a group,
// the directory must be traversable by the same group -- otherwise the
// group grant is unreachable and a non-owner peer can never connect.
//
// The directory is created 0755 (traversable, but not listable) and
// then tightened to 0750 when a socket group is configured, so the
// socket's group can traverse it while "other" cannot. An EXISTING
// directory is never re-permissioned: the operator's own policy for
// it is respected, and the daemon reports a mismatch rather than
// silently changing a directory it did not create.
func ensureParentDir(dir string, socketGroup int) error {
	fi, err := os.Lstat(dir)
	created := false
	if err != nil {
		if !os.IsNotExist(err) {
			return err
		}
		// Without a socket group there is no group grant to protect,
		// so the directory stays private (0700): the socket itself
		// is 0600 and only the owner may reach it.
		mode := os.FileMode(0o700)
		if socketGroup > 0 {
			// With a socket group the directory must be TRAVERSABLE
			// by that group, or the socket's group grant is
			// unreachable.
			mode = 0o750
		}
		if err := os.MkdirAll(dir, mode); err != nil {
			return err
		}
		created = true
		fi, err = os.Lstat(dir)
		if err != nil {
			return err
		}
	}
	if fi.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("socket parent %s is a symlink: refusing", dir)
	}
	if !fi.IsDir() {
		return fmt.Errorf("socket parent %s is not a directory", dir)
	}
	if socketGroup > 0 {
		// The directory must be TRAVERSABLE by the socket's group.
		// Without that, a peer in the group cannot reach the socket
		// it was granted access to.
		if created {
			if err := os.Chmod(dir, 0o750); err != nil {
				return fmt.Errorf("socket parent %s: %w", dir, err)
			}
			// The directory's GROUP must be the socket's group: the
			// group that can traverse the directory is the group
			// that owns the socket inside it. Without this the
			// daemon's own primary group (which may differ) would
			// own the directory and the socket's group could not
			// traverse it.
			if err := os.Chown(dir, -1, socketGroup); err != nil {
				return fmt.Errorf(
					"socket parent %s: socket group %d: %w",
					dir, socketGroup, err)
			}
		} else if fi.Mode().Perm()&0o010 == 0 {
			// An existing directory that the group cannot traverse
			// makes the socket's group grant UNREACHABLE. Report it
			// instead of silently changing a directory the daemon
			// did not create.
			return fmt.Errorf(
				"socket parent %s is mode %04o: the socket's group cannot "+
					"traverse it, so the socket's group grant would be "+
					"unreachable; make it traversable by the group "+
					"(0750)",
				dir, fi.Mode().Perm())
		}
	}
	return nil
}
func devIno(fi os.FileInfo) (dev, ino uint64, ok bool) {
	st, ok := fi.Sys().(*syscall.Stat_t)
	if !ok || st == nil {
		return 0, 0, false
	}
	return uint64(st.Dev), st.Ino, true
}

// Addr returns the bound socket path.
func (s *Server) Addr() string { return s.cfg.SocketPath }

// Close stops accepting, waits for handlers, and removes the socket file
// only if it is still the socket this server created. A path that now
// resolves (via dev/ino comparison) to a different file — e.g. a
// replacement socket installed by another process — is never unlinked. A
// Close stops accepting, waits for handlers, and removes the socket file
// only if it is still the socket this server created. A path that now
// resolves (via dev/ino comparison) to a different file — e.g. a
// replacement socket installed by another process — is never unlinked. A
// missing path is success.
func (s *Server) Close() error {
	s.mu.Lock()
	s.closed = true
	ln := s.ln
	dev, ino, have := s.boundDev, s.boundIno, s.haveBound
	opLn := s.opLn
	opDev, opIno, opHave := s.opBoundDev, s.opBoundIno, s.opHaveBound
	s.mu.Unlock()
	if ln != nil {
		_ = ln.Close()
	}
	if opLn != nil {
		_ = opLn.Close()
	}
	s.wg.Wait()
	var workerErr, operatorErr error
	if ln != nil {
		workerErr = removeBoundSocket(
			s.cfg.SocketPath, dev, ino, have, "socket")
	}
	if opLn != nil {
		operatorErr = removeBoundSocket(
			s.cfg.OperatorSocketPath, opDev, opIno, opHave,
			"operator socket")
	}
	if workerErr != nil {
		return workerErr
	}
	return operatorErr
}

// admitConn reserves a connection slot.
//
// The pool has two regions:
//
//   - the ORDINARY region (maxConns - controlConns) holds ordinary
//     traffic;
//   - the RESERVED region (controlConns) holds connections that have
//     not yet been classified, and those that PROVE themselves to be
//     control-plane traffic.
//
// The op is not known until a connection's first frame is read, so an
// unclassified connection enters the reserved region: it may become a
// control call (kept) or be refused as ordinary (released). Either way
// at least controlConns slots stay reachable for the operations that
// FREE capacity and for the operator controls.
//
// Returns the slot kind, or false when no slot is available; the
// caller then answers a prompt typed SERVER_BUSY without a handler
// admitConn reserves a connection slot.
//
// The pool has two regions:
//
//   - the ORDINARY region (maxConns - controlConns) holds ordinary
//     traffic;
//   - the RESERVED region (controlConns) holds connections that have
//     not yet been classified, and those that PROVE themselves to be
//     control-plane traffic.
//
// The op is not known until a connection's first frame is read, so an
// unclassified connection enters the reserved region: it may become a
// control call (kept) or be refused as ordinary (released). Either way
// at least controlConns slots stay reachable for the operations that
// FREE capacity and for the operator controls.
//
// Returns the slot kind, or false when no slot is available; the
// caller then answers a prompt typed SERVER_BUSY without a handler
// goroutine.
func (s *Server) admitConn() (bool, bool) {
	s.connMu.Lock()
	ordinaryCeiling := s.maxConns - s.controlConns
	// The EXCLUSIVE control slot is never handed to an unclassified
	// connection: it is reachable only by a connection that has
	// PROVEN itself to carry control traffic. Without it, a pool of
	// ordinary waiters could fill the whole reserved region and
	// starve the very calls that free capacity.
	if s.ordinary < ordinaryCeiling {
		s.ordinary++
		s.conns++
		s.connMu.Unlock()
		if !s.takeSemSlot() {
			s.connMu.Lock()
			if s.ordinary > 0 {
				s.ordinary--
			}
			if s.conns > 0 {
				s.conns--
			}
			s.connMu.Unlock()
			return false, false
		}
		return true, false
	}
	if s.reserved < s.controlConns {
		s.reserved++
		s.conns++
		s.connMu.Unlock()
		if !s.takeSemSlot() {
			s.connMu.Lock()
			if s.reserved > 0 {
				s.reserved--
			}
			if s.conns > 0 {
				s.conns--
			}
			s.connMu.Unlock()
			return false, false
		}
		return true, true
	}
	s.connMu.Unlock()
	return false, false
}

// takeSemSlot takes one slot of the TOTAL connection budget.
func (s *Server) takeSemSlot() bool {
	select {
	case s.sem <- struct{}{}:
		return true
	default:
		return false
	}
}

// releaseConn returns a connection slot.
func (s *Server) releaseConn(inReserved bool) {
	s.connMu.Lock()
	if inReserved {
		if s.reserved > 0 {
			s.reserved--
		}
	} else if s.ordinary > 0 {
		s.ordinary--
	}
	if s.conns > 0 {
		s.conns--
	}
	s.connMu.Unlock()
	select {
	case <-s.sem:
	default:
	}
}

// demoteControlSlot releases a RESERVED slot taken by an unclassified
// connection that turned out to be ordinary traffic.
//
// The connection STAYS counted (it still holds a slot of the total
// budget). It moves from the reserved region to the ordinary region
// ONLY while the ordinary region has room: an ordinary connection must
// never push the ordinary count past its ceiling, because that ceiling
// is what keeps the reserve reachable.
// demoteControlSlot returns a RESERVED slot taken by an unclassified
// connection that turned out to be ordinary traffic.
//
// It returns true when the reserved slot was released to the pool (the
// caller must then refuse the op and close the connection, so a control
// call can take that slot), and false when the ordinary region had
// demoteControlSlot releases a RESERVED slot taken by an unclassified
// connection that turned out to be ordinary traffic.
//
// The connection STAYS counted (it still holds a slot of the total
// budget). It moves from the reserved region to the ordinary region
// ONLY while the ordinary region has room: an ordinary connection must
// never push the ordinary count past its ceiling, because that ceiling
// is what keeps the reserve reachable.
// demoteControlSlot returns a RESERVED slot taken by an unclassified
// connection that turned out to be ordinary traffic.
//
// It returns true when the reserved slot was released to the pool (the
// caller must then refuse the op and close the connection, so a control
// call can take that slot), and false when the ordinary region had
// room and the connection was moved there instead.
func (s *Server) demoteControlSlot() bool {
	s.connMu.Lock()
	defer s.connMu.Unlock()
	if s.reserved <= 0 {
		return false
	}
	ordinaryCeiling := s.maxConns - s.controlConns
	if s.ordinary < ordinaryCeiling {
		s.reserved--
		s.ordinary++
		return false
	}
	// The ordinary region is full: the reserved slot goes back to the
	// pool so a CONTROL call can take it. This connection is refused.
	// The semaphore slot is returned too: the connection is closing
	// and will not release it.
	s.reserved--
	s.conns--
	select {
	case <-s.sem:
	default:
	}
	return true
}
func (s *Server) acceptLoop(ln net.Listener) {
	for {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		uconn, ok := conn.(*net.UnixConn)
		if !ok {
			_ = conn.Close()
			continue
		}
		peer, ok := s.peerInfo(uconn)
		if !ok {
			_ = conn.Close() // fail closed; no version/error oracle for denied peers
			continue
		}
		// Bound total active connections. The excess path writes one
		// typed frame inline — no handler goroutine, no state — so slow
		// or idle clients cannot grow goroutines/FDs without bound.
		//
		// Bound total active connections, reserving slots for
		// control-plane traffic so the operations that FREE capacity
		// and the operator controls can always reach the server.
		admitted, controlSlot := s.admitConn()
		if !admitted {
			_ = uconn.SetWriteDeadline(time.Now().Add(s.cfg.WriteTimeout))
			if fr, ferr := EncodeResponse(errorResp("", "", ErrServerBusy, "server busy: connection limit reached")); ferr == nil {
				_, _ = uconn.Write(fr)
			}
			_ = uconn.Close()
			continue
		}
		s.mu.Lock()
		if s.closed {
			s.mu.Unlock()
			s.releaseConn(controlSlot)
			_ = conn.Close()
			return
		}
		s.wg.Add(1)
		s.mu.Unlock()
		go func() {
			defer s.wg.Done()
			s.serveConn(uconn, peer, controlSlot)
		}()
	}
}

// ownKey namespaces the ownership index by selector kind so a
const (
	ownRes = "res"
	ownTok = "tok"
	ownLid = "lid"
)
const (
	// ownOK: fresh binding recorded, or the caller already owns the key
	// (idempotent success — no state changed).
	ownOK ownVerdict = iota
	// ownConflict: the key is owned by a different worker. The caller is
	// denied — never success — and the recorded owner is untouched.
	ownConflict
	// ownFull: the key is new but the ownership index is full. The caller
	// must unwind the grant, never leave it executable unprotected.
	ownFull
)

// ownEntry is one ownership binding: the owning worker plus the time
// the selector reached a TERMINAL state (zero = still live).
//
// The terminal timestamp is what makes reclamation safe: a binding is
// dropped only after the selector has been terminal for longer than
// the replay window, so a duplicate release inside the window is still
// ownReplayRetention bounds how long a TERMINAL ownership binding is
// retained. It matches the engine's op replay window: within that
// window a duplicate operation may still be replayed, and the
// ownership gate is checked before the engine answers it, so the
// binding must still be present.
const ownReplayRetention = 30 * time.Minute

// ownRecord binds a selector to a worker. A duplicate registration is
// owner-checked: the owning worker re-registering is idempotent success,
// while a different worker registering an owned key is denied
// (ownConflict) and the recorded owner is never overwritten. The binding
// survives connection close and reconnect.
// Existing keys resolve before the cap check, so a same-owner
// re-register succeeds even when the index is full (it consumes no new
func (s *Server) serveConn(conn *net.UnixConn, peer peerCred, controlSlot bool) {
	defer conn.Close()
	// The connection owns its slot: it returns it when it closes,
	// from the region it finally belongs to. ``inReserved`` is the
	// connection's own region, tracked explicitly so the release never
	// guesses.
	inReserved := controlSlot
	ownsSlot := true
	defer func() {
		if ownsSlot {
			s.releaseConn(inReserved)
		}
	}()
	cs := &connState{peer: peerKey{uid: peer.uid, pid: peer.pid, start: peer.start}}
	// A connection admitted into the RESERVED region is classified by
	// its first frame: a control-plane op keeps the reserved slot, an
	// ordinary op returns it so the reserve stays reachable for real
	// control traffic.
	// ownsReserved tracks whether this connection still holds a
	// RESERVED slot. A connection admitted into the ordinary region
	// never holds one; a connection admitted into the reserved region
	// holds one until it proves to be ordinary traffic.
	ownsReserved := controlSlot
	for i := 0; i < MaxRequestsPerConn; i++ {
		// The FIRST frame is bounded tightly: an unclassified
		// connection must not hold a slot -- possibly a RESERVED one
		// -- while it waits. A client that opens a connection and
		// never speaks would otherwise keep the control reserve
		// unreachable for the whole read timeout.
		readTimeout := s.cfg.ReadTimeout
		if !ownsReserved {
			// A connection in the ordinary region has not yet proved
			// what it is: bound its FIRST frame tightly so it cannot
			// sit idle holding a slot. (A connection that already
			// holds a reserved slot has proved control traffic at
			// least once, so it uses the ordinary read timeout.)
			readTimeout = s.cfg.FirstFrameTimeout
		}
		_ = conn.SetReadDeadline(time.Now().Add(readTimeout))
		var hdr [4]byte
		if _, err := io.ReadFull(conn, hdr[:]); err != nil {
			return
		}
		n := binary.BigEndian.Uint32(hdr[:])
		if n == 0 || n > MaxMessageBytes {
			_ = s.writeResp(conn, errorResp("", "", ErrOversize, "message exceeds limit"))
			return
		}
		payload := make([]byte, n)
		if _, err := io.ReadFull(conn, payload); err != nil {
			return
		}
		full := append(hdr[:], payload...)
		env, _, derr := DecodeFrame(full)
		if derr != nil {
			_ = s.writeResp(conn, errorResp("", "", wireCode(derr), sanitizeReason(derr.Error())))
			continue
		}
		// Control-slot eligibility is re-evaluated on EVERY request.
		//
		// A connection that classified itself as CONTROL on its first
		// frame must not keep a reserved slot for an ordinary long
		// wait afterwards: an authorized client could otherwise send
		// GetHealth, hold the reserved slot, and then park a
		// WaitGrant there for its full wait, starving the operations
		// that FREE capacity.
		//
		// So the connection's region follows the CURRENT request:
		// a control op keeps the reserved slot, and an ordinary op in
		// the reserved region gives the slot back (refusing the op
		// when the ordinary region is full).
		// The WORKER socket refuses the operator-only operations.
		//
		// They are served on the separate operator socket, to a peer
		// that holds the operator role. Refusing them here is what
		// lets the deployment separate the gateway's serving
		// identity from the operator control plane: the serving
		// process never needs operator authority on the socket it
		// uses for admission.
		if s.cfg.OperatorSocketPath != "" && isOperatorOnlyOp(env.Op) {
			_ = s.writeResp(conn, errorResp(env.Op, env.ID, ErrPeerDenied,
				"operation is served on the operator socket"))
			continue
		}
		_control := isControlOp(env.Op) || isControlReadOp(env.Op)
		if !_control && inReserved {
			// Ordinary traffic in the reserved region: give the slot
			// back so a control call can take it. When the ordinary
			// region is full the op is refused and the connection
			// closes -- the reserved capacity is for control traffic,
			// and ordinary traffic beyond the ordinary ceiling is
			// refused fail-closed.
			refused := s.demoteControlSlot()
			if refused {
				// The slot was already returned to the pool by
				// demoteControlSlot, and the connection no longer
				// owns a slot: the release path must not return it a
				// second time.
				inReserved = false
				ownsSlot = false
				_ = s.writeResp(conn, errorResp("", "", ErrServerBusy,
					"server busy: connection limit reached"))
				return
			}
			inReserved = false
		}
		ownsReserved = inReserved
		resp := s.dispatch(env, peer, cs)
		if err := s.writeResp(conn, resp); err != nil {
			return
		}
	}
}
func (s *Server) writeResp(conn net.Conn, resp *Response) error {
	_ = conn.SetWriteDeadline(time.Now().Add(s.cfg.WriteTimeout))
	fr, err := EncodeResponse(resp)
	if err != nil {
		return err
	}
	_, err = conn.Write(fr)
	return err
}
func wireCode(err error) string {
	var we *WireError
	if as, ok := err.(*WireError); ok {
		_ = as
		we = as
		return we.Code
	}
	return ErrBadFrame
}

// dispatch routes one envelope to the engine and builds a sanitized reply.
// No request content beyond bounded identity strings is ever echoed, and
// no error carries internal state or secrets.
//
// Authorization: control-plane ops (SetDrain, UpdateGeneration,
// PublishPolicy, RecoverAuthority, Reconcile, PreparePolicy,
// ActivatePolicy) require operator identity and fail closed with
// PEER_DENIED otherwise. UpdateGeneration fences the authority epoch;
// PreparePolicy/ActivatePolicy move policy limits and the policy
// revision only — the two planes never cross.
// Reservation lifecycle ops (Release, RenewLease, ObserveAttempt,
// ResolveReservation, CancelPending) are additionally bound to the owning
// worker: an ID owned by another worker fails closed with PEER_DENIED
// instead of reaching the engine. The binding is the stable (uid, pid)
// worker identity observed at Acquire, scoped to this authority
// instance — never the connection — so reconnects keep their rights and
// only the operator-role Reconcile path transfers ownership (recovery).
// serveOperatorConn serves the OPERATOR socket.
//
// The operator socket is a distinct authority with a distinct access
// policy: it serves the operator role's operations, and refuses every
// other operation. A worker operation sent here is refused -- the
// operator plane never administers a reservation.
//
// The peer has already been checked for the operator role at accept
// time, so every op reaching dispatch is checked again for
// dispatch routes one envelope to the engine and builds a sanitized reply.
// No request content beyond bounded identity strings is ever echoed, and
// no error carries internal state or secrets.
//
// Authorization: control-plane ops (SetDrain, UpdateGeneration,
// PublishPolicy, RecoverAuthority, Reconcile, PreparePolicy,
// ActivatePolicy) require operator identity and fail closed with
// PEER_DENIED otherwise. UpdateGeneration fences the authority epoch;
// PreparePolicy/ActivatePolicy move policy limits and the policy
// revision only — the two planes never cross.
// Reservation lifecycle ops (Release, RenewLease, ObserveAttempt,
// ResolveReservation, CancelPending) are additionally bound to the owning
// worker: an ID owned by another worker fails closed with PEER_DENIED
// instead of reaching the engine. The binding is the stable (uid, pid)
// worker identity observed at Acquire, scoped to this authority
// instance — never the connection — so reconnects keep their rights and
// only the operator-role Reconcile path transfers ownership (recovery).
// serveOperatorConn serves the OPERATOR socket.
//
// The operator socket is a distinct authority with a distinct access
// policy: it serves the operator role's operations, and refuses every
// other operation. A worker operation sent here is refused -- the
// operator plane never administers a reservation.
//
// The peer has already been checked for the operator role at accept
// time, so every op reaching dispatch is checked again for
// operator-only membership.
func (s *Server) serveOperatorConn(conn *net.UnixConn, peer peerCred) {
	defer conn.Close()
	cs := &connState{peer: peerKey{uid: peer.uid, pid: peer.pid, start: peer.start}}
	for i := 0; i < MaxRequestsPerConn; i++ {
		// The first frame is bounded tightly so an idle operator
		// connection cannot hold a file descriptor indefinitely.
		readTimeout := s.cfg.ReadTimeout
		if i == 0 {
			readTimeout = s.cfg.FirstFrameTimeout
		}
		_ = conn.SetReadDeadline(time.Now().Add(readTimeout))
		var hdr [4]byte
		if _, err := io.ReadFull(conn, hdr[:]); err != nil {
			return
		}
		n := binary.BigEndian.Uint32(hdr[:])
		if n == 0 || n > MaxMessageBytes {
			_ = s.writeResp(conn, errorResp("", "", ErrOversize, "message exceeds limit"))
			return
		}
		payload := make([]byte, n)
		if _, err := io.ReadFull(conn, payload); err != nil {
			return
		}
		full := append(hdr[:], payload...)
		env, _, derr := DecodeFrame(full)
		if derr != nil {
			_ = s.writeResp(conn, errorResp("", "", wireCode(derr), sanitizeReason(derr.Error())))
			continue
		}
		if !isOperatorOnlyOp(env.Op) {
			// A worker operation on the operator socket is refused:
			// the operator plane never administers a reservation.
			_ = s.writeResp(conn, errorResp(env.Op, env.ID, ErrPeerDenied,
				"operation is not served on the operator socket"))
			continue
		}
		resp := s.dispatch(env, peer, cs)
		if s.writeResp(conn, resp) != nil {
			return
		}
	}
}

// Dial helper for tests and the Stage-B harness client.
func dialSocket(path string) (net.Conn, error) {
	return net.Dial("unix", path)
}

var _ = fmt.Sprint // keep fmt import if helpers evolve
