// Command concurrencyd runs the Go admission authority on a Unix socket.
// Stage A: standalone qualification only — no production traffic.
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"
	"time"

	conc "locus-concurrency"
)

// durableStateDir describes the verified durable state of an authority.
//
// The INITIALIZATION MARKER is what distinguishes "this authority has
// never been initialized" (a legitimate first installation) from
// "the expected durable state disappeared" (a failure that must NOT
// silently mint a fresh authority over lost history).
type durableStateDir struct {
	dir        string
	ledgerPath string
	markerPath string
	lockPath   string
	// lockFile holds the EXCLUSIVE advisory writer lock for the
	// process lifetime.
	//
	// The file handle MUST be retained: os.File installs a finalizer
	// that closes the descriptor when the object is collected. A
	// lockFile that is merely a local variable therefore releases the
	// lock during a garbage collection -- long before the process
	// exits -- and a second daemon could then open the same ledger for
	// writing. The handle is owned by this process-lifetime value and
	// is closed explicitly during shutdown, after the authority has
	// stopped writing.
	lockFile *os.File
}

// Close releases the writer lock. It must be called AFTER the
// authority has stopped writing: closing the descriptor releases the
// flock, and a second daemon must not be able to open the ledger for
// writing while this one can still append to it.
func (d *durableStateDir) Close() {
	if d == nil || d.lockFile == nil {
		return
	}
	lock := d.lockFile
	d.lockFile = nil
	// Unlock explicitly before closing so the release is immediate
	// and does not depend on the descriptor's finalizer.
	_ = syscall.Flock(int(lock.Fd()), syscall.LOCK_UN)
	_ = lock.Close()
}

// verifyDurableStateDir prepares the durable state directory for
// production startup.
//
// It:
//   - creates the directory with 0700 if absent (first installation),
//   - REFUSES a symlinked directory or ledger path (a substituted
//     path could redirect durable state elsewhere),
//   - verifies the directory is owned by the daemon's own UID and is
//     not group/other writable,
//   - takes an EXCLUSIVE advisory writer lock held for the process
//     lifetime, so a second daemon cannot open the same ledger for
//     writing.
//
// It returns the marker path. The marker exists only after a first
// initialization has actually committed durable state.
func verifyDurableStateDir(dir, ledgerPath string) (*durableStateDir, error) {
	abs, err := filepath.Abs(dir)
	if err != nil {
		return nil, fmt.Errorf("state dir path: %w", err)
	}
	absLedger, err := filepath.Abs(ledgerPath)
	if err != nil {
		return nil, fmt.Errorf("ledger path: %w", err)
	}
	if absLedger != abs && !strings.HasPrefix(absLedger, abs+string(os.PathSeparator)) {
		return nil, fmt.Errorf("ledger %q must live inside the state directory %q", absLedger, abs)
	}
	// A symlinked state directory or ledger can redirect durable
	// state somewhere else: refuse rather than write through it.
	for _, p := range []string{abs, absLedger} {
		if fi, lerr := os.Lstat(p); lerr == nil && fi.Mode()&os.ModeSymlink != 0 {
			return nil, fmt.Errorf("refusing symlinked durable path %q", p)
		}
	}
	if err := os.MkdirAll(abs, 0o700); err != nil {
		return nil, fmt.Errorf("state dir create: %w", err)
	}
	fi, err := os.Stat(abs)
	if err != nil {
		return nil, fmt.Errorf("state dir stat: %w", err)
	}
	if !fi.IsDir() {
		return nil, fmt.Errorf("state dir %q is not a directory", abs)
	}
	if fi.Mode().Perm()&0o077 != 0 {
		return nil, fmt.Errorf("state dir %q must not be group/other accessible (mode %04o)", abs, fi.Mode().Perm())
	}
	if os.Geteuid() == 0 {
		// Running as root: ownership cannot be verified against a
		// non-root user, so only the mode check above applies.
		_ = fi
	} else if st, ok := fi.Sys().(*syscall.Stat_t); ok {
		if int(st.Uid) != os.Geteuid() {
			return nil, fmt.Errorf("state dir %q is owned by uid %d, not by this process (%d)", abs, st.Uid, os.Geteuid())
		}
	}
	// The ledger's parent directory must be the verified state dir.
	if err := os.MkdirAll(filepath.Dir(absLedger), 0o700); err != nil {
		return nil, fmt.Errorf("ledger dir create: %w", err)
	}
	// EXCLUSIVE writer lock: a second daemon must not open the same
	// ledger for writing. The lock is held for the process lifetime.
	//
	// The open file handle is RETAINED by the returned owner: an
	// os.File that goes out of scope is closed by its finalizer during
	// garbage collection, which would release the flock while this
	// daemon is still running and still able to append to the ledger.
	lockPath := filepath.Join(abs, ".concurrencyd.lock")
	lockFile, err := os.OpenFile(lockPath, os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		return nil, fmt.Errorf("writer lock open: %w", err)
	}
	if err := syscall.Flock(int(lockFile.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		_ = lockFile.Close()
		return nil, fmt.Errorf("another concurrencyd already holds the writer lock for %q: %w", abs, err)
	}
	return &durableStateDir{
		dir:        abs,
		ledgerPath: absLedger,
		markerPath: filepath.Join(abs, ".concurrencyd.initialized"),
		lockPath:   lockPath,
		lockFile:   lockFile,
	}, nil
}

// markDurableInitialized records that durable state has actually been
// committed. The marker is fsync'd (file AND directory) before the
// daemon serves, so a crash after this point leaves an ESTABLISHED
// authority whose missing ledger is a failure, not a fresh start.
func markDurableInitialized(markerPath string) error {
	if markerPath == "" {
		return nil
	}
	if err := os.WriteFile(markerPath, []byte("locus-concurrency-initialized v1\n"), 0o600); err != nil {
		return fmt.Errorf("initialization marker write: %w", err)
	}
	f, err := os.Open(markerPath)
	if err != nil {
		return fmt.Errorf("initialization marker open: %w", err)
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return fmt.Errorf("initialization marker fsync: %w", err)
	}
	_ = f.Close()
	dir, err := os.Open(filepath.Dir(markerPath))
	if err != nil {
		return fmt.Errorf("state dir open: %w", err)
	}
	defer dir.Close()
	if err := dir.Sync(); err != nil {
		return fmt.Errorf("state dir fsync: %w", err)
	}
	return nil
}

// parseUIDList parses a comma-separated UID list for --worker-uids and
// --operator-uids. Empty means none; malformed entries fail the daemon
// closed.
func parseUIDList(raw string) []uint32 {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil
	}
	var out []uint32
	for _, part := range strings.Split(raw, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		var v uint64
		if _, err := fmt.Sscanf(part, "%d", &v); err != nil || v > 0xffffffff {
			fmt.Fprintln(os.Stderr, "invalid --operator-uids entry:", part)
			os.Exit(1)
		}
		out = append(out, uint32(v))
	}
	return out
}

func main() {
	sock := flag.String("socket", "/run/locus/concurrency.sock", "unix socket path")
	gwCap := flag.Int("gateway-capacity", 64, "gateway-wide concurrency cap")
	reserve := flag.Int("foreground-reserve", 4, "slots held for foreground traffic")
	provCap := flag.Int("provider-cap", 32, "default per-provider cap")
	maxQueue := flag.Int("max-queue-depth", 64, "bounded per-provider queue depth")
	perClientQueue := flag.Int("per-client-queue", 8, "max queued entries per client per provider")
	workerUIDs := flag.String("worker-uids", "", "comma-separated worker service UIDs allowed reservation and read-only ops (Acquire, Release, CancelPending, observation); empty means only the daemon's own effective UID")
	socketGroup := flag.Int("socket-group", 0, "numeric GID granted access to the control socket (the socket is 0660 root:group when set, 0600 otherwise); the group makes the socket REACHABLE for an authorized non-root service identity and never grants an operator role")
	opUIDs := flag.String("operator-uids", "", "comma-separated operator service UIDs allowed control-plane ops (SetDrain, policy activation, reconcile); required unless --allow-inferred-operators is set")
	opSock := flag.String("operator-socket", "", "optional SECOND unix socket serving ONLY the operator role's operations (SetDrain, policy activation, reconcile); the worker socket refuses them when this is set, so a serving gateway worker never needs operator authority to install its policy")
	allowInferred := flag.Bool("allow-inferred-operators", false, "explicitly acknowledge single-identity operation: operator role defaults to the allowed UID set (SO_PEERCRED cannot separate same-user processes; keep the socket directory private and broker control through the gateway)")
	retryPercent := flag.Float64("retry-percent", 20, "concurrent retry budget, percent of scope actives")
	retryFloor := flag.Int("retry-floor", 3, "concurrent retry budget floor")
	snapPath := flag.String("snapshot-path", "", "durable snapshot file: restore on start, export on SIGTERM/SIGINT")
	ledgerPath := flag.String("ledger-path", "", "write-ahead ledger file: replay on start, fsync every commit (durable restart recovery)")
	durable := flag.Bool("durable", false, "production/durable mode: a ledger path is REQUIRED, an established state directory is replayed (never silently re-initialized), and the ledger is held under an exclusive writer lock for the process lifetime")
	gcAfterLock := flag.Bool("gc-after-lock", false, "test-only: force a garbage collection after taking the writer lock, to prove the lock handle is retained for the process lifetime")
	stateDir := flag.String("state-dir", "", "durable state directory: holds the ledger, the initialization marker, and the writer lock (required in durable mode)")
	flag.Parse()

	cfg := conc.Config{
		GatewayCapacity:     *gwCap,
		ForegroundReserve:   *reserve,
		DefaultProviderCap:  *provCap,
		MaxQueueDepth:       *maxQueue,
		PerClientQueueLimit: *perClientQueue,
		RetryPercent:        *retryPercent,
		RetryMinFloor:       *retryFloor,
	}
	if *durable {
		// Production/durable mode: a WAL path is MANDATORY. A daemon
		// that silently starts with no durable history would mint a
		// fresh authority over missing expected state, losing every
		// outstanding reservation and every reconcile record.
		if *ledgerPath == "" {
			fmt.Fprintln(os.Stderr, "--durable requires --ledger-path")
			os.Exit(1)
		}
		if *stateDir == "" {
			fmt.Fprintln(os.Stderr, "--durable requires --state-dir")
			os.Exit(1)
		}
	}
	var durableState *durableStateDir
	if *durable {
		// Verify the durable state BEFORE opening the ledger: the
		// writer lock, ownership, and mode checks all run first, and a
		// second daemon is refused here.
		state, verr := verifyDurableStateDir(*stateDir, *ledgerPath)
		if verr != nil {
			fmt.Fprintln(os.Stderr, "durable state:", verr)
			os.Exit(1)
		}
		// The owner retains the writer lock handle for the process
		// lifetime. It must stay reachable: an os.File that is merely
		// a local would be closed by its finalizer during garbage
		// collection, releasing the flock while this daemon still
		// writes to the ledger.
		durableState = state
		if *gcAfterLock {
			// Test-only: the lock handle is now reachable ONLY
			// through the process-lifetime owner. If the owner did
			// not retain it, this collection would close the
			// descriptor and release the flock while this daemon
			// still writes to the ledger.
			runtime.GC()
			runtime.GC()
			time.Sleep(50 * time.Millisecond)
		}
		// Distinguish FIRST INITIALIZATION from LOSS of previously
		// initialized state. An established authority whose ledger
		// vanished must REFUSE to start: silently minting a fresh
		// authority over lost history would abandon every outstanding
		// reservation.
		if _, merr := os.Stat(durableState.markerPath); merr == nil {
			if st, serr := os.Stat(*ledgerPath); serr != nil || st.Size() == 0 {
				fmt.Fprintln(os.Stderr,
					"durable state: this authority was already initialized but its ledger is missing or empty; refusing to start a fresh authority over lost history")
				os.Exit(1)
			}
		} else if !os.IsNotExist(merr) {
			fmt.Fprintln(os.Stderr, "durable state: initialization marker:", merr)
			os.Exit(1)
		}
	}
	var eng *conc.Engine
	if *ledgerPath != "" {
		eng = openWithLedger(cfg, *ledgerPath, *snapPath)
	}
	if eng == nil {
		eng = openWithSnapshot(cfg, *snapPath)
	}
	if eng == nil {
		eng = conc.NewEngine(cfg, nil)
	}
	srv := conc.NewServer(conc.ServerConfig{
		SocketPath:             *sock,
		AllowedUIDs:            parseUIDList(*workerUIDs),
		OperatorUIDs:           parseUIDList(*opUIDs),
		AllowInferredOperators: *allowInferred,
		SocketGroup:            *socketGroup,
		OperatorSocketPath:     *opSock,
	}, eng)
	if err := srv.Listen(); err != nil {
		fmt.Fprintln(os.Stderr, "listen:", err)
		os.Exit(1)
	}
	if *durable {
		// Durable state is now committed: mark the authority
		// initialized (fsync'd) so a later start treats a missing
		// ledger as a FAILURE rather than a fresh initialization.
		if merr := markDurableInitialized(durableState.markerPath); merr != nil {
			fmt.Fprintln(os.Stderr, "durable state:", merr)
			os.Exit(1)
		}
	}
	fmt.Println("concurrency authority epoch", eng.Epoch(), "on", *sock)
	if eng.IsRecoveryPending() {
		fmt.Println("recovery mode: new grants refused until an authenticated worker reconciles outstanding liability")
		go watchRecovery(eng)
	} else {
		fmt.Println("ready")
	}
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
	<-sig
	if *snapPath != "" {
		// Best-effort durable evidence for the next start. The ledger
		// (when configured) is the authoritative durable path: every
		// commit is already fsync'd, so a SIGKILL loses at most the
		// in-flight call and the next start replays it.
		if raw, jerr := json.Marshal(eng.Export()); jerr != nil {
			fmt.Fprintln(os.Stderr, "snapshot export:", jerr)
		} else if werr := os.WriteFile(*snapPath, raw, 0600); werr != nil {
			fmt.Fprintln(os.Stderr, "snapshot write:", werr)
		}
	}
	// SHUTDOWN ORDERING.
	//
	// The server is closed FIRST: that stops accepting connections and
	// DRAINS the handlers that are already running. Only then is the
	// ledger closed.
	//
	// Closing the ledger first would leave a window in which an
	// in-flight handler attempts a state-changing operation against an
	// already-closed WAL: the operation could be acknowledged as
	// successful while nothing was durably written. Draining first
	// means every in-flight operation either committed durably before
	// the close, or received an explicit failure.
	_ = srv.Close()
	if lh := eng.Ledger(); lh != nil {
		if cerr := lh.Close(); cerr != nil {
			fmt.Fprintln(os.Stderr, "ledger close:", cerr)
		}
	}
	// Release the writer lock LAST: the authority has stopped writing,
	// so a second daemon may now open the same ledger for writing.
	if durableState != nil {
		durableState.Close()
	}
}

// watchRecovery reports the single transition that matters after a
// ledger replay: the outstanding liability has been represented by an
// authenticated Reconcile and the authority is granting again.
func watchRecovery(eng *conc.Engine) {
	t := time.NewTicker(time.Second)
	defer t.Stop()
	for range t.C {
		if !eng.IsRecoveryPending() {
			fmt.Println("recovery complete: liability reconciled, ready")
			return
		}
	}
}

// openWithLedger restores durable state from the write-ahead ledger:
//   - a non-empty ledger replays (fencing to a new epoch) and stays
//     attached, entering recovery mode while liability is outstanding;
//   - a missing or empty ledger starts fresh, or migrates a snapshot when
//     one is present (restored base is recorded into the ledger).
func openWithLedger(cfg conc.Config, ledgerPath, snapPath string) *conc.Engine {
	if st, serr := os.Stat(ledgerPath); serr == nil && st.Size() > 0 {
		eng, rep, rerr := conc.RecoverFromLedger(ledgerPath, cfg, nil)
		if rerr != nil {
			fmt.Fprintln(os.Stderr, "ledger replay:", rerr)
			os.Exit(1)
		}
		fmt.Println("ledger replay:", rep.Records, "records,", rep.Discarded, "discarded,",
			rep.Active, "active +", rep.Uncertain, "uncertain +",
			rep.Requeued, "requeued at epoch", rep.Epoch)
		return eng
	} else if serr != nil && !os.IsNotExist(serr) {
		fmt.Fprintln(os.Stderr, "ledger stat:", serr)
		os.Exit(1)
	}
	var eng *conc.Engine
	var snap *conc.Snapshot
	var snapEpoch uint64
	if snapPath != "" {
		if raw, rerr := os.ReadFile(snapPath); rerr == nil && len(raw) > 0 {
			var s conc.Snapshot
			if jerr := json.Unmarshal(raw, &s); jerr != nil {
				fmt.Fprintln(os.Stderr, "snapshot decode:", jerr)
				os.Exit(1)
			}
			snapEpoch = s.Epoch
			if s.AuthorityEpoch > snapEpoch {
				snapEpoch = s.AuthorityEpoch
			}
			newEpoch := snapEpoch + 1
			var rep conc.RestoreReport
			var werr *conc.WireError
			eng, rep, werr = conc.Restore(cfg, nil, s, newEpoch)
			if werr != nil {
				fmt.Fprintln(os.Stderr, "snapshot restore:", werr.Code, werr.Reason)
				os.Exit(1)
			}
			fmt.Println("restored", rep.Active, "active +", rep.Uncertain, "uncertain +",
				rep.Requeued, "requeued,", rep.Dropped, "dropped at epoch", rep.Epoch)
			snap = &s
		}
	}
	if eng == nil {
		eng = conc.NewEngine(cfg, nil)
	}
	l, oerr := conc.OpenLedger(ledgerPath)
	if oerr != nil {
		fmt.Fprintln(os.Stderr, "ledger open:", oerr)
		os.Exit(1)
	}
	if aerr := eng.AttachLedger(l); aerr != nil {
		fmt.Fprintln(os.Stderr, "ledger attach:", aerr)
		os.Exit(1)
	}
	if snap != nil {
		if berr := eng.AppendBaseline(*snap, snapEpoch+1); berr != nil {
			fmt.Fprintln(os.Stderr, "ledger baseline:", berr)
			os.Exit(1)
		}
	}
	return eng
}

// openWithSnapshot is the legacy start path: restore a snapshot file when
// present, fencing the replaced instance. Without a ledger this loses
// in-flight state on SIGKILL and the next start runs fresh.
func openWithSnapshot(cfg conc.Config, snapPath string) *conc.Engine {
	if snapPath == "" {
		return nil
	}
	if raw, rerr := os.ReadFile(snapPath); rerr == nil && len(raw) > 0 {
		var snap conc.Snapshot
		if jerr := json.Unmarshal(raw, &snap); jerr != nil {
			fmt.Fprintln(os.Stderr, "snapshot decode:", jerr)
			os.Exit(1)
		}
		// The restarted instance must fence the replaced one:
		// the new epoch exceeds anything the snapshot saw.
		newEpoch := snap.Epoch + 1
		if snap.AuthorityEpoch >= newEpoch {
			newEpoch = snap.AuthorityEpoch + 1
		}
		var rep conc.RestoreReport
		var werr *conc.WireError
		var eng *conc.Engine
		eng, rep, werr = conc.Restore(cfg, nil, snap, newEpoch)
		if werr != nil {
			fmt.Fprintln(os.Stderr, "snapshot restore:", werr.Code, werr.Reason)
			os.Exit(1)
		}
		fmt.Println("restored", rep.Active, "active +", rep.Uncertain, "uncertain +",
			rep.Requeued, "requeued,", rep.Dropped, "dropped at epoch", rep.Epoch)
		return eng
	}
	return nil
}
