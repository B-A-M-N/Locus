package main

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"
)

// waitForMarker waits for the durable initialization marker to appear.
func waitForMarker(t *testing.T, path string) {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		if _, err := os.Stat(path); err == nil {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("durable initialization marker %q never appeared", path)
}

// Production/durable startup lifecycle.
//
// The daemon must distinguish a FIRST INITIALIZATION (a legitimate
// install) from the LOSS of previously initialized state (a failure).
// An established authority whose ledger vanished must REFUSE to start:
// silently minting a fresh authority over lost history would abandon
// every outstanding reservation and every reconcile record.
//
// The acceptance matrix:
//   - First installation: initialize durable state intentionally.
//   - Normal restart: replay the existing WAL.
//   - SIGKILL during active work: retain outstanding reservations.
//   - Expected ledger missing: refuse production startup.
//   - Corrupt committed ledger: refuse startup.
//   - Second daemon opening the same ledger: refuse concurrent writer.

// buildDaemon builds the concurrencyd binary once per test run.
func buildDaemon(t *testing.T) string {
	t.Helper()
	if exe := os.Getenv("CONCURRENCYD_BIN"); exe != "" {
		return exe
	}
	out := filepath.Join(t.TempDir(), "concurrencyd")
	cmd := exec.Command("go", "build", "-o", out, ".")
	cmd.Env = append(os.Environ(), "GOCACHE="+os.Getenv("GOCACHE"))
	if b, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("go build concurrencyd failed: %v\n%s", err, b)
	}
	return out
}

// runDaemon runs the daemon and returns its combined output and exit code.
func runDaemon(t *testing.T, bin string, args ...string) (string, int) {
	t.Helper()
	cmd := exec.Command(bin, args...)
	out, err := cmd.CombinedOutput()
	code := 0
	if ee, ok := err.(*exec.ExitError); ok {
		code = ee.ExitCode()
	} else if err != nil {
		t.Fatalf("run daemon: %v\n%s", err, out)
	}
	return string(out), code
}

// durableDir creates a private (0700) durable state directory.
//
// t.TempDir() creates a 0775 directory; the daemon REFUSES a
// group/other-accessible durable state directory, so the test must
// create one that satisfies the production contract.
func durableDir(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	if err := os.Chmod(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	return dir
}

func durableArgs(stateDir, ledgerPath string, extra ...string) []string {
	args := []string{"--durable", "--state-dir", stateDir,
		"--ledger-path", ledgerPath, "--socket",
		filepath.Join(stateDir, "concurrency.sock"),
		"--allow-inferred-operators"}
	return append(args, extra...)
}

func TestDurableModeRequiresLedgerAndStateDir(t *testing.T) {
	bin := buildDaemon(t)
	dir := durableDir(t)

	// A durable daemon without a ledger path must refuse.
	out, code := runDaemon(t, bin, "--durable", "--state-dir", dir,
		"--socket", filepath.Join(dir, "s.sock"))
	if code == 0 {
		t.Fatalf("durable mode without --ledger-path must refuse; output:\n%s", out)
	}
	if !strings.Contains(out, "--ledger-path") {
		t.Fatalf("refusal must name the missing requirement; output:\n%s", out)
	}

	// A durable daemon without a state directory must refuse.
	out, code = runDaemon(t, bin, "--durable", "--ledger-path",
		filepath.Join(dir, "wal"), "--socket", filepath.Join(dir, "s.sock"))
	if code == 0 {
		t.Fatalf("durable mode without --state-dir must refuse; output:\n%s", out)
	}
	if !strings.Contains(out, "--state-dir") {
		t.Fatalf("refusal must name the missing requirement; output:\n%s", out)
	}
}

func TestDurableFirstInstallationThenRestartReplays(t *testing.T) {
	bin := buildDaemon(t)
	dir := durableDir(t)
	ledger := filepath.Join(dir, "wal")

	// FIRST INSTALLATION: the daemon starts, initializes durable
	// state, and creates the marker.
	cmd := exec.Command(bin, durableArgs(dir, ledger)...)
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	// Give it time to listen and mark itself initialized.
	waitForMarker(t, filepath.Join(dir, ".concurrencyd.initialized"))
	cmd.Process.Kill()
	cmd.Wait()

	if _, err := os.Stat(ledger); err != nil {
		t.Fatalf("first installation must create the ledger: %v", err)
	}

	// NORMAL RESTART: the ledger exists and is non-empty, so the
	// daemon must NOT treat this as a fresh initialization. It starts
	// and replays.
	cmd2 := exec.Command(bin, durableArgs(dir, ledger)...)
	out2 := &strings.Builder{}
	cmd2.Stdout = out2
	cmd2.Stderr = out2
	if err := cmd2.Start(); err != nil {
		t.Fatal(err)
	}
	time.Sleep(700 * time.Millisecond)
	alive := cmd2.Process.Signal(syscall.Signal(0)) == nil
	cmd2.Process.Kill()
	cmd2.Wait()
	if !alive {
		t.Fatalf("restart over an existing ledger must start; output:\n%s", out2.String())
	}
}

func TestDurableRefusesWhenExpectedLedgerDisappears(t *testing.T) {
	bin := buildDaemon(t)
	dir := durableDir(t)
	ledger := filepath.Join(dir, "wal")

	// First installation marks the authority initialized.
	cmd := exec.Command(bin, durableArgs(dir, ledger)...)
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	waitForMarker(t, filepath.Join(dir, ".concurrencyd.initialized"))
	cmd.Process.Kill()
	cmd.Wait()

	// The expected ledger DISAPPEARS. The authority was already
	// initialized, so this is LOSS of durable state, not a first
	// installation: the daemon must REFUSE.
	if err := os.Remove(ledger); err != nil {
		t.Fatal(err)
	}
	out, code := runDaemon(t, bin, durableArgs(dir, ledger)...)
	if code == 0 {
		t.Fatalf("durable startup must refuse when the expected ledger is missing; output:\n%s", out)
	}
	if !strings.Contains(out, "refusing to start") {
		t.Fatalf("refusal must explain the missing ledger; output:\n%s", out)
	}
}

func TestDurableRefusesWhenExpectedLedgerIsEmpty(t *testing.T) {
	bin := buildDaemon(t)
	dir := durableDir(t)
	ledger := filepath.Join(dir, "wal")

	cmd := exec.Command(bin, durableArgs(dir, ledger)...)
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	waitForMarker(t, filepath.Join(dir, ".concurrencyd.initialized"))
	cmd.Process.Kill()
	cmd.Wait()

	// An EMPTY ledger where a non-empty one is expected is the same
	// loss-of-history failure: refuse.
	if err := os.WriteFile(ledger, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	out, code := runDaemon(t, bin, durableArgs(dir, ledger)...)
	if code == 0 {
		t.Fatalf("durable startup must refuse when the expected ledger is empty; output:\n%s", out)
	}
}

func TestDurableRefusesASecondConcurrentWriter(t *testing.T) {
	bin := buildDaemon(t)
	dir := durableDir(t)
	ledger := filepath.Join(dir, "wal")

	first := exec.Command(bin, durableArgs(dir, ledger)...)
	if err := first.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		first.Process.Kill()
		first.Wait()
	}()
	waitForMarker(t, filepath.Join(dir, ".concurrencyd.initialized"))

	// A SECOND daemon must be refused: the writer lock is held for
	// the first process's lifetime.
	out, code := runDaemon(t, bin, durableArgs(dir, ledger)...)
	if code == 0 {
		t.Fatalf("a second daemon must be refused the writer lock; output:\n%s", out)
	}
	if !strings.Contains(out, "writer lock") {
		t.Fatalf("refusal must name the writer lock; output:\n%s", out)
	}
}

func TestDurableRefusesACorruptLedger(t *testing.T) {
	bin := buildDaemon(t)
	dir := durableDir(t)
	ledger := filepath.Join(dir, "wal")

	// A committed but corrupt ledger must refuse startup (the
	// existing hard failure on corruption is preserved).
	if err := os.WriteFile(ledger, []byte("this is not a valid ledger frame"), 0o600); err != nil {
		t.Fatal(err)
	}
	// Mark it initialized so the daemon does not treat it as a first
	// installation and try to re-initialize.
	if err := os.WriteFile(filepath.Join(dir, ".concurrencyd.initialized"),
		[]byte("locus-concurrency-initialized v1\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	out, code := runDaemon(t, bin, durableArgs(dir, ledger)...)
	if code == 0 {
		t.Fatalf("a corrupt ledger must refuse startup; output:\n%s", out)
	}
	if !strings.Contains(out, "ledger") {
		t.Fatalf("refusal must name the ledger failure; output:\n%s", out)
	}
}

// TestDurableWriterLockSurvivesGarbageCollection proves the writer lock
// is held for the PROCESS LIFETIME, not merely until a local variable
// goes out of scope.
//
// os.File installs a finalizer that closes the descriptor when the
// object is collected. A lock handle that is only a local variable is
// therefore released during garbage collection -- while the daemon is
// still running and still able to append to the ledger -- and a second
// daemon could then open the same ledger for writing.
//
// The FIRST daemon forces the collection: it must still hold the lock
// afterwards, so a second daemon is refused.
func TestDurableWriterLockSurvivesGarbageCollection(t *testing.T) {
	bin := buildDaemon(t)
	dir := durableDir(t)
	ledger := filepath.Join(dir, "wal")

	// The first daemon forces a GC cycle in ITS OWN process after
	// taking the lock. The lock handle must survive it.
	first := exec.Command(bin, durableArgs(dir, ledger,
		"--gc-after-lock")...)
	if err := first.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		first.Process.Kill()
		first.Wait()
	}()
	waitForMarker(t, filepath.Join(dir, ".concurrencyd.initialized"))

	// A second daemon must still be refused: the first one still
	// holds the writer lock after its own garbage collection.
	out, code := runDaemon(t, bin, durableArgs(dir, ledger)...)
	if code == 0 {
		t.Fatalf("a second daemon must be refused after the first "+
			"one's garbage collection; output:\n%s", out)
	}
	if !strings.Contains(out, "writer lock") {
		t.Fatalf("refusal must name the writer lock; output:\n%s", out)
	}
}
