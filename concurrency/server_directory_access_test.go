package concurrency

import (
	"os"
	"path/filepath"
	"syscall"
	"testing"
)

// The socket's ACCESS policy is a CHAIN, and the directory is the
// first link.
//
// A peer reaches a Unix socket by TRAVERSING the socket's parent
// directory. The socket's own group grant is worthless if the
// directory that holds it is not traversable by that group: the peer
// cannot get to the socket file at all.
//
// The daemon creates the socket's directory when it is missing. That
// directory must be traversable by the socket's group, or the group
// grant is unreachable -- which is exactly the deployment defect the
// audit named ("a gateway belonging only to locus-gateway cannot
// traverse /run/locus-concurrency/").
//
// This was found by running the REAL daemon under a distinct identity
// and connecting from another: the socket was 0660 and group-owned,
// yet the connection was reset because the DIRECTORY was 0700.

// TestTheDaemonCreatedSocketDirectoryIsGroupTraversable proves the
// directory the daemon creates is traversable by the socket's group.
func TestTheDaemonCreatedSocketDirectoryIsGroupTraversable(t *testing.T) {
	gid := uint32(os.Getgid())
	dir := filepath.Join(t.TempDir(), "run")
	// The parent exists; the socket's directory does NOT, so the
	// daemon creates it.
	if err := os.MkdirAll(filepath.Dir(dir), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := ensureParentDir(dir, int(gid)); err != nil {
		t.Fatal(err)
	}
	fi, err := os.Stat(dir)
	if err != nil {
		t.Fatal(err)
	}
	if fi.Mode().Perm()&0o010 == 0 {
		t.Fatalf("the socket directory mode = %04o, want the GROUP to "+
			"have search permission: without it the socket's group "+
			"grant is unreachable", fi.Mode().Perm())
	}
	// "other" must not be able to traverse it.
	if fi.Mode().Perm()&0o001 != 0 {
		t.Fatalf("the socket directory mode = %04o, want 'other' to "+
			"have no access", fi.Mode().Perm())
	}
}

// The directory's GROUP must be the socket's group: the group that
// can traverse the directory is the group that owns the socket inside
// it.
func TestTheDaemonCreatedSocketDirectoryIsOwnedByTheSocketGroup(t *testing.T) {
	gid := uint32(os.Getgid())
	dir := filepath.Join(t.TempDir(), "run")
	if err := ensureParentDir(dir, int(gid)); err != nil {
		t.Fatal(err)
	}
	fi, err := os.Stat(dir)
	if err != nil {
		t.Fatal(err)
	}
	st, ok := fi.Sys().(*syscall.Stat_t)
	if !ok {
		t.Skip("stat is not a syscall.Stat_t on this platform")
	}
	if uint32(st.Gid) != gid {
		t.Fatalf("the socket directory gid = %d, want the socket group "+
			"%d: the group that can traverse the directory must own "+
			"the socket inside it", st.Gid, gid)
	}
}

// An EXISTING directory the group cannot traverse makes the socket's
// group grant UNREACHABLE. The daemon must report that rather than
// silently binding a socket nobody but the owner can reach.
func TestTheDaemonRefusesAnUntraversableSocketDirectory(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "run")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	err := ensureParentDir(dir, int(os.Getgid()))
	if err == nil {
		t.Fatal("the daemon must refuse a socket directory the socket's " +
			"group cannot traverse")
	}
}

// Without a socket group there is no group grant to protect, so the
// directory may stay private.
func TestAPrivateSocketDirectoryIsFineWithoutASocketGroup(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "run")
	if err := ensureParentDir(dir, 0); err != nil {
		t.Fatal(err)
	}
	fi, err := os.Stat(dir)
	if err != nil {
		t.Fatal(err)
	}
	if fi.Mode().Perm()&0o077 != 0 {
		t.Fatalf("the socket directory mode = %04o, want it private "+
			"when no socket group is configured", fi.Mode().Perm())
	}
}
