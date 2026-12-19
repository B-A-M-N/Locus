package concurrency

import (
	"fmt"
	"net"
	"os"
	"path/filepath"
)

// bindSecureUnixSocket owns the shared filesystem and permission contract for
// worker and operator listeners. It does not publish listener state on Server.
func bindSecureUnixSocket(path, label string, socketGroup int) (
	net.Listener, uint64, uint64, bool, error) {
	if len(path) > maxUnixPathLen {
		return nil, 0, 0, false, fmt.Errorf(
			"%s path exceeds %d bytes", label, maxUnixPathLen)
	}
	dir := filepath.Dir(path)
	if dir == "" || dir == path {
		return nil, 0, 0, false, fmt.Errorf("invalid %s path %q", label, path)
	}
	if err := ensureParentDir(dir, socketGroup); err != nil {
		return nil, 0, 0, false, err
	}
	if fi, lerr := os.Lstat(path); lerr == nil {
		if fi.Mode()&os.ModeSymlink != 0 {
			return nil, 0, 0, false, fmt.Errorf(
				"%s path %s is a symlink: refusing", label, path)
		}
		if fi.Mode()&os.ModeSocket == 0 {
			return nil, 0, 0, false, fmt.Errorf(
				"%s path %s exists and is not a socket: refusing", label, path)
		}
		if conn, derr := net.Dial("unix", path); derr == nil {
			_ = conn.Close()
			return nil, 0, 0, false, fmt.Errorf(
				"%s path %s already live", label, path)
		}
		if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
			return nil, 0, 0, false, err
		}
	} else if !os.IsNotExist(lerr) {
		return nil, 0, 0, false, lerr
	}
	ln, err := net.Listen("unix", path)
	if err != nil {
		return nil, 0, 0, false, err
	}
	if uln, ok := ln.(*net.UnixListener); ok {
		uln.SetUnlinkOnClose(false)
	}
	sockMode := os.FileMode(0o600)
	if socketGroup > 0 {
		sockMode = 0o660
	}
	if err := os.Chmod(path, sockMode); err != nil {
		_ = ln.Close()
		_ = os.Remove(path)
		return nil, 0, 0, false, err
	}
	if socketGroup > 0 {
		if err := os.Chown(path, -1, socketGroup); err != nil {
			_ = ln.Close()
			_ = os.Remove(path)
			return nil, 0, 0, false, fmt.Errorf(
				"%s group %d: %w", label, socketGroup, err)
		}
	}
	fi, err := os.Lstat(path)
	if err != nil {
		_ = ln.Close()
		return nil, 0, 0, false, err
	}
	if fi.Mode()&os.ModeSymlink != 0 || fi.Mode()&os.ModeSocket == 0 {
		_ = ln.Close()
		return nil, 0, 0, false, fmt.Errorf(
			"%s path %s did not resolve to a new socket", label, path)
	}
	dev, ino, have := devIno(fi)
	return ln, dev, ino, have, nil
}

// removeBoundSocket removes only the socket inode previously recorded by the
// server. A replacement path is left untouched.
func removeBoundSocket(path string, dev, ino uint64, have bool,
	label string) error {
	if path == "" {
		return nil
	}
	fi, err := os.Lstat(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	if fi.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("%s path %s is a symlink: not removing", label, path)
	}
	if fi.Mode()&os.ModeSocket == 0 {
		return nil
	}
	if have {
		if d, i, ok := devIno(fi); ok && (d != dev || i != ino) {
			return fmt.Errorf(
				"%s path %s replaced by another process: not removing",
				label, path)
		}
	}
	if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
		return err
	}
	return nil
}
