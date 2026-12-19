"""The socket's ACCESS chain is the directory plus the socket.

A peer reaches a Unix socket by TRAVERSING the socket's parent
directory. The socket's own group grant is worthless if the directory
that holds it is not traversable by that group.

This was found by running the REAL daemon under a distinct identity:
the socket was 0660 and correctly group-owned, yet the connection was
reset because the daemon had created the directory 0700. The unit's
``RuntimeDirectoryMode=0750`` masked it only because systemd creates
that directory itself.

These tests pin the chain at the FILESYSTEM level: the directory the
daemon creates must be traversable by the socket's group, must be
owned by that group, and must refuse "other". The daemon's refusal to
start on an untraversable directory is covered by the Go test
``concurrency/server_directory_access_test.go``.

The peer-uid SEPARATION cannot be qualified on a host without real
service accounts; see TASK-LEDGER.md for what is proven and what is
not.
"""
from __future__ import annotations

import os
import stat
import tempfile

import pytest


def _build_sidecar(tmpdir: str):
    import shutil
    import subprocess
    src = os.path.join(os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", "..")),
                       "concurrency")
    if not os.path.isdir(src) or shutil.which("go") is None:
        return None
    out = os.path.join(tmpdir, "concurrencyd")
    env = dict(os.environ)
    env.setdefault("GOCACHE", os.path.join(tmpdir, "gocache"))
    try:
        proc = subprocess.run(
            ["go", "build", "-o", out, "./cmd/concurrencyd"],
            cwd=src, env=env, capture_output=True, text=True, timeout=300)
    except Exception:
        return None
    return out if proc.returncode == 0 else None


@pytest.fixture(scope="module")
def sidecar(tmp_path_factory):
    tmpdir = str(tmp_path_factory.mktemp("sidecar"))
    binary = _build_sidecar(tmpdir)
    if binary is None:
        pytest.skip("the Go sidecar could not be built in this environment")
    # The daemon creates its own runtime directory: the case the
    # deployment does NOT get from systemd.
    base = tempfile.mkdtemp(prefix="locus-diraccess-")
    rundir = os.path.join(base, "run")
    sock = os.path.join(rundir, "concurrency.sock")
    import subprocess
    import time
    proc = subprocess.Popen(
        [binary, "--socket", sock,
         "--operator-socket", os.path.join(rundir, "operator.sock"),
         "--socket-group", str(os.getgid()),
         "--worker-uids", str(os.getuid()),
         "--operator-uids", str(os.getuid()),
         "--gateway-capacity", "8", "--foreground-reserve", "1",
         "--provider-cap", "4"],
        stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    try:
        deadline = time.time() + 20.0
        while time.time() < deadline:
            if os.path.exists(sock):
                break
            time.sleep(0.05)
        else:
            proc.kill()
            pytest.fail("the sidecar never bound its socket")
        yield {"rundir": rundir, "sock": sock, "base": base}
    finally:
        proc.kill()
        proc.wait()
        import shutil
        shutil.rmtree(base, ignore_errors=True)


def test_the_socket_directory_is_traversable_by_the_socket_group(sidecar):
    """The directory the daemon creates must be group-traversable."""
    mode = stat.S_IMODE(os.stat(sidecar["rundir"]).st_mode)
    assert mode & 0o010, (
        "the socket directory mode = %04o, want the GROUP to have search "
        "permission: without it the socket's group grant is unreachable"
        % mode)


def test_the_socket_directory_is_owned_by_the_socket_group(sidecar):
    """The group that can traverse must own the socket inside it."""
    st = os.stat(sidecar["rundir"])
    assert st.st_gid == os.getgid(), (
        "the socket directory gid = %d, want the socket group %d" %
        (st.st_gid, os.getgid()))


def test_the_socket_directory_excludes_other(sidecar):
    """'Other' must never be able to reach the socket."""
    mode = stat.S_IMODE(os.stat(sidecar["rundir"]).st_mode)
    assert not (mode & 0o007), (
        "the socket directory mode = %04o, want 'other' to have no "
        "access" % mode)


def test_both_sockets_carry_the_socket_group(sidecar):
    """Both sockets must be reachable by the socket's group."""
    for name in ("concurrency.sock", "operator.sock"):
        path = os.path.join(sidecar["rundir"], name)
        st = os.stat(path)
        mode = stat.S_IMODE(st.st_mode)
        assert mode & 0o060 == 0o060, (
            "%s mode = %04o, want the owner and the socket group to "
            "have access" % (name, mode))
        assert not (mode & 0o007), (
            "%s mode = %04o, want 'other' to have no access" %
            (name, mode))
        assert st.st_gid == os.getgid(), (
            "%s gid = %d, want the socket group %d" %
            (name, st.st_gid, os.getgid()))


def test_the_daemon_refuses_an_untraversable_socket_directory():
    """An existing directory the group cannot traverse is REFUSED.

    The daemon must not bind a socket that nobody but the owner can
    reach, and it must not silently re-permission a directory it did
    not create.
    """
    import shutil
    import subprocess
    # A SHORT self-managed root: a Unix socket path is limited to 107
    # bytes, and the qualification suite's trusted TMPDIR prefix plus a
    # pytest tmp_path can exceed that, which would make the daemon fail
    # on path LENGTH before it can name the traversal refusal this test
    # exists to pin. /tmp itself is sticky and root-owned; the rundir
    # below is 0700 by construction, which is exactly the premise.
    tmpdir = tempfile.mkdtemp(prefix="go-sock-acc-")
    try:
        binary = _build_sidecar(tmpdir)
        if binary is None:
            pytest.skip("the Go sidecar could not be built in this "
                        "environment")
        rundir = os.path.join(tmpdir, "run")
        os.makedirs(rundir, mode=0o700, exist_ok=True)
        proc = subprocess.run(
            [binary, "--socket", os.path.join(rundir, "concurrency.sock"),
             "--socket-group", str(os.getgid()),
             "--worker-uids", str(os.getuid()),
             "--operator-uids", str(os.getuid())],
            capture_output=True, text=True, timeout=60)
        assert proc.returncode != 0, (
            "the daemon must refuse to start when the socket's group cannot "
            "traverse the socket's directory; output:\n%s%s" %
            (proc.stdout, proc.stderr))
        combined = (proc.stdout + proc.stderr)
        assert "traverse" in combined, (
            "the refusal must name the traversal problem:\n%s" % combined)
    finally:
        shutil.rmtree(tmpdir, ignore_errors=True)
