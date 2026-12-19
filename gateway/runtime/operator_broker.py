"""The operator broker: a separate process that holds operator authority.

The sidecar's operator socket authorizes peers by their NUMERIC UNIX
UID (``SO_PEERCRED``). Connecting to a different socket does NOT
change the caller's identity: a serving gateway that runs as the
WORKER account can reach the operator socket's PATH, but the peer
credentials still name the worker UID, so the operator socket refuses
the publication.

That refusal is correct security behavior. The gap it exposed is that
the serving process had no way to install its own capacity policy under
the service identities the deployment declares: it cannot become the
operator, and it must not be able to.

So the publication is BROKERED. The gateway submits a CONSTRAINED,
AUDITABLE publication REQUEST to a separate operator process that
runs under the operator account. Only that process calls
``PreparePolicy`` and ``ActivatePolicy`` on the operator socket.

The broker is deliberately narrow. It accepts only the operations the
deployment needs to publish and administer capacity policy, it accepts
no caller-supplied socket path, no credential, and no prompt or
response content, and it binds its own socket with the operator
identity. The worker's request is a policy snapshot plus a bounded
intent -- never an arbitrary RPC.

The broker also reports the IDENTITY it published under, so the
gateway can verify that the policy it installed was installed by the
operator and not by a peer that merely held a socket path.
"""
from __future__ import annotations

import errno as errno_module
import json
import os
import socket
import stat
import struct
import threading
import time
from typing import Any, Callable, Dict, Iterable, Optional, Tuple

try:
    import fcntl
except Exception:  # pragma: no cover - non-Linux platforms
    fcntl = None  # type: ignore[assignment]

#: The broker's request protocol version.
BROKER_PROTOCOL_VERSION = 1

#: The maximum request the broker accepts, in bytes. The policy
#: snapshot is bounded well below this; the cap is a framing guard.
MAX_BROKER_REQUEST_BYTES = 256 * 1024

#: The maximum response the broker sends, in bytes.
MAX_BROKER_RESPONSE_BYTES = 256 * 1024

#: The operations the broker serves. Anything else is refused: the
#: broker is a publication broker, not a general RPC relay.
#:
#: ``reconcile`` is the OPERATOR half of the two-phase recovery
#: ownership transfer. Under separated identities the sidecar's
#: operator socket refuses the serving gateway (a worker must never
#: become the operator), so the operator half has to be issued by the
#: operator identity -- which is THIS broker. The broker forwards
#: exactly two fields: the reservation ids and the worker's claim id.
#: It never accepts a socket path, a credential, a peer identity, or
#: an operation name of the peer's choosing, and it never resolves a
#: claim on the peer's behalf: the sidecar verifies the claim, its
#: scope, and the claiming worker's liveness.
BROKER_OPERATIONS = frozenset({
    "publish_policy",
    "set_drain",
    "prepare_policy",
    "activate_policy",
    "authority_snapshot",
    "reconcile",
})

#: The environment variable naming the broker's socket.
BROKER_SOCKET_ENV = "LOCUS_OPERATOR_BROKER_SOCKET"


class OperatorBrokerStartupLockUnavailable(RuntimeError):
    """Startup could not acquire the mandatory broker startup lock."""

#: The suffix of the broker's cross-process STARTUP lock file.
#:
#: It is derived from the socket path, so every instance contending
#: for that path contends for the SAME lock. A per-process name would
#: let two brokers take different locks and race.
BROKER_START_LOCK_SUFFIX = ".startup.lock"

#: How long a startup waits for the STARTUP lock before refusing.
#:
#: The wait is bounded so a startup can never hang: a contender that
#: cannot get the lock in this time fails closed rather than blocking
#: forever.
BROKER_START_LOCK_TIMEOUT_S = 10.0

#: The environment variable naming the ACCESS GROUP that may reach the
#: broker's socket. Its value is a numeric GID, or empty to resolve
#: the deployment's named access group.
BROKER_SOCKET_GROUP_ENV = "LOCUS_OPERATOR_BROKER_GROUP"

#: The environment variable overriding the broker socket's MODE, as an
#: octal string. It exists for the deployment, not for tests: the
#: default is already the group-accessible mode the peer requires.
BROKER_SOCKET_MODE_ENV = "LOCUS_OPERATOR_BROKER_MODE"

#: The environment variable naming the UIDs permitted to invoke the
#: broker's operator mutations, as a comma-separated list of numeric
#: UIDs. It is the PEER authorization policy: who may ask.
#:
#: It is separate from APPLICATION authorization. A permitted peer can
#: still submit any request in the broker's allow-list, so the
#: application-level authorization stays with the gateway's
#: authenticated operator-control path.
#:
#: Unset means no explicit allow-list, which is correct only in the
#: single-identity layout where the socket itself is owner-only.
BROKER_ALLOWED_PEER_UIDS_ENV = "LOCUS_OPERATOR_BROKER_ALLOWED_UIDS"

#: The broker socket's default access mode.
#:
#: 0660 (owner + group) is the default because the broker is reached
#: by the serving gateway under a DIFFERENT service identity. An
#: owner-only socket would be unreachable by the very peer the broker
#: exists to serve, so the deployment would be silently broken: the
#: gateway's publication path would fail closed on every attempt while
#: the broker looked healthy.
#:
#: The GROUP carries reachability only. What a peer may DO is decided
#: by the broker's own operation allow-list and by the sidecar's
#: numeric peer authorization, never by the socket's mode.
DEFAULT_SOCKET_MODE = 0o660


def _recv_exact(sock: socket.socket, count: int) -> Optional[bytes]:
    """Read exactly ``count`` bytes, or None on a clean/short close."""
    chunks = bytearray()
    while len(chunks) < count:
        try:
            part = sock.recv(count - len(chunks))
        except OSError:
            return None
        if not part:
            return None
        chunks.extend(part)
    return bytes(chunks)


def _recv_line(sock: socket.socket, limit: int) -> Optional[bytes]:
    """Read one newline-terminated frame, bounded by ``limit`` bytes."""
    chunks = bytearray()
    while len(chunks) < limit:
        try:
            part = sock.recv(min(4096, limit - len(chunks)))
        except OSError:
            return None
        if not part:
            return None
        chunks.extend(part)
        if b"\n" in part:
            break
    if b"\n" not in chunks:
        return None
    line, _, _rest = bytes(chunks).partition(b"\n")
    return line


def _peer_uid(conn: socket.socket) -> Optional[int]:
    """The peer's numeric UID, read from the kernel.

    ``SO_PEERCRED`` is the kernel's own record of who connected: the
    credentials of the peer PROCESS, not anything the peer can put in
    a request body. A peer therefore cannot claim an identity it does
    not hold.

    Returns None when the credentials cannot be read, which the
    caller treats as UNAUTHORIZED: an unidentified peer is never
    authorized.
    """
    try:
        import struct as _struct
        # struct ucred { pid_t pid; uid_t uid; gid_t gid; }
        creds = conn.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED,
                                _struct.calcsize("3i"))
        _pid, uid, _gid = _struct.unpack("3i", creds)
        return int(uid)
    except Exception:
        return None


def _send_json(sock: socket.socket, payload: Dict[str, Any]) -> bool:
    """Send one JSON line. Never raises."""
    try:
        body = json.dumps(payload, separators=(",", ":")).encode("utf-8")
    except Exception:
        return False
    if len(body) > MAX_BROKER_RESPONSE_BYTES:
        return False
    try:
        sock.sendall(body + b"\n")
        return True
    except OSError:
        return False


class OperatorBroker:
    """Serves constrained capacity-publication requests for the operator.

    The broker runs as the OPERATOR identity. It exposes one Unix
    socket; a peer submits a bounded request naming one of
    :data:`BROKER_OPERATIONS`, and the broker performs that operation
    against the sidecar's OPERATOR socket using its own identity.

    The broker NEVER relays an arbitrary operation, never accepts a
    socket path or credential from the peer, and never returns the
    policy's contents -- only the receipt.
    """

    def __init__(self,
                 socket_path: str,
                 authority: Any,
                 *,
                 max_workers: int = 8,
                 socket_mode: int = DEFAULT_SOCKET_MODE,
                 socket_group: int = 0,
                 allowed_peer_uids: Optional[Iterable[int]] = None) -> None:
        self._socket_path = socket_path
        self._authority = authority
        self._max_workers = max(1, int(max_workers))
        # The socket's ACCESS policy.
        #
        # The default is GROUP-accessible (0660) because the broker is
        # reached by the serving gateway, which runs as a DIFFERENT
        # service identity: an owner-only socket cannot be connected to
        # by the very peer it exists to serve, so a 0600 default makes
        # the broker unusable in the deployment that needs it.
        #
        # Group membership grants REACHABILITY only -- the broker
        # authorizes the operation, and the sidecar authorizes the
        # identity. The group is named explicitly by the deployment;
        # the mode alone never grants a role.
        self._socket_mode = int(socket_mode)
        self._socket_group = int(socket_group)
        # THE PEER AUTHORIZATION POLICY.
        #
        # The broker's socket is reachable by its access group, so
        # whoever is in that group can CONNECT. Connection is not
        # authorization: the set of UIDs permitted to invoke the
        # broker's operator mutations is stated EXPLICITLY here, and
        # a peer outside it is refused.
        #
        # This is PEER authorization, not APPLICATION authorization.
        # It establishes WHO may ask; it does not establish that the
        # request is itself an authorized operator ACTION. A peer that
        # IS permitted can still submit any request in the allow-list,
        # so the application-level authorization remains the gateway's
        # authenticated operator-control path. The two are separate
        # boundaries and neither substitutes for the other.
        #
        # None means NO EXPLICIT ALLOW-LIST: the broker then permits
        # any peer that can connect, which is the SINGLE-IDENTITY
        # layout's correct behavior (the broker's socket is already
        # owner-only in that case).
        if allowed_peer_uids is None:
            self._allowed_peer_uids: Optional[frozenset] = None
        else:
            try:
                self._allowed_peer_uids = frozenset(
                    int(uid) for uid in allowed_peer_uids)
            except Exception:
                self._allowed_peer_uids = frozenset()
        self._sock: Optional[socket.socket] = None
        self._thread: Optional[threading.Thread] = None
        self._stop = threading.Event()
        self._lock = threading.Lock()
        self._workers: set = set()
        self._running = False
        self._bound_identity: Optional[tuple] = None
        self._owns_path = False
        # Content-free audit trail: what was published, and under
        # which authority identity. No policy contents, no prompts.
        self._audit: list = []

    # -- lifecycle ----------------------------------------------------

    @property
    def socket_path(self) -> str:
        return self._socket_path

    def start(self) -> str:
        """Bind and serve. Raises on a double start."""
        with self._lock:
            if self._running:
                raise RuntimeError("operator broker is already running")
            path = self._socket_path
            if not path:
                raise RuntimeError("operator broker socket path is required")
            parent = os.path.dirname(path)
            if parent:
                os.makedirs(parent, exist_ok=True)
            sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            # THE STARTUP LOCK IS MANDATORY. It is held across the
            # bind/replace window so cooperating brokers cannot race
            # each other onto the same path. Without it, two brokers
            # could both enter their startup paths and one could
            # unlink the socket the other had just bound. The lock is
            # load-bearing, not best-effort: if it cannot be acquired,
            # startup is refused BEFORE the socket is touched.
            lock_fd = self._startup_lock(path)
            try:
                try:
                    sock.bind(path)
                except OSError:
                    # Only a STALE SOCKET with no live server behind it
                    # may be replaced. A live server or a foreign file
                    # is left alone and startup fails loudly.
                    #
                    # The path MUST be proven to be a Unix socket
                    # first. Unlinking whatever happens to be at the
                    # path would destroy an unrelated file -- and the
                    # broker's own socket path is not a place where
                    # arbitrary content is expected to survive.
                    #
                    # A connect failure is NOT proof of staleness: it
                    # is also what a PERMISSION error looks like. So
                    # the endpoint is probed for a positive answer,
                    # and only a positively-established dead endpoint
                    # is removed.
                    stale = self._stale_socket_identity(path)
                    if stale is None:
                        raise RuntimeError(
                            "operator broker socket path %s is not a "
                            "replaceable stale socket" % path)
                    # THE PATH-REPLACEMENT RECHECK.
                    #
                    # The probe and the unlink are two separate
                    # operations, so the entry at the path can CHANGE
                    # between them. The identity recorded by the
                    # probe is therefore re-verified IMMEDIATELY
                    # before the unlink: the entry must still be the
                    # SAME socket, by device AND inode. A changed
                    # path is a different object, and removing it
                    # would destroy whatever now occupies the path.
                    #
                    # This narrows the window; it does not eliminate
                    # it. The remaining exposure needs an actor who can
                    # modify the broker's socket DIRECTORY, which the
                    # dedicated runtime directory's ownership makes
                    # the operator account alone. So the safety
                    # argument is the directory's ownership AND this
                    # recheck AND the exclusive startup lock below --
                    # not the recheck alone.
                    try:
                        current = os.lstat(path)
                    except OSError:
                        raise RuntimeError(
                            "operator broker socket path %s vanished "
                            "during startup" % path)
                    if ((current.st_dev, current.st_ino) != stale
                            or not stat.S_ISSOCK(current.st_mode)):
                        raise RuntimeError(
                            "operator broker socket path %s changed "
                            "during startup; refusing to remove it"
                            % path)
                    try:
                        os.unlink(path)
                    except OSError:
                        pass
                    sock.bind(path)
                # THE ACCESS POLICY IS APPLIED, OR THE BROKER DOES NOT
                # START.
                #
                # A chmod or chown that FAILS must not be ignored: a
                # broker that silently kept a 0600 socket would be
                # reachable by nobody, and the deployment would report
                # a running broker that the serving gateway can never
                # connect to. The socket mode and group ARE the access
                # policy, so failing to establish them is a startup
                # failure, exactly as it is in the Go daemon.
                try:
                    os.chmod(path, self._socket_mode)
                except OSError as exc:
                    raise RuntimeError(
                        "operator broker socket access policy could not "
                        "be applied (mode %o): %s"
                        % (self._socket_mode, type(exc).__name__))
                if self._socket_group:
                    try:
                        os.chown(path, -1, self._socket_group)
                    except OSError as exc:
                        raise RuntimeError(
                            "operator broker socket group could not be "
                            "set (gid %d): %s"
                            % (self._socket_group, type(exc).__name__))
                sock.listen(self._max_workers)
            except Exception:
                try:
                    sock.close()
                except OSError:
                    pass
                raise
            finally:
                if lock_fd is not None:
                    try:
                        import fcntl
                        fcntl.flock(lock_fd, fcntl.LOCK_UN)
                    except Exception:
                        pass
                    try:
                        os.close(lock_fd)
                    except Exception:
                        pass
            self._sock = sock
            self._owns_path = True
            try:
                st = os.lstat(path)
                self._bound_identity = (st.st_dev, st.st_ino)
            except OSError:
                self._bound_identity = None
            self._running = True
            self._stop.clear()
        self._thread = threading.Thread(
            target=self._serve_loop, name="operator-broker", daemon=True)
        self._thread.start()
        return path

    def stop(self) -> None:
        """Stop serving and release the socket."""
        self._stop.set()
        with self._lock:
            sock = self._sock
            self._sock = None
            self._running = False
        if sock is not None:
            try:
                sock.close()
            except OSError:
                pass
        thread = self._thread
        if thread is not None:
            thread.join(5.0)
            self._thread = None
        with self._lock:
            path = self._socket_path
            identity = self._bound_identity
            owns = self._owns_path
            self._owns_path = False
            self._bound_identity = None
        if owns and path:
            try:
                st = os.lstat(path)
                if identity is not None and (st.st_dev, st.st_ino) != identity:
                    # The path now resolves to a different file: never
                    # unlink a foreign file.
                    return
                os.unlink(path)
            except OSError:
                pass

    def _probe_live(self, path: str) -> bool:
        """Whether something is ANSWERING on the path right now."""
        return self._probe_endpoint(path)[0]

    def _probe_endpoint(self, path: str) -> Tuple[bool, Optional[int]]:
        """Probe the endpoint and PRESERVE the connection error.

        Returns ``(live, errno)``:

        * ``(True, None)`` -- the connect SUCCEEDED, so something is
          answering on the path;
        * ``(False, None)`` -- the connect failed with an error that
          is not a connection errno at all (a timeout, for
          instance). The observation is AMBIGUOUS;
        * ``(False, errno)`` -- the connect failed with that errno.

        The errno is preserved because the CALLER must be able to
        tell "nobody is listening" apart from "I was not allowed to
        ask". Collapsing both into a single False is what let a
        PERMISSION error be read as proof that a live socket was
        dead -- and a live socket that gets unlinked is a socket the
        running owner still believes it holds.
        """
        sock = None
        try:
            sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            sock.settimeout(0.5)
            sock.connect(path)
            return (True, None)
        except OSError as exc:
            return (False, getattr(exc, "errno", None))
        finally:
            if sock is not None:
                try:
                    sock.close()
                except OSError:
                    pass

    def _is_stale_socket(self, path: str) -> bool:
        """Whether the path is a socket that NOTHING is serving.


        Three facts are separated, because conflating them is what
        makes a startup destructive:

        * the path is NOT a socket -- a regular file, directory, or
          symlink is never removed. The broker refuses to start
          instead: it will not destroy an unrelated file to make room
          for its own socket;
        * the socket IS live -- another broker owns it, and startup
          fails loudly;
        * the socket is dead -- the endpoint is positively established
          as unreachable, so the stale node may be removed.

        ONLY A CONNECT REFUSAL PROVES THE THIRD CASE. A socket whose
        path the broker may not connect to -- because the mode or the
        directory denies it -- is NOT proven dead: it may be serving
        perfectly well to the peer that IS allowed to connect. So the
        probe's errno is preserved, and only ``ECONNREFUSED`` (no
        listener on a socket that exists) counts as a dead endpoint.

        A permission error, an operation-not-permitted error, a
        timeout, or any other ambiguous failure REFUSES the
        replacement. Refusing is always safe: the broker declines to
        start rather than unlink a socket it could not prove was
        dead.
        """
        try:
            st = os.lstat(path)
        except FileNotFoundError:
            # Nothing is there any more: there is nothing to remove.
            return True
        except OSError:
            # The path exists but cannot be inspected: unknown, so
            # not proven stale.
            return False
        if not stat.S_ISSOCK(st.st_mode):
            # A regular file, a directory, a symlink: never removed.
            return False
        live, errno = self._probe_endpoint(path)
        if live:
            # A live server owns it.
            return False
        if errno == errno_module.ECONNREFUSED:
            # The socket exists and nothing is listening on it: a
            # positively established dead endpoint.
            return True
        # EVERYTHING ELSE IS AMBIGUOUS: EACCES, EPERM, a timeout, a
        # transient error, or an error with no errno at all. The
        # endpoint's state is UNKNOWN, so it is not proven stale and
        # the socket is left alone.
        return False

    def _startup_lock(self, path: str):
        """An EXCLUSIVE cross-process lock for the startup window.

        Two cooperating brokers that start at the same moment would
        otherwise both find the same stale socket and both try to
        remove it: one would unlink the socket the other had just
        bound. The lock SERIALIZES the startup window, so only one
        broker binds the path at a time.

        The lock file is derived from the SOCKET PATH, so every
        instance that contends for that path contends for the SAME
        lock. It is deliberately not a per-process name: a
        per-process lock file would let two processes take different
        locks and race exactly as before.

        The lock is MANDATORY on the supported Linux deployment. A
        platform without ``fcntl``, an open/create failure, or a
        bounded-wait timeout raises
        :class:`OperatorBrokerStartupLockUnavailable` instead of
        silently returning ``None``: the caller must never treat an
        unguarded bind as a successful startup.
        """
        try:
            import fcntl
        except Exception:
            raise OperatorBrokerStartupLockUnavailable(
                "operator broker startup lock is unavailable: no fcntl")
        lock_path = path + BROKER_START_LOCK_SUFFIX
        try:
            fd = os.open(lock_path, os.O_RDWR | os.O_CREAT
                         | getattr(os, "O_NOFOLLOW", 0), 0o600)
        except Exception:
            raise OperatorBrokerStartupLockUnavailable(
                "operator broker startup lock could not be opened")
        # The lock is taken NON-BLOCKING with a bounded wait.
        #
        # A blocking acquire would HANG if the holder were this same
        # process -- and ``flock`` conflicts per OPEN FILE
        # DESCRIPTION, so two descriptors in one process conflict
        # exactly like two processes do. A startup that hangs forever
        # is worse than one that refuses, so the wait is bounded and
        # the failure is reported.
        deadline = time.time() + BROKER_START_LOCK_TIMEOUT_S
        while True:
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                return fd
            except OSError:
                if time.time() >= deadline:
                    try:
                        os.close(fd)
                    except Exception:
                        pass
                    raise OperatorBrokerStartupLockUnavailable(
                        "operator broker startup lock acquisition timed out")
                time.sleep(0.02)

    def _stale_socket_identity(self, path: str) -> Optional[Tuple[int, int]]:
        """The (device, inode) of a PROVABLY stale socket, or None.

        None means the path is not proven stale: it is not a socket,
        it is live, or the connect failed ambiguously. The identity is
        returned so the caller can RE-VERIFY it immediately before
        removing the path.
        """
        try:
            st = os.lstat(path)
        except FileNotFoundError:
            return None
        except OSError:
            return None
        if not stat.S_ISSOCK(st.st_mode):
            return None
        live, errno = self._probe_endpoint(path)
        if live:
            return None
        if errno != errno_module.ECONNREFUSED:
            # Ambiguous: not proven stale.
            return None
        return (st.st_dev, st.st_ino)

    # -- serving ------------------------------------------------------

    def _serve_loop(self) -> None:
        while not self._stop.is_set():
            with self._lock:
                sock = self._sock
                # The set holds the LIVE handlers only. A finished
                # handler is removed, so the set never becomes an
                # unbounded record of every request ever served.
                self._workers = {w for w in self._workers if w.is_alive()}
                at_capacity = len(self._workers) >= self._max_workers
            if sock is None:
                return
            try:
                conn, _addr = sock.accept()
            except OSError:
                if self._stop.is_set():
                    return
                continue
            if at_capacity:
                # THE CONCURRENCY BOUND IS REAL. The accept backlog
                # is not a concurrency limit: without this, every
                # accepted connection would spawn another handler and
                # the broker would admit unbounded concurrent work.
                # Refusing the connection is the fail-closed answer:
                # the peer retries, and the broker's own concurrency
                # stays bounded.
                try:
                    conn.close()
                except OSError:
                    pass
                continue
            worker = threading.Thread(
                target=self._handle_tracked, args=(conn,), daemon=True)
            with self._lock:
                self._workers.add(worker)
            worker.start()

    def _handle_tracked(self, conn: socket.socket) -> None:
        """Serve one connection, then stop being tracked."""
        try:
            self._handle(conn)
        finally:
            with self._lock:
                self._workers.discard(threading.current_thread())

    def _handle(self, conn: socket.socket) -> None:
        try:
            conn.settimeout(10.0)
            raw = _recv_line(conn, MAX_BROKER_REQUEST_BYTES)
            if raw is None:
                return
            try:
                request = json.loads(raw.decode("utf-8"))
            except Exception:
                _send_json(conn, {"ok": False,
                                  "error": "malformed_request"})
                return
            if not isinstance(request, dict):
                _send_json(conn, {"ok": False,
                                  "error": "malformed_request"})
                return
            # THE PROTOCOL VERSION IS EXACT.
            #
            # The version is not decoration: it names the request
            # schema the broker parses. Accepting an unknown version
            # means accepting a schema the broker does not
            # understand, so the broker would interpret fields under
            # the WRONG rules -- which is how a request whose
            # "draining" is the string "false" becomes a drain.
            version = request.get("v")
            if not isinstance(version, int) or isinstance(version, bool):
                _send_json(conn, {"ok": False,
                                  "error": "unsupported_protocol_version"})
                return
            if version != BROKER_PROTOCOL_VERSION:
                _send_json(conn, {"ok": False,
                                  "error": "unsupported_protocol_version"})
                return
            # THE PEER IS AUTHORIZED BEFORE THE REQUEST IS ACTED ON.
            #
            # The peer must be identified, and identified as one the
            # broker permits. An unidentified peer is refused: the
            # kernel's record of who connected is the only identity
            # the broker can rely on.
            peer_uid = _peer_uid(conn)
            if not self._peer_is_permitted(peer_uid):
                _send_json(conn, {"ok": False,
                                  "error": "unauthorized_peer"})
                return
            response = self._dispatch(request)
            _send_json(conn, response)
        finally:
            try:
                conn.close()
            except OSError:
                pass

    def _peer_is_permitted(self, peer_uid: Optional[int]) -> bool:
        """Whether this peer may invoke the broker's operations.

        With no explicit allow-list every peer that can connect is
        permitted -- correct only in the single-identity layout, where
        the socket itself is owner-only. With an allow-list, the peer's
        UID must be in it. An UNIDENTIFIED peer is never permitted:
        the credentials could not be read, so nothing is known about
        who is asking.
        """
        if self._allowed_peer_uids is None:
            # No explicit policy: the socket's own access policy is
            # the boundary.
            return True
        if peer_uid is None:
            return False
        return peer_uid in self._allowed_peer_uids

    def _dispatch(self, request: Dict[str, Any]) -> Dict[str, Any]:
        """Perform one constrained broker operation."""
        operation = str(request.get("operation", "") or "")
        if operation not in BROKER_OPERATIONS:
            return {"ok": False, "error": "unsupported_operation"}
        try:
            if operation == "publish_policy":
                return self._publish_policy(request)
            if operation == "prepare_policy":
                return self._prepare_policy(request)
            if operation == "activate_policy":
                return self._activate_policy(request)
            if operation == "set_drain":
                return self._set_drain(request)
            if operation == "reconcile":
                return self._reconcile(request)
            return self._authority_snapshot()
        except Exception as exc:
            code = getattr(exc, "code", type(exc).__name__)
            return {"ok": False, "error": str(code)[:200]}

    # -- operations ---------------------------------------------------

    def _publish_policy(self, request: Dict[str, Any]) -> Dict[str, Any]:
        """Prepare, activate, and verify one policy snapshot."""
        snapshot = request.get("policy")
        if not isinstance(snapshot, dict) or not snapshot:
            return {"ok": False, "error": "invalid_request"}
        receipt = self._authority.publish_snapshot_policy(snapshot)
        self._record("publish_policy", receipt)
        return {"ok": True, "receipt": receipt,
                "authority": self._identity()}

    def _prepare_policy(self, request: Dict[str, Any]) -> Dict[str, Any]:
        snapshot = request.get("policy")
        if not isinstance(snapshot, dict) or not snapshot:
            return {"ok": False, "error": "invalid_request"}
        receipt = self._authority.prepare_policy(snapshot)
        return {"ok": True, "receipt": receipt,
                "authority": self._identity()}

    def _activate_policy(self, request: Dict[str, Any]) -> Dict[str, Any]:
        snapshot = request.get("policy")
        if not isinstance(snapshot, dict) or not snapshot:
            return {"ok": False, "error": "invalid_request"}
        try:
            expected = int(request.get("expected_revision", 0) or 0)
        except (TypeError, ValueError):
            return {"ok": False, "error": "invalid_request"}
        receipt = self._authority.activate_policy(snapshot, expected)
        self._record("activate_policy", receipt)
        return {"ok": True, "receipt": receipt,
                "authority": self._identity()}

    def _set_drain(self, request: Dict[str, Any]) -> Dict[str, Any]:
        # THE DRAIN FLAG IS A JSON BOOLEAN, EXACTLY.
        #
        # Coercing it with bool() would make the string "false" TRUE,
        # and a missing or null value FALSE -- so a peer could drain
        # the sidecar while believing it was doing something else,
        # and vice versa. Only a real JSON boolean is accepted; every
        # other type is refused.
        if "draining" not in request:
            return {"ok": False, "error": "invalid_request"}
        draining = request.get("draining")
        if not isinstance(draining, bool):
            return {"ok": False, "error": "invalid_request"}
        receipt = self._authority.set_drain(draining)
        self._record("set_drain", {"draining": draining})
        return {"ok": True, "receipt": receipt,
                "authority": self._identity()}

    def _reconcile(self, request: Dict[str, Any]) -> Dict[str, Any]:
        """The OPERATOR half of the recovery ownership transfer.

        The sidecar binds the named reservations to the worker that
        CLAIMED them and lowers the fail-closed recovery gate. The
        broker forwards the ids and the claim id verbatim; the sidecar
        enforces the scope (an id outside the claim is refused), the
        one-time consumption of the claim, and the claiming worker's
        liveness.

        The broker adds no authority of its own: it cannot name a
        claim, resolve one, or widen the transfer set.
        """
        ids = request.get("reservation_ids")
        if not isinstance(ids, list) or not ids:
            return {"ok": False, "error": "invalid_request"}
        clean: list = []
        for value in ids:
            if not isinstance(value, str) or not value:
                return {"ok": False, "error": "invalid_request"}
            clean.append(value)
        claim_id = request.get("recovery_claim_id", "")
        if claim_id is None:
            claim_id = ""
        if not isinstance(claim_id, str):
            return {"ok": False, "error": "invalid_request"}
        try:
            receipt = self._authority.reconcile(clean,
                                                 recovery_claim_id=claim_id)
        except Exception as exc:
            code = getattr(exc, "code", type(exc).__name__)
            return {"ok": False, "error": str(code)[:200]}
        summary = receipt if isinstance(receipt, dict) else {}
        self._record("reconcile", {"reconciled": len(clean),
                                   "claimed": len(clean)})
        return {"ok": True,
                "receipt": {"reconciled": len(clean),
                            "claim_id": claim_id},
                "authority": self._identity()}

    def _authority_snapshot(self) -> Dict[str, Any]:
        try:
            snapshot = self._authority.snapshot()
        except Exception as exc:
            code = getattr(exc, "code", type(exc).__name__)
            return {"ok": False, "error": str(code)[:200]}
        detail = dict(getattr(snapshot, "detail", {}) or {})
        return {"ok": True, "authority": self._identity(),
                "detail": {
                    "authority_instance_id": detail.get(
                        "authority_instance_id"),
                    "authority_epoch": detail.get("authority_epoch"),
                    "policy_revision": detail.get("policy_revision"),
                    "policy_fingerprint": detail.get("policy_fingerprint"),
                }}

    def _identity(self) -> Dict[str, Any]:
        """The authority identity the broker published under."""
        try:
            snapshot = self._authority.snapshot()
        except Exception:
            return {}
        detail = dict(getattr(snapshot, "detail", {}) or {})
        return {
            "authority_instance_id": detail.get("authority_instance_id"),
            "authority_epoch": detail.get("authority_epoch"),
            "policy_revision": detail.get("policy_revision"),
            "policy_fingerprint": detail.get("policy_fingerprint"),
        }

    def _record(self, operation: str, receipt: Any) -> None:
        """Append a content-free audit entry."""
        entry = {"operation": operation}
        if isinstance(receipt, dict):
            for key in ("policy_revision", "fingerprint", "dropped",
                        "draining"):
                if key in receipt:
                    entry[key] = receipt[key]
        try:
            with self._lock:
                self._audit.append(entry)
                if len(self._audit) > 256:
                    del self._audit[:-256]
        except Exception:
            pass

    def audit_trail(self) -> list:
        """The content-free audit trail of broker operations."""
        with self._lock:
            return list(self._audit)


class OperatorBrokerClient:
    """The serving side's client for the operator broker.

    It submits a CONSTRAINED request over the broker's socket and
    returns the broker's receipt. It never speaks to the sidecar's
    operator socket directly: that is the whole point of the broker.
    """

    def __init__(self, socket_path: Optional[str] = None,
                 timeout_s: float = 10.0) -> None:
        if socket_path is None:
            socket_path = os.environ.get(BROKER_SOCKET_ENV, "") or ""
        self._socket_path = socket_path or ""
        try:
            self._timeout_s = max(0.1, float(timeout_s))
        except (TypeError, ValueError):
            self._timeout_s = 10.0

    @property
    def socket_path(self) -> str:
        return self._socket_path

    def configured(self) -> bool:
        """Whether a broker socket is CONFIGURED.

        Unset means the deployment has no broker: the operator
        operations are then the serving process's own, which is only
        correct in the single-identity layout.
        """
        return bool(self._socket_path)

    def authority_snapshot(self) -> Dict[str, Any]:
        """Read broker and authority identity to establish readiness."""
        response = self.request("authority_snapshot")
        if response.get("error") == "unauthorized_peer":
            raise PermissionError("operator broker refused peer")
        if not response.get("ok"):
            raise RuntimeError("operator broker health refused: %s" %
                               response.get("error", "unknown"))
        authority = response.get("authority")
        detail = response.get("detail")
        if (not isinstance(authority, dict) or not authority
                or not isinstance(detail, dict)):
            raise ValueError("operator broker health returned unreadable receipt")
        instance_id = authority.get("authority_instance_id")
        epoch = authority.get("authority_epoch")
        detail_instance_id = detail.get("authority_instance_id")
        detail_epoch = detail.get("authority_epoch")
        if (not isinstance(instance_id, str) or not instance_id
                or not isinstance(epoch, int) or isinstance(epoch, bool)
                or epoch <= 0 or detail_instance_id != instance_id
                or not isinstance(detail_epoch, int)
                or isinstance(detail_epoch, bool) or detail_epoch != epoch):
            raise ValueError("operator broker health omitted authority identity")
        return {"authority": authority, "detail": detail}

    def request(self, operation: str,
                arguments: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
        """Submit one broker request and return its response.

        Raises on a transport fault: a lost request has an UNKNOWN
        outcome, so the caller must not treat it as a failed
        publication and retry blindly.
        """
        if not self._socket_path:
            raise RuntimeError("no operator broker socket configured")
        payload = {"v": BROKER_PROTOCOL_VERSION, "operation": operation}
        if arguments:
            payload.update(arguments)
        try:
            body = json.dumps(payload, separators=(",", ":")).encode("utf-8")
        except Exception as exc:
            raise RuntimeError("broker request is not serializable: %s"
                               % type(exc).__name__)
        if len(body) > MAX_BROKER_REQUEST_BYTES:
            raise RuntimeError("broker request exceeds the frame limit")
        try:
            with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as sock:
                sock.settimeout(self._timeout_s)
                sock.connect(self._socket_path)
                sock.sendall(body + b"\n")
                raw = _recv_line(sock, MAX_BROKER_RESPONSE_BYTES)
        except OSError as exc:
            raise RuntimeError("operator broker is unreachable: %s"
                               % type(exc).__name__)
        if raw is None:
            raise RuntimeError("operator broker returned no receipt")
        try:
            response = json.loads(raw.decode("utf-8"))
        except Exception:
            raise RuntimeError("operator broker returned an unreadable "
                               "receipt")
        if not isinstance(response, dict):
            raise RuntimeError("operator broker returned an unreadable "
                               "receipt")
        return response

    def publish_policy(self, snapshot: Dict[str, Any]) -> Dict[str, Any]:
        """Publish one policy snapshot through the operator broker."""
        response = self.request("publish_policy", {"policy": snapshot})
        if not response.get("ok"):
            raise RuntimeError("operator broker refused the publication: %s"
                               % response.get("error", "unknown"))
        receipt = response.get("receipt")
        if not isinstance(receipt, dict):
            raise RuntimeError("operator broker returned no receipt")
        return receipt

    def set_drain(self, draining: bool) -> Dict[str, Any]:
        """Set the sidecar's admission drain through the broker."""
        response = self.request("set_drain", {"draining": bool(draining)})
        if not response.get("ok"):
            raise RuntimeError("operator broker refused the drain: %s"
                               % response.get("error", "unknown"))
        receipt = response.get("receipt")
        return receipt if isinstance(receipt, dict) else {}

    def reconcile(self, reservation_ids, *,
                  recovery_claim_id: str = "") -> Dict[str, Any]:
        """Run the OPERATOR half of the recovery transfer via the broker.

        The sidecar's operator socket refuses the serving gateway, so
        this is the ONLY way the operator half can be issued under
        separated identities. The broker forwards the ids and the
        claim id; the sidecar verifies the claim's scope, its
        one-time consumption, and the claiming worker's liveness.
        """
        try:
            ids = list(reservation_ids or [])
        except TypeError:
            raise RuntimeError("reservation ids must be a list")
        # The ids are opaque identifiers, and they are validated
        # rather than COERCED: a non-string id is refused, not turned
        # into a string that would name a different reservation.
        for value in ids:
            if not isinstance(value, str) or not value:
                raise RuntimeError("reservation ids must be non-empty strings")
        if not ids:
            raise RuntimeError("a reconcile names no reservation")
        response = self.request("reconcile", {
            "reservation_ids": ids,
            "recovery_claim_id": str(recovery_claim_id or ""),
        })
        if not response.get("ok"):
            raise RuntimeError("operator broker refused the reconcile: %s"
                               % response.get("error", "unknown"))
        receipt = response.get("receipt")
        return receipt if isinstance(receipt, dict) else {}
