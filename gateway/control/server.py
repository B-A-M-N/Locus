"""Unix-socket operator control interface.

Local-only by construction (filesystem socket, never a TCP port), so
it stays reachable when the public HTTP listener is saturated. Every
command carries the operator credential and is verified with
``hmac.compare_digest`` before anything else runs; failures return a
typed error and never touch gateway state.

Protocol: one newline-delimited JSON object per connection
``{"token": "...", "command": "<name>", "arguments": {...}}``,
one JSON object back ``{"ok": true, ...}`` /
``{"ok": false, "error": "<code>"}``. The server parses the first
frame at the first newline without waiting for EOF (a half-close
without newline is still accepted for compatibility). Oversized
frames and trailing data after the first frame are rejected
deterministically. Error responses carry stable codes only -- never
exception text or request excerpts. Connections are short-lived;
the socket file is created mode 0600. A stale path is replaced only
after verifying it is an owned socket with no live server behind it;
anything else is left alone and startup fails loudly.

Commands (handlers are injected by the embedding runtime -- this
module owns transport and auth only):

- ``status``: build receipt + route/admission snapshot. An optional
  ``shadow_qualification_baseline`` argument computes a bounded comparison
  window from a prior authenticated status snapshot; it mutates nothing.
- ``drain``: reject new admissions (``gateway_draining``), report
  in-flight counts per controller.
- ``undrain``: accept admissions again.
- ``disable_route`` / ``enable_route``: immediate fail-closed route
  control, effective before the next resolution (no restart).
- ``capacity_freeze`` / ``capacity_override`` / ``capacity_override_clear``:
  authenticated adaptive-capacity freeze and bounded expiring target policy.
- ``capacity_inspect``: the read-only per-provider-target capacity report
  (configured, qualified, learned and effective limits, the adjustment
  reason, the recovery state). It mutates nothing.
- ``stop``: graceful stop -- drain, wait boundedly for in-flight to
  settle, then shut the listener down. The reply carries the true
  outcome AFTER the bounded transaction (``shutdown_complete`` is
  true only when every admitted request drained; otherwise
  ``incomplete_drain`` is true and ledger ownership is retained). The
  process shutdown path waits for this command worker to send its reply
  before it closes process-owned resources and exits.
- ``start`` is intentionally absent: starting the process is the
  operator launcher's job; a control plane cannot start itself.
"""

from __future__ import annotations

import hashlib
import hmac
import json
import math
import os
import socket
import stat
import threading
from typing import Any, Callable, Dict, Optional

CONTROL_SOCKET_ENV = "LOCUS_CONTROL_SOCKET"
MAX_REQUEST_BYTES = 16 * 1024
READ_DEADLINE_S = 5.0
_MAX_WORKERS = 4
# Absolute discard ceiling while draining an oversized command: large
# enough for any legitimate client mistake, small enough that a
# streaming attacker cannot hold a worker indefinitely.
DISCARD_CAP_BYTES = 1 << 20
MAX_STOP_GRACE_SECONDS = 3600.0


class ControlError(Exception):
    """Typed control-plane failure (carries a stable error code)."""

    def __init__(self, code: str, detail: str = ""):
        super().__init__(detail or code)
        self.code = code
        self.detail = detail


def _error(code: str, detail: str = "") -> Dict[str, Any]:
    return {"ok": False, "error": code, "detail": detail}


def _is_owned_socket(path: str) -> bool:
    """True only for a socket file owned by this UID.

    lstat (no symlink following): anything else -- regular file,
    directory, symlink, foreign UID -- is refused, so stale cleanup
    can never unlink an arbitrary file.
    """
    try:
        info = os.lstat(path)
    except OSError:
        return False
    try:
        return (stat.S_ISSOCK(info.st_mode)
                and info.st_uid == os.geteuid())
    except OSError:
        return False


class ControlServer:
    """Owns the control socket and dispatches authenticated commands."""

    def __init__(
        self,
        socket_path: str,
        token: str,
        handlers: Any,
        process_identity_fn: Optional[Callable[[], Dict[str, Any]]] = None,
    ) -> None:
        if not socket_path:
            raise ControlError("bad_socket_path", "control socket path is required")
        self.socket_path = socket_path
        self._token = token or ""
        self._handlers = handlers
        self._process_identity_fn = process_identity_fn
        self._sock: Optional[socket.socket] = None
        self._thread: Optional[threading.Thread] = None
        self._lock = threading.Lock()
        self._workers_lock = threading.Lock()
        self._workers: set[threading.Thread] = set()
        self._stop_command_seen = False
        self._running = False
        # Bounded connection workers: a slow client can occupy at
        # most one slot and never stall other control clients behind
        # a read deadline.
        self._slots = threading.Semaphore(_MAX_WORKERS)
        # Identity of OUR bound socket (dev, ino) plus whether this
        # instance created the path: shutdown unlinks only its own.
        self._bound_identity: Optional[tuple] = None
        self._owns_path = False
        self._companions: list[Any] = []

    def attach_companion(self, companion: Any) -> None:
        """Register a companion control listener to stop alongside this server."""
        with self._lock:
            self._companions.append(companion)

    # -- lifecycle ----------------------------------------------------

    def start(self) -> str:
        """Bind and serve. Safe to call once; raises on double start."""
        with self._lock:
            if self._running:
                raise ControlError("already_running", "control server is running")
            path = self.socket_path
            parent = os.path.dirname(path)
            if parent:
                os.makedirs(parent, exist_ok=True)
            sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            try:
                try:
                    sock.bind(path)
                except OSError:
                    # Bind failed: only a stale OWNED socket with no
                    # live server behind it may be replaced. A live
                    # server, a non-socket, or another user's file is
                    # left alone and startup fails loudly -- never
                    # unlink an arbitrary file or a live socket.
                    if self._probe_live(path):
                        raise ControlError(
                            "socket_in_use",
                            "another control server owns %s" % path,
                        )
                    if not _is_owned_socket(path):
                        raise ControlError(
                            "socket_path_blocked",
                            "not an owned socket: %s" % path,
                        )
                    try:
                        os.unlink(path)
                    except OSError as exc:
                        raise ControlError(
                            "socket_stale_cleanup_failed",
                            "%s: %s" % (type(exc).__name__, exc),
                        )
                    sock.bind(path)
                try:
                    os.chmod(path, 0o600)
                except OSError:
                    pass
                sock.listen(8)
            except Exception:
                try:
                    sock.close()
                except OSError:
                    pass
                raise
            self._sock = sock
            self._owns_path = True
            try:
                # Identity of the path WE just created: fstat on the
                # socket fd reports the sockfs inode, which never
                # equals the path's filesystem inode -- so capture
                # the path identity itself right after our bind.
                st = os.lstat(path)
                if stat.S_ISSOCK(st.st_mode):
                    self._bound_identity = (st.st_dev, st.st_ino)
                else:
                    self._bound_identity = None
            except OSError:
                self._bound_identity = None
            self._running = True
            thread = threading.Thread(
                target=self._serve, name="control-plane", daemon=True)
            self._thread = thread
            thread.start()
            return path

    def stop(self) -> None:
        """Stop serving and release the socket. Idempotent.

        Shuts the listener down before closing so a thread parked in
        accept() wakes promptly instead of lingering to the join
        timeout. A process-stop callback is allowed to finish its bounded
        drain and send its final reply before this method returns, so the
        embedding runtime can safely close process-owned resources. Unlinks
        the path only when its filesystem identity still matches this
        instance's own bound socket.
        """
        with self._lock:
            self._running = False
            sock, self._sock = self._sock, None
            identity, owns = self._bound_identity, self._owns_path
            self._bound_identity, self._owns_path = None, False
            companions = list(self._companions)
            self._companions.clear()
        for companion in companions:
            try:
                companion.stop()
            except Exception:
                pass
        if sock is not None:
            try:
                try:
                    sock.shutdown(socket.SHUT_RDWR)
                except OSError:
                    pass
            finally:
                try:
                    sock.close()
                except OSError:
                    pass
        thread = self._thread
        if thread is not None and thread is not threading.current_thread():
            thread.join(timeout=5.0)
        # A stop handler shuts down the public HTTP server before this
        # control worker can serialize its final drain receipt. The main
        # server thread calls stop() as part of process cleanup, so wait
        # for that worker before closing credentials/ledger state and
        # exiting. Other control commands remain bounded by the normal
        # shutdown join; the stop callback itself is bounded by its grace.
        with self._workers_lock:
            workers = tuple(self._workers)
            wait_for_stop = self._stop_command_seen
        for worker in workers:
            if worker is threading.current_thread():
                continue
            worker.join(timeout=None if wait_for_stop else 5.0)
        if owns:
            try:
                info = os.lstat(self.socket_path)
                if (stat.S_ISSOCK(info.st_mode)
                        and (info.st_dev, info.st_ino) == identity):
                    try:
                        os.unlink(self.socket_path)
                    except OSError:
                        pass
            except OSError:
                pass

    @staticmethod
    def _probe_live(path: str) -> bool:
        try:
            probe = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            probe.settimeout(1.0)
            try:
                probe.connect(path)
            finally:
                probe.close()
            return True
        except OSError:
            return False

    # -- serving ------------------------------------------------------

    def _serve(self) -> None:
        sock = self._sock
        while self._running and sock is not None:
            try:
                conn, _ = sock.accept()
            except OSError:
                break
            if not self._slots.acquire(blocking=False):
                try:
                    self._reply(conn, _error("busy", "try again"))
                except OSError:
                    pass
                try:
                    conn.close()
                except OSError:
                    pass
                continue
            worker = threading.Thread(
                target=self._serve_one, args=(conn,),
                name="control-worker", daemon=True)
            with self._workers_lock:
                self._workers.add(worker)
            worker.start()

    def _serve_one(self, conn: socket.socket) -> None:
        try:
            self._handle(conn)
        except Exception:
            pass
        finally:
            try:
                conn.close()
            except OSError:
                pass
            try:
                self._slots.release()
            except Exception:
                pass
            with self._workers_lock:
                self._workers.discard(threading.current_thread())

    def _read_frame(self, conn: socket.socket) -> bytes:
        """Read one command frame: up to the first newline, bounded.

        Returns the frame bytes WITHOUT the newline. A half-close
        with no newline still yields what arrived (compatibility).
        Raises :class:`ControlError` on oversize frames, on trailing
        data after the newline, and on a read timeout that arrives
        with no complete frame and no EOF: a timeout is not
        successful completion of a partial command.

        An oversized command detected mid-frame is drained (up to a
        discard ceiling) BEFORE the error is raised: replying and
        closing while the client is still sending resets the
        connection and the client never sees the rejection. Once the
        terminating newline has arrived, the client has finished
        framing its command, so an oversized frame is rejected
        immediately.
        """
        conn.settimeout(READ_DEADLINE_S)
        chunks = bytearray()
        eof = False
        while True:
            try:
                block = conn.recv(4096)
            except socket.timeout:
                break
            if not block:
                eof = True
                break
            chunks.extend(block)
            if b"\n" in chunks:
                break
            if len(chunks) > MAX_REQUEST_BYTES:
                self._drain_oversized(conn)
                raise ControlError(
                    "oversized_command", "command too large")
        if b"\n" in chunks:
            frame, trailing = bytes(chunks).split(b"\n", 1)
            if len(frame) > MAX_REQUEST_BYTES:
                raise ControlError(
                    "oversized_command", "command too large")
            if trailing.strip():
                raise ControlError(
                    "trailing_data", "data after command frame")
            return frame
        if not eof:
            raise ControlError(
                "incomplete_command", "command frame incomplete")
        return bytes(chunks)

    @staticmethod
    def _drain_oversized(conn: socket.socket) -> None:
        """Consume a mid-frame oversized command up to a ceiling.

        Best effort: timeouts, closes, and errors end the drain; the
        caller raises the rejection afterwards either way.
        """
        drained = 0
        while True:
            try:
                block = conn.recv(4096)
            except (socket.timeout, OSError):
                break
            if not block:
                break
            drained += len(block)
            if b"\n" in block or drained > DISCARD_CAP_BYTES:
                break

    def _handle(self, conn: socket.socket) -> None:
        try:
            try:
                frame = self._read_frame(conn)
            except ControlError as exc:
                self._reply(conn, _error(exc.code, exc.detail))
                return
            try:
                request = json.loads(frame.decode("utf-8"))
            except Exception:
                self._reply(conn, _error("bad_request", "not a JSON object"))
                return
            if not isinstance(request, dict):
                self._reply(conn, _error("bad_request", "not a JSON object"))
                return
            response = self._dispatch(request)
            if response.get("ok") is True:
                response.setdefault("control_peer_pid", os.getpid())
                identity = None
                if self._process_identity_fn is not None:
                    try:
                        identity = self._process_identity_fn()
                        if not isinstance(identity, dict):
                            identity = None
                    except Exception:
                        identity = None
                response.setdefault("deployment_identity", identity)
        except Exception:
            # Never leak exception text to the client: stable code.
            response = _error("internal", "control failed")
        try:
            self._reply(conn, response)
        except OSError:
            pass

    @staticmethod
    def _reply(conn: socket.socket, response: Dict[str, Any]) -> None:
        try:
            payload = json.dumps(response).encode("utf-8")
        except Exception:
            payload = b'{"ok": false, "error": "internal"}'
        conn.sendall(payload)

    # -- dispatch -----------------------------------------------------

    def _dispatch(self, request: Dict[str, Any]) -> Dict[str, Any]:
        presented = request.get("token", "")
        expected = self._token or ""
        if not expected or not presented or not hmac.compare_digest(
                str(presented), expected):
            return _error("unauthorized", "invalid operator credential")
        command = request.get("command", "")
        arguments = request.get("arguments", {})
        if not isinstance(arguments, dict):
            return _error("bad_request", "arguments must be an object")
        return self.dispatch_authorized(command, arguments)

    def dispatch_authorized(
        self, command: Any, arguments: Dict[str, Any]
    ) -> Dict[str, Any]:
        """Dispatch an already-authenticated control command through handlers."""
        if not isinstance(arguments, dict):
            return _error("bad_request", "arguments must be an object")
        handlers = self._handlers
        try:
            if command == "status":
                baseline = arguments.get("shadow_qualification_baseline")
                if ("shadow_qualification_baseline" in arguments
                        and not isinstance(baseline, dict)):
                    return _error(
                        "bad_request",
                        "shadow_qualification_baseline must be an object")
                if baseline is None:
                    return self._ok(handlers.status())
                return self._ok(handlers.status(
                    qualification_baseline=baseline))
            if command == "credentials":
                return self._ok(handlers.credential_list())
            if command == "drain":
                return self._ok(handlers.drain(
                    reason_code=str(arguments.get("reason_code", "") or "")[:128],
                    operator_action_id=str(
                        arguments.get("operator_action_id", "") or "")[:128]))
            if command == "undrain":
                return self._ok(handlers.undrain(
                    operator_action_id=str(
                        arguments.get("operator_action_id", "") or "")[:128]))
            if command == "disable_route":
                env = str(arguments.get("environment", "") or "")
                reason = str(arguments.get("reason", "") or "")
                if not env:
                    return _error("bad_request", "environment is required")
                return self._ok(handlers.disable_route(env, reason))
            if command == "enable_route":
                env = str(arguments.get("environment", "") or "")
                if not env:
                    return _error("bad_request", "environment is required")
                return self._ok(handlers.enable_route(env))
            if command == "capacity_freeze":
                frozen = arguments.get("frozen")
                if not isinstance(frozen, bool):
                    return _error("bad_request", "frozen must be a boolean")
                expected_generation = arguments.get("expected_generation")
                if type(expected_generation) is not int:
                    return _error("bad_request", "expected_generation is required")
                reason = str(arguments.get("reason", "") or "")
                return self._ok(handlers.capacity_freeze(
                    frozen, reason, expected_generation))
            if command == "capacity_override":
                target_key = str(arguments.get("target_key", "") or "")
                model = str(arguments.get("model", "") or "")
                reason = str(arguments.get("reason", "") or "")
                try:
                    limit = int(arguments.get("limit"))
                    ttl_seconds = float(arguments.get("ttl_seconds"))
                except (TypeError, ValueError):
                    return _error("bad_request", "limit and ttl_seconds must be numeric")
                if not target_key or not model or not reason:
                    return _error("bad_request", "target_key, model, and reason are required")
                expected_generation = arguments.get("expected_generation")
                if type(expected_generation) is not int:
                    return _error("bad_request", "expected_generation is required")
                return self._ok(handlers.capacity_override(
                    target_key, model, limit, ttl_seconds, reason,
                    expected_generation))
            if command == "capacity_reconcile":
                expected_generation = arguments.get("expected_generation")
                if type(expected_generation) is not int:
                    return _error("bad_request", "expected_generation is required")
                return self._ok(handlers.capacity_reconcile(expected_generation))
            if command == "capacity_inspect":
                # READ-ONLY: the capacity report mutates nothing, so it
                # needs no generation pin.
                return self._ok(handlers.capacity_inspect())
            if command == "capacity_override_clear":
                target_key = str(arguments.get("target_key", "") or "")
                if not target_key:
                    return _error("bad_request", "target_key is required")
                expected_generation = arguments.get("expected_generation")
                if type(expected_generation) is not int:
                    return _error("bad_request", "expected_generation is required")
                reason = str(arguments.get("reason", "") or "")
                return self._ok(handlers.capacity_override_clear(
                    target_key, reason, expected_generation))
            if command == "stop":
                grace = arguments.get("grace_seconds", 30)
                try:
                    grace_s = float(grace)
                except (TypeError, ValueError):
                    return _error("bad_request", "grace_seconds must be a number")
                if (not math.isfinite(grace_s) or grace_s < 0
                        or grace_s > MAX_STOP_GRACE_SECONDS):
                    return _error("bad_request", "grace_seconds exceeds the bounded shutdown limit")
                with self._workers_lock:
                    self._stop_command_seen = True
                return self._ok(handlers.stop(grace_s))
            if command == "start":
                return _error("unsupported", "start is launcher-owned")
            # No request echo: error codes only, never request excerpts.
            return _error("unknown_command", "unknown command")
        except ControlError as exc:
            return _error(exc.code, exc.detail)
        except Exception:
            # Never leak exception text to the client: stable code.
            return _error("handler_failed", "handler failed")

    @staticmethod
    def _ok(result: Any) -> Dict[str, Any]:
        if isinstance(result, dict):
            out = {"ok": True}
            out.update(result)
            return out
        return {"ok": True, "result": result}
