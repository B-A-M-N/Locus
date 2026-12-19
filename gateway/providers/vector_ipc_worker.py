"""Managed local Unix-socket transport reference worker (LOC-R26, R30-023..025).

Executes ONLY the exact, already-authorized ``ManagedTransportAttempt`` pinned by
Locus. Enforces:
- ``SO_PEERCRED`` client UID verification.
- Full transport security parity with Python (URL validation, credential-bearing
  URL refusal, non-loopback credential-bearing plaintext refusal, redirect
  refusal stripping Location + framing headers).
- Bounded ``ThreadPoolExecutor`` connection handling, bounded tombstones &
  diagnostics, duplicate active ``attempt_id`` rejection.
- Absolute monotonic deadline enforcement across setup, dispatch, and streaming.
- Isolated connection pooling keyed by ``(origin, provider, account,
  credential_version, security_policy_hash)``.
"""
from __future__ import annotations

import base64
from collections import deque
from concurrent.futures import ThreadPoolExecutor
import http.client
import ipaddress
import os
import socket
import threading
import time
from typing import Any
import urllib.parse

from gateway.providers.transport_backend import (
    IPC_PROTOCOL_VERSION,
    decode_ipc_chunk_b64,
    IsolatedConnectionPool,
    IsolatedConnectionPoolKey,
    recv_ipc_frame,
    send_ipc_frame,
    verify_unix_peer_uid,
)


def _is_loopback_host(host: str) -> bool:
    h = (host or "").strip().lower()
    if h == "localhost":
        return True
    try:
        return ipaddress.ip_address(h).is_loopback
    except ValueError:
        return False


class ManagedVectorIPCWorker:
    """Bounded local Unix-socket reference worker executing Locus-pinned attempts."""

    def __init__(
        self,
        socket_path: str,
        *,
        expected_client_uid: int | None = None,
        pool: IsolatedConnectionPool | None = None,
        max_workers: int = 32,
        max_history: int = 1024,
        inject_drop_after_dispatch: bool = False,
    ) -> None:
        self.socket_path = socket_path
        self.expected_client_uid = os.getuid() if expected_client_uid is None else expected_client_uid
        self.pool = pool or IsolatedConnectionPool()
        self._max_workers = max(2, int(max_workers))
        self.inject_drop_after_dispatch = inject_drop_after_dispatch
        self._server_sock: socket.socket | None = None
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        self._executor: ThreadPoolExecutor | None = None
        self._active_lock = threading.Lock()
        self._active_conns: dict[str, http.client.HTTPConnection] = {}
        self._active_states: dict[str, str] = {}
        self._cancelled_order: deque[str] = deque(maxlen=max_history)
        self._cancelled_set: set[str] = set()
        self.executed_attempts: deque[dict[str, Any]] = deque(maxlen=max_history)

    def start(self) -> None:
        if os.path.exists(self.socket_path):
            os.unlink(self.socket_path)
        sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        sock.bind(self.socket_path)
        os.chmod(self.socket_path, 0o600)
        sock.listen(64)
        sock.settimeout(0.2)
        self._server_sock = sock
        self._executor = ThreadPoolExecutor(max_workers=self._max_workers, thread_name_prefix="vec-ipc")
        self._stop.clear()
        self._thread = threading.Thread(target=self._serve_loop, daemon=True)
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        if self._server_sock is not None:
            try:
                self._server_sock.close()
            except Exception:
                pass
            self._server_sock = None
        if self._thread is not None:
            self._thread.join(timeout=2.0)
            self._thread = None
        with self._active_lock:
            for conn in list(self._active_conns.values()):
                try:
                    conn.close()
                except Exception:
                    pass
            self._active_conns.clear()
            self._active_states.clear()
        if self._executor is not None:
            self._executor.shutdown(wait=False)
            self._executor = None
        self.pool.close_all()
        if os.path.exists(self.socket_path):
            try:
                os.unlink(self.socket_path)
            except OSError:
                pass

    def _serve_loop(self) -> None:
        assert self._server_sock is not None
        while not self._stop.is_set():
            try:
                client_sock, _ = self._server_sock.accept()
            except socket.timeout:
                continue
            except OSError:
                break
            if self._executor is not None:
                self._executor.submit(self._handle_client, client_sock)
            else:
                client_sock.close()

    def _handle_client(self, client_sock: socket.socket) -> None:
        try:
            client_sock.settimeout(15.0)
            verify_unix_peer_uid(client_sock, self.expected_client_uid)
            frame = recv_ipc_frame(client_sock)
            if frame.get("protocol_version") != IPC_PROTOCOL_VERSION:
                send_ipc_frame(client_sock, {
                    "type": "pre_dispatch_rejected",
                    "message": "unsupported IPC protocol version",
                })
                return
            op = frame.get("op")
            if op == "cancel":
                self._handle_cancel(client_sock, str(frame.get("attempt_id", "")))
                return
            if op != "execute":
                send_ipc_frame(client_sock, {
                    "type": "pre_dispatch_rejected",
                    "message": f"unsupported op {op!r}",
                })
                return
            self._handle_execute(client_sock, frame)
        except Exception:
            pass
        finally:
            try:
                client_sock.close()
            except Exception:
                pass

    def _record_cancelled_locked(self, attempt_id: str) -> None:
        if len(self._cancelled_order) == self._cancelled_order.maxlen:
            evicted = self._cancelled_order.popleft()
            self._cancelled_set.discard(evicted)
        self._cancelled_order.append(attempt_id)
        self._cancelled_set.add(attempt_id)

    def _handle_cancel(self, client_sock: socket.socket, attempt_id: str) -> None:
        with self._active_lock:
            self._record_cancelled_locked(attempt_id)
            conn = self._active_conns.get(attempt_id)
            if conn is not None:
                self._active_states[attempt_id] = "CANCELLING"
        if conn is not None:
            try:
                conn.close()
            except Exception:
                pass
            send_ipc_frame(client_sock, {
                "cancelled": True,
                "state": "uncertain",
                "detail": "upstream socket closed; upstream outcome may be uncertain",
            })
            return
        send_ipc_frame(client_sock, {"cancelled": False, "state": "not_found", "detail": "attempt not active"})

    def _handle_execute(self, client_sock: socket.socket, frame: dict[str, Any]) -> None:
        attempt = frame.get("attempt") or {}
        policy = frame.get("policy") or {}
        req = frame.get("request") or {}
        attempt_id = str(attempt.get("attempt_id", ""))
        timeout_rem = float(attempt.get("timeout_remaining_seconds", 0.0) or 0.0)
        if timeout_rem <= 0.0:
            send_ipc_frame(client_sock, {
                "type": "pre_dispatch_rejected",
                "message": "attempt authorization deadline already expired",
            })
            return

        # R30-025: Enforce absolute monotonic deadline across setup, dispatch, and reads.
        deadline_mono = time.monotonic() + timeout_rem

        url = str(req.get("url", ""))
        parsed = urllib.parse.urlsplit(url)
        if parsed.scheme not in {"http", "https"} or not parsed.hostname:
            send_ipc_frame(client_sock, {
                "type": "pre_dispatch_rejected",
                "message": "invalid upstream URL",
            })
            return
        # R30-023: Full transport security parity with Python transport.
        if parsed.username is not None or parsed.password is not None:
            send_ipc_frame(client_sock, {
                "type": "pre_dispatch_rejected",
                "message": "credential-bearing upstream URLs are not allowed",
            })
            return
        if parsed.scheme == "http" and not bool(policy.get("allow_http", False)):
            send_ipc_frame(client_sock, {
                "type": "pre_dispatch_rejected",
                "message": "plain-text HTTP forbidden by pinned transport policy",
            })
            return
        headers = {str(k): str(v) for k, v in (req.get("headers") or {}).items()}
        if parsed.scheme == "http" and not _is_loopback_host(parsed.hostname):
            lowered = {k.lower() for k in headers}
            if (lowered & {"authorization", "x-api-key"}) and not bool(policy.get("allow_insecure_auth", False)):
                send_ipc_frame(client_sock, {
                    "type": "pre_dispatch_rejected",
                    "message": "credential-bearing non-loopback plain-text HTTP is forbidden",
                })
                return

        port = parsed.port or (443 if parsed.scheme == "https" else 80)
        origin = f"{parsed.scheme}://{parsed.hostname}:{port}"
        pool_key = IsolatedConnectionPoolKey(
            origin=origin,
            provider=str(attempt.get("provider", "")),
            account=str(attempt.get("account", "")),
            credential_version=str(attempt.get("credential_version", "")),
            security_policy_hash=str(policy.get("security_policy_hash", "")),
        )
        method = str(req.get("method", "POST"))
        body = decode_ipc_chunk_b64(req.get("body_b64"))
        stream = bool(req.get("stream", False))
        max_resp = int(attempt.get("max_response_bytes", 4 * 1024 * 1024))
        max_stream = int(attempt.get("max_stream_bytes", 16 * 1024 * 1024))

        # R30-024: Reject duplicate active attempt IDs.
        with self._active_lock:
            if attempt_id and attempt_id in self._active_states:
                send_ipc_frame(client_sock, {
                    "type": "pre_dispatch_rejected",
                    "message": f"duplicate active attempt_id {attempt_id!r}",
                })
                return
            if attempt_id in self._cancelled_set:
                send_ipc_frame(client_sock, {
                    "type": "pre_dispatch_rejected",
                    "message": "cancelled before dispatch",
                })
                return
            if attempt_id:
                self._active_states[attempt_id] = "ACCEPTED"

        self.executed_attempts.append({
            "attempt_id": attempt_id,
            "provider": pool_key.provider,
            "account": pool_key.account,
            "model": str(attempt.get("model", "")),
            "credential_version": pool_key.credential_version,
        })

        t0 = time.monotonic()
        rem = deadline_mono - t0
        if rem <= 0.0:
            with self._active_lock:
                self._active_states.pop(attempt_id, None)
            send_ipc_frame(client_sock, {"type": "pre_dispatch_rejected", "message": "deadline expired"})
            return

        conn, reused = self.pool.acquire(
            pool_key,
            scheme=parsed.scheme,
            host=parsed.hostname,
            port=port,
            timeout=rem,
        )
        with self._active_lock:
            if attempt_id in self._cancelled_set:
                self._active_states.pop(attempt_id, None)
                self.pool.release(pool_key, conn, reusable=reused)
                send_ipc_frame(client_sock, {"type": "pre_dispatch_rejected", "message": "cancelled before dispatch"})
                return
            self._active_conns[attempt_id] = conn
            self._active_states[attempt_id] = "DISPATCHING"

        reusable = False
        try:
            path = parsed.path or "/"
            if parsed.query:
                path = f"{path}?{parsed.query}"
            conn.request(method, path, body=body if body else None, headers=headers)
            if self.inject_drop_after_dispatch:
                client_sock.close()
                return
            resp = conn.getresponse()
            resp_headers = {str(k).lower(): str(v) for k, v in resp.getheaders()}
            if 300 <= resp.status < 400 and not bool(policy.get("follow_redirects", False)):
                # R30-023: Strip Location AND conflicting framing headers on redirect refusal.
                resp_headers.pop("location", None)
                resp_headers.pop("content-length", None)
                resp_headers.pop("transfer-encoding", None)
                resp.read()
                send_ipc_frame(client_sock, {
                    "type": "response",
                    "status": resp.status,
                    "headers": resp_headers,
                    "body_b64": "",
                    "streaming": False,
                    "transport_timings": {"connection_reused": reused, "ttfb_ms": round((time.monotonic() - t0) * 1000.0, 3)},
                })
                reusable = not resp.will_close
                return

            ttfb_ms = round((time.monotonic() - t0) * 1000.0, 3)
            if stream:
                with self._active_lock:
                    self._active_states[attempt_id] = "STREAMING"
                send_ipc_frame(client_sock, {
                    "type": "response",
                    "status": resp.status,
                    "headers": resp_headers,
                    "streaming": True,
                    "transport_timings": {"connection_reused": reused, "ttfb_ms": ttfb_ms},
                })
                total = 0
                while True:
                    rem_read = deadline_mono - time.monotonic()
                    if rem_read <= 0.0:
                        send_ipc_frame(client_sock, {"type": "error", "message": "absolute deadline exceeded during stream"})
                        return
                    if conn.sock is not None:
                        conn.sock.settimeout(rem_read)
                    chunk = resp.read(4096)
                    if not chunk:
                        break
                    total += len(chunk)
                    if total > max_stream:
                        send_ipc_frame(client_sock, {"type": "error", "message": "stream exceeded max_stream_bytes"})
                        return
                    send_ipc_frame(client_sock, {
                        "type": "chunk",
                        "data_b64": base64.b64encode(chunk).decode("ascii"),
                    })
                send_ipc_frame(client_sock, {"type": "end"})
                reusable = not resp.will_close
                return

            rem_body = deadline_mono - time.monotonic()
            if rem_body <= 0.0:
                send_ipc_frame(client_sock, {"type": "uncertain", "message": "absolute deadline exceeded before body read"})
                return
            if conn.sock is not None:
                conn.sock.settimeout(rem_body)
            data = resp.read(max_resp + 1)
            if len(data) > max_resp:
                send_ipc_frame(client_sock, {"type": "uncertain", "message": "response exceeded max_response_bytes"})
                return
            reusable = not resp.will_close
            send_ipc_frame(client_sock, {
                "type": "response",
                "status": resp.status,
                "headers": resp_headers,
                "body_b64": base64.b64encode(data).decode("ascii"),
                "streaming": False,
                "transport_timings": {"connection_reused": reused, "ttfb_ms": ttfb_ms},
            })
        except Exception as exc:
            try:
                send_ipc_frame(client_sock, {
                    "type": "uncertain",
                    "message": f"upstream transport error after dispatch: {type(exc).__name__}",
                })
            except Exception:
                pass
        finally:
            with self._active_lock:
                self._active_conns.pop(attempt_id, None)
                self._active_states.pop(attempt_id, None)
            self.pool.release(pool_key, conn, reusable=reusable)


__all__ = ["ManagedVectorIPCWorker"]
