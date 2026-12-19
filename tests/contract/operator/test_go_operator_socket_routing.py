"""The operator-role operations must reach the OPERATOR socket.

Under a separate-identity deployment the gateway (a WORKER identity)
and the operator control plane (an OPERATOR identity) are different
processes. The serving gateway still has to install its capacity
policy and drain the authority -- operations the sidecar reserves for
the operator -- without acquiring unrestricted operator privileges on
the socket it uses for admission.

The sidecar therefore serves those operations on a SEPARATE operator
socket, and the worker socket refuses them. The Python client must
route the operator operations to that socket.

These tests pin the routing:
  - an operator op goes to the operator socket;
  - a worker op stays on the worker socket;
  - with no operator socket configured, the operator op uses the
    worker socket (the single-identity deployment is unchanged).
"""
from __future__ import annotations

import json
import socket
import threading

from gateway.runtime import go_capacity_authority as gca


def _operator_client(**kwargs):
    """The OPERATOR-role client: the drain is an operator operation."""
    from gateway.runtime.go_operator_client import GoOperatorAuthority
    return GoOperatorAuthority(**kwargs)


class _RecordingServer:
    """A Unix socket server that records the op of each frame."""

    def __init__(self, path: str) -> None:
        self.path = path
        self.ops: list = []
        self._sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self._sock.bind(path)
        self._sock.listen(8)
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._serve, daemon=True)
        self._thread.start()

    def _serve(self) -> None:
        while not self._stop.is_set():
            try:
                conn, _ = self._sock.accept()
            except OSError:
                return
            try:
                hdr = conn.recv(4)
                if len(hdr) < 4:
                    continue
                n = int.from_bytes(hdr, "big")
                payload = b""
                while len(payload) < n:
                    chunk = conn.recv(n - len(payload))
                    if not chunk:
                        break
                    payload += chunk
                env = json.loads(payload.decode("utf-8"))
                self.ops.append(env.get("op"))
                body = json.dumps({"ok": True, "op": env.get("op"),
                                   "id": env.get("id"), "v": 1,
                                   "body": {}}).encode("utf-8")
                conn.sendall(len(body).to_bytes(4, "big") + body)
            except Exception:
                pass
            finally:
                try:
                    conn.close()
                except Exception:
                    pass

    def close(self) -> None:
        self._stop.set()
        try:
            self._sock.close()
        except Exception:
            pass


def _client(tmpdir, operator_socket=None):
    worker = tmpdir + "/worker.sock"
    # the drain is an OPERATOR-role operation: the operator client owns it
    client = _operator_client(socket_path=worker,
                              timeout_s=2.0,
                              operator_socket_path=operator_socket)
    return client, worker


def test_an_operator_op_is_routed_to_the_operator_socket(tmp_path):
    worker = str(tmp_path / "worker.sock")
    operator = str(tmp_path / "operator.sock")
    worker_srv = _RecordingServer(worker)
    operator_srv = _RecordingServer(operator)
    try:
        client = _operator_client(socket_path=worker, timeout_s=2.0,
                                  operator_socket_path=operator)
        try:
            client.set_drain(True)
        except Exception:
            pass
        assert "SetDrain" in operator_srv.ops, (
            "the operator op must reach the operator socket; "
            "operator ops=%r worker ops=%r" % (operator_srv.ops,
                                               worker_srv.ops))
        assert "SetDrain" not in worker_srv.ops, (
            "the operator op must NOT be sent to the worker socket; "
            "worker ops=%r" % (worker_srv.ops,))
    finally:
        worker_srv.close()
        operator_srv.close()


def test_a_worker_op_stays_on_the_worker_socket(tmp_path):
    worker = str(tmp_path / "worker.sock")
    operator = str(tmp_path / "operator.sock")
    worker_srv = _RecordingServer(worker)
    operator_srv = _RecordingServer(operator)
    try:
        client = _operator_client(socket_path=worker, timeout_s=2.0,
                                  operator_socket_path=operator)
        try:
            client.snapshot()
        except Exception:
            pass
        assert worker_srv.ops, (
            "a worker read must reach the worker socket")
        assert not operator_srv.ops, (
            "a worker read must NOT reach the operator socket; "
            "operator ops=%r" % (operator_srv.ops,))
    finally:
        worker_srv.close()
        operator_srv.close()


def test_without_an_operator_socket_the_worker_socket_is_used(tmp_path):
    worker = str(tmp_path / "worker.sock")
    worker_srv = _RecordingServer(worker)
    try:
        # the single-socket deployment: the operator client with no
        # operator socket falls back to the worker socket
        client = _operator_client(socket_path=worker, timeout_s=2.0,
                                  operator_socket_path="")
        try:
            client.set_drain(True)
        except Exception:
            pass
        assert "SetDrain" in worker_srv.ops, (
            "without an operator socket the single-socket deployment is "
            "unchanged; worker ops=%r" % (worker_srv.ops,))
    finally:
        worker_srv.close()
