"""The process-wide registry of Go capacity authority clients.

One transport per capacity domain: every logical request using the same
socket shares the client, so the live-handle map (the double-permit
guard and the attempt-conflict detection) actually covers cross-request
races instead of being empty in a per-request instance.

This module owns that cache and nothing else. The client it caches
lives in ``gateway.runtime.go_capacity_client``; the operator-role
client lives in ``gateway.runtime.go_operator_client``.

Callers should not look a client up here directly: the composition
creates the client and hands it to the paths that need it, so the
client is an injected dependency rather than a global lookup. This
module remains the single place that decides which client a domain
gets, and the single place that evicts one.
"""

from __future__ import annotations

import os
import socket
import threading
from typing import Any, Dict, List, Optional, Tuple

from gateway.runtime.capacity_authority import CapacityAuthorityError
from gateway.runtime.go_capacity_client import (
    DEFAULT_TIMEOUT_S,
    SOCKET_ENV,
    GoCapacityAuthority,
)
from gateway.runtime.go_operator_client import GoOperatorAuthority


_DOMAIN_LOCK = threading.Lock()
#: (role, socket path) -> client. The role is part of the key: the
#: worker role holds live admission handles, the operator role holds
#: none, and the two are different clients on the same socket.
_DOMAIN_CLIENTS: Dict[Tuple[str, str], Any] = {}
# Bound on distinct socket domains cached process-wide. Domains are
# ~1 in practice (one sidecar socket); overflow evicts the oldest
# domain with no live handles, else raises fail-closed rather than
# silently aliasing transports.
MAX_DOMAIN_CLIENTS = 16


def _probe_sidecar(socket_path: str, timeout_s: float) -> None:
    """Fail loudly when the sidecar is unreachable.

    Raises CapacityAuthorityError("socket_down", ...) instead of
    letting the caller proceed and silently fall back to another
    authority. A passed probe is not a permit: the subsequent RPC can
    still fail, and that failure also raises (never falls back).
    """
    if not socket_path:
        raise CapacityAuthorityError("socket_down",
                                     "no sidecar socket configured")
    probe = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    try:
        try:
            timeout = max(0.01, min(2.0, float(timeout_s or 0.25)))
        except (TypeError, ValueError):
            timeout = 0.25
        probe.settimeout(timeout)
        try:
            probe.connect(socket_path)
        except (FileNotFoundError, ConnectionRefusedError,
                OSError) as exc:
            raise CapacityAuthorityError("socket_down",
                                         str(exc)[:200])
        except Exception as exc:
            raise CapacityAuthorityError("socket_down",
                                         str(exc)[:200])
    finally:
        try:
            probe.close()
        except Exception:
            pass


def shared_go_authority(socket_path: Optional[str] = None,
                        timeout_s: Optional[float] = None
                        ) -> GoCapacityAuthority:
    """Return the shared WORKER-role client for one sidecar socket domain.

    One transport per capacity domain: every logical request using the
    same socket shares the client, so the live-handle map (double-
    permit guard, attempt-conflict detection) actually covers cross-
    request races instead of being empty in a per-request instance.
    Probes the socket first: explicit Go mode with an unavailable
    sidecar raises here, never silently falls back to Python.
    """
    return _shared_client(GoCapacityAuthority, "worker",
                          socket_path, timeout_s)


def shared_go_operator_authority(socket_path: Optional[str] = None,
                                 timeout_s: Optional[float] = None
                                 ) -> GoOperatorAuthority:
    """Return the shared OPERATOR-role client for one sidecar socket domain.

    The operator role (policy installation, drain, recovery reconcile)
    is a different client from the worker role: it holds no admission
    handles, and it is the only role allowed to perform the
    authority's own mutations. It shares the transport's socket domain
    with the worker client when the deployment runs one socket.
    """
    return _shared_client(GoOperatorAuthority, "operator",
                          socket_path, timeout_s)


def _shared_client(factory: Any, role: str,
                   socket_path: Optional[str],
                   timeout_s: Optional[float]) -> Any:
    """The one client for one (role, socket domain)."""
    from gateway.runtime.capacity_authority import CapacityAuthorityError
    path = socket_path or os.environ.get(SOCKET_ENV, "") or ""
    if not path:
        raise CapacityAuthorityError(
            "socket_down", "no sidecar socket configured")
    key = (role, path)
    with _DOMAIN_LOCK:
        existing = _DOMAIN_CLIENTS.get(key)
        if existing is not None:
            _probe_sidecar(path, existing._timeout_s)
            return existing
        instance = factory(socket_path=path,
                           timeout_s=(timeout_s
                                      if timeout_s
                                      else DEFAULT_TIMEOUT_S))
        if len(_DOMAIN_CLIENTS) >= MAX_DOMAIN_CLIENTS:
            evicted = False
            for old_key, old in list(_DOMAIN_CLIENTS.items()):
                # A domain is evictable only when NOTHING is owned by
                # it: no live reservations, no pending acquisitions,
                # no UNRESOLVED liabilities, and no in-flight recovery
                # ownership.
                #
                # Evicting on an empty ``_live`` map alone would
                # abandon an unresolved liability: the ticket would
                # stay on the orphaned Python object, but the shared
                # registry would no longer expose it for handoff or
                # recovery, so it could never be settled.
                try:
                    # The client knows whether it owns server-side
                    # state; the registry must not reach into it.
                    busy = bool(old.owns_capacity())
                except Exception:
                    busy = True
                if not busy:
                    _DOMAIN_CLIENTS.pop(old_key, None)
                    evicted = True
                    break
            if not evicted:
                raise CapacityAuthorityError(
                    "overloaded",
                    "too many sidecar domains with outstanding ownership")
        _probe_sidecar(path, instance._timeout_s)
        _DOMAIN_CLIENTS[key] = instance
        return instance


def worker_clients() -> List[Any]:
    """The live WORKER-role clients: the ones that can own liabilities.

    The operator role holds no admission handles and no unresolved
    liabilities, so a liability handoff only ever considers the
    worker clients. The role is part of the registry key, so this is
    a lookup, not a guess.
    """
    with _DOMAIN_LOCK:
        return [client for (role, _path), client in _DOMAIN_CLIENTS.items()
                if role == "worker"]


def authority_for_domain(socket_path: str,
                          role: str = "worker") -> Optional["GoCapacityAuthority"]:
    """Return the LIVE client that owns one socket domain, if any.

    Recovery MUST observe a liability through the authority that owns
    it. A liability recorded against domain A can only be discharged by
    A: another authority's ``NOT_FOUND`` proves nothing about A, and
    treating it as proof would silently DROP a live liability.

    This lookup returns only a client that is REGISTERED for that
    exact domain. It never creates one, and it never falls back to
    the currently selected default socket: an unreachable or unknown
    domain is reported as unknown so the caller can preserve the
    liability as ``durable_only`` instead of guessing.

    Never raises.
    """
    if not socket_path:
        return None
    try:
        with _DOMAIN_LOCK:
            return _DOMAIN_CLIENTS.get((role, socket_path))
    except Exception:
        return None


def reset_shared_go_authorities() -> None:
    """Test-only: drop all cached domain clients."""
    with _DOMAIN_LOCK:
        _DOMAIN_CLIENTS.clear()
