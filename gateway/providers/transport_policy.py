"""Isolated outbound transport policy and reusable connection pool."""
from __future__ import annotations

import http.client
from functools import partial
import inspect
import ipaddress
import os
import socket
import ssl
import threading
import time
import urllib.error
import urllib.request
from dataclasses import dataclass
from typing import Any, Optional
from urllib.parse import urlsplit

from gateway.environment import gateway_env
from gateway.providers.connection_pool import (
    _DIRECT_CONNECTION_POOL,
    _DirectHTTPConnectionPool,
    _PooledHTTPResponse,
    _TransportTimingMixin,
    _ReusableHTTPConnection,
    _ReusableHTTPSConnection,
    _enable_low_latency_tcp,
)

# ---------------------------------------------------------------------------
# Transport policy (the adapter owns its own transport, not build_opener())
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class TransportPolicy:
    """Per-adapter outbound transport policy.

    ``use_environment_proxies=False`` builds the opener with an explicit empty
    ProxyHandler, so inherited proxy/TLS behaviour from the environment can
    never silently route upstream traffic. ``follow_redirects=False`` refuses
    redirects: credentials must not cross a route boundary via a 30x.
    """

    follow_redirects: bool = False
    use_environment_proxies: bool = False
    allow_http: bool = False


class NoRedirectHandler(urllib.request.HTTPRedirectHandler):
    """Refuse upstream redirects; they must not carry credentials onward."""

    def redirect_request(self, req, fp, code, msg, hdrs, newurl):  # noqa: D401
        return None


class _TimedHTTPConnection(_TransportTimingMixin,
                           http.client.HTTPConnection):
    """HTTPConnection with timings only; keeps urllib socket defaults."""


class _TimedHTTPSConnection(_TransportTimingMixin,
                            http.client.HTTPSConnection):
    """HTTPSConnection with timings only; keeps urllib TLS defaults."""


#: Connection-constructor parameters on this interpreter. Python 3.12+
#: removed the explicit ``check_hostname`` knob (policy lives on the SSL
#: context); older interpreters still accept it.
_HTTPS_CONNECTION_PARAMS = frozenset(
    inspect.signature(http.client.HTTPSConnection.__init__).parameters)


def build_isolated_opener(transport_timings=None) -> urllib.request.OpenerDirector:
    """Build a proxy-free, no-redirect opener with optional phase timings."""
    if transport_timings is None:
        return urllib.request.build_opener(
            urllib.request.ProxyHandler({}), NoRedirectHandler())

    class TimedHTTPHandler(urllib.request.HTTPHandler):
        def http_open(self, request):
            return self.do_open(partial(
                _TimedHTTPConnection,
                transport_timings=transport_timings), request)

    class TimedHTTPSHandler(urllib.request.HTTPSHandler):
        def https_open(self, request):
            extra = {"context": self._context}
            # Python 3.12+ removed HTTPSHandler._check_hostname and the
            # HTTPSConnection check_hostname parameter; hostname policy
            # comes from the SSL context there. Pass the legacy flag
            # only where the connection constructor still accepts it.
            if "check_hostname" in _HTTPS_CONNECTION_PARAMS:
                legacy_flag = getattr(self, "_check_hostname", None)
                if legacy_flag is not None:
                    extra["check_hostname"] = legacy_flag
            return self.do_open(
                partial(_TimedHTTPSConnection,
                        transport_timings=transport_timings),
                request, **extra)

    return urllib.request.build_opener(
        urllib.request.ProxyHandler({}), NoRedirectHandler(),
        TimedHTTPHandler(), TimedHTTPSHandler())


@dataclass(frozen=True)
class TransportPolicySnapshot:
    """Immutable generation-owned transport policy (P1-02).

    Frozen at generation build / request pin time so unrelated
    environment changes cannot silently alter transport policy for
    in-flight requests. Plaintext remains independently opt-in. Connection
    reuse is an off-by-default performance experiment and does not relax
    TLS, proxy, redirect, or credential checks.
    """

    allow_loopback_plaintext: bool = False
    allow_insecure_upstream_auth: bool = False
    allow_upstream_connection_reuse: bool = False
    upstream_connection_reuse_providers: tuple[str, ...] = ()


def snapshot_transport_policy_from_env() -> "TransportPolicySnapshot":
    """Freeze the effective transport policy from the environment."""
    try:
        from gateway.environment import normalize_gateway_environment
        normalize_gateway_environment()
    except Exception:
        pass
    try:
        loop = gateway_env("ALLOW_LOOPBACK_HTTP", "0") == "1"
    except Exception:
        loop = False
    try:
        insecure = gateway_env("ALLOW_INSECURE_UPSTREAM_AUTH", "0") == "1"
    except Exception:
        insecure = False
    try:
        reuse = os.environ.get("LOCUS_UPSTREAM_CONNECTION_REUSE", "0") == "1"
    except Exception:
        reuse = False
    try:
        reuse_providers = tuple(sorted({
            part.strip().casefold()
            for part in os.environ.get(
                "LOCUS_UPSTREAM_CONNECTION_REUSE_PROVIDERS", "").split(",")
            if part.strip()
        }))
    except Exception:
        reuse_providers = ()
    return TransportPolicySnapshot(
        allow_loopback_plaintext=bool(loop),
        allow_insecure_upstream_auth=bool(insecure),
        allow_upstream_connection_reuse=bool(reuse),
        upstream_connection_reuse_providers=reuse_providers)


import contextvars as _ctxvars

_pinned_transport_policy: "_ctxvars.ContextVar[Any]" = (
    _ctxvars.ContextVar("fi_gw_pinned_transport", default=None))


def pin_transport_policy(
    snapshot: Any = None,
) -> Any:
    """Pin a transport snapshot for the current request context.

    Returns the token to reset with :func:`unpin_transport_policy`.
    When ``snapshot`` is None the current environment is frozen.
    """
    if snapshot is None:
        snapshot = snapshot_transport_policy_from_env()
    return _pinned_transport_policy.set(snapshot)


def unpin_transport_policy(token: Any) -> None:
    """Release a pin acquired via :func:`pin_transport_policy`."""
    try:
        _pinned_transport_policy.reset(token)
    except Exception:
        pass


def pinned_transport_policy() -> Any:
    """The request-pinned snapshot, or None when unpinned."""
    try:
        return _pinned_transport_policy.get()
    except Exception:
        return None














def _connection_reuse_enabled(provider: str = ""):
    snapshot = pinned_transport_policy()
    if snapshot is not None:
        if bool(getattr(snapshot, "allow_upstream_connection_reuse", False)):
            return True
        providers = getattr(
            snapshot, "upstream_connection_reuse_providers", ()) or ()
        return str(provider or "").strip().casefold() in {
            str(item).strip().casefold() for item in providers
        }
    try:
        from gateway.environment import normalize_gateway_environment
        normalize_gateway_environment()
    except Exception:
        pass
    if os.environ.get("LOCUS_UPSTREAM_CONNECTION_REUSE", "0") == "1":
        return True
    providers = {
        part.strip().casefold()
        for part in os.environ.get(
            "LOCUS_UPSTREAM_CONNECTION_REUSE_PROVIDERS", "").split(",")
        if part.strip()
    }
    return str(provider or "").strip().casefold() in providers


def _is_loopback_host(host: str) -> bool:
    """Whether ``host`` is provably loopback (P1-02 item 5).

    IP literals use :mod:`ipaddress`. The bare ``localhost`` name is
    permitted only when resolution cannot turn it into a non-loopback
    connection: every resolved address must be loopback. A resolution
    failure fails closed (not loopback). ``localhost.evil.com`` style
    suffixes never match.
    """
    normalized = ((host or "").strip().lower().rstrip("."))
    if not normalized:
        return False
    try:
        import ipaddress as _ip

        return _ip.ip_address(normalized).is_loopback
    except ValueError:
        pass
    if normalized != "localhost":
        return False
    try:
        import socket as _socket

        infos = _socket.getaddrinfo(
            "localhost", None, family=_socket.AF_UNSPEC,
            type=_socket.SOCK_STREAM)
    except Exception:
        return False
    if not infos:
        return False
    try:
        import ipaddress as _ip2

        addrs = []
        for info in infos:
            sockaddr = info[4] if len(info) > 4 else ()
            if not sockaddr:
                continue
            addrs.append(str(sockaddr[0]))
        if not addrs:
            return False
        return all(
            _ip2.ip_address(a).is_loopback for a in addrs)
    except Exception:
        return False


def _loopback_plaintext_permitted(
    host: str, *, pinned: Any = None,
) -> bool:
    """Explicit, well-defined loopback-plaintext policy (P1-04 item 3).

    Cleartext to a strict HTTPS-only adapter is permitted only when the
    operator explicitly pins ``FI_GW_ALLOW_LOOPBACK_HTTP=1`` AND the
    destination is provably loopback (see :func:`_is_loopback_host`).
    Anything else refuses pre-dispatch with zero upstream contact.

    The opt-in is generation/request-pinned: an explicitly passed
    ``pinned`` snapshot (or the context-pinned snapshot installed per
    request) wins over a live environment read, so unrelated
    environment changes cannot silently alter permissions for
    in-flight requests. The live environment remains the fallback so
    existing per-case tests without a pin keep working.
    """
    snapshot = pinned
    if snapshot is None:
        snapshot = pinned_transport_policy()
    if snapshot is not None:
        try:
            allowed = bool(
                getattr(snapshot, "allow_loopback_plaintext", False))
        except Exception:
            allowed = False
        if not allowed:
            return False
    else:
        if gateway_env("ALLOW_LOOPBACK_HTTP", "0") != "1":
            return False
    return _is_loopback_host(host or "")


def _insecure_upstream_auth_permitted(*, pinned: Any = None) -> bool:
    """Whether credential-bearing plaintext is explicitly opted in."""
    snapshot = pinned if pinned is not None else pinned_transport_policy()
    if snapshot is not None:
        try:
            return bool(
                getattr(snapshot, "allow_insecure_upstream_auth", False))
        except Exception:
            return False
    try:
        return gateway_env("ALLOW_INSECURE_UPSTREAM_AUTH", "0") == "1"
    except Exception:
        return False
