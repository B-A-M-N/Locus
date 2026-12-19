"""Loopback-only dashboard to gateway transport and response validation."""
from __future__ import annotations

import ipaddress
import json
import socket
import urllib.request
from typing import Tuple
from urllib.error import HTTPError, URLError
from urllib.parse import urlsplit
from urllib.request import Request

#: The gateway status payload is the largest response the dashboard reads.
#: It carries the per-environment view for every installed route, so its
#: size grows with the route count. The cap exists to bound a local
#: response, not to reject a legitimate one: the gateway bounds the
#: per-route view, and this limit leaves room for that growth.
_MAX_GATEWAY_BODY = 4 * 65536


def _loopback_url(value: str) -> str:
    parsed = urlsplit(value)
    if parsed.scheme != "http" or not parsed.hostname or parsed.username or parsed.password:
        raise ValueError("gateway URL must be an unauthenticated local HTTP URL")
    if parsed.path not in ("", "/") or parsed.query or parsed.fragment:
        raise ValueError("gateway URL must contain only the local origin")
    host = parsed.hostname.lower()
    try:
        is_loopback = ipaddress.ip_address(host).is_loopback
    except ValueError:
        if host == "localhost":
            try:
                infos = socket.getaddrinfo("localhost", None, proto=socket.IPPROTO_TCP)
                is_loopback = bool(infos) and all(
                    ipaddress.ip_address(info[4][0]).is_loopback for info in infos
                )
            except (socket.gaierror, ValueError):
                is_loopback = False
        else:
            is_loopback = False
    if not is_loopback:
        raise ValueError("dashboard may connect only to a loopback gateway")
    return "http://%s:%d" % ("[" + host + "]" if ":" in host else host,
                              parsed.port or 18769)


def _proxy_error(code: str, message: str):
    """A typed local API failure; never return a truncated upstream body."""
    body = json.dumps({
        "error": {"code": code, "message": message, "status": 502},
    }, separators=(",", ":")).encode("utf-8")
    return 502, body


def _validated_json_response(status: int, body: bytes):
    """Bound and validate one gateway API response before forwarding it."""
    if len(body) > _MAX_GATEWAY_BODY:
        return _proxy_error(
            "gateway_response_too_large",
            "Gateway response exceeds the dashboard API size limit.",
        )
    try:
        payload = json.loads(body)
    except (UnicodeDecodeError, ValueError, TypeError):
        return _proxy_error(
            "gateway_invalid_response",
            "Gateway returned an invalid JSON response.",
        )
    if not isinstance(payload, dict):
        return _proxy_error(
            "gateway_invalid_response",
            "Gateway returned an invalid JSON response.",
        )
    return status, body


class DashboardNoRedirectHandler(urllib.request.HTTPRedirectHandler):
    """Refuse HTTP redirects entirely; credentials must never follow a redirect."""

    def redirect_request(self, req, fp, code, msg, hdrs, newurl):  # noqa: D401
        return None


class DashboardGatewayClient:
    """Dedicated outbound HTTP transport for dashboard -> gateway communication.

    Guarantees:
    - Explicit proxy-free opener: ignores HTTP_PROXY, HTTPS_PROXY, etc.
    - Zero redirect following: any 3xx response from the gateway or an interposed
      destination refuses to issue a second request.
    - Fixed loopback origin revalidation on every call.
    - Status credential is sent ONLY to the validated loopback authority.
    - Response size and deadline bounds enforced centrally.
    """

    def __init__(self, gateway_url: str, status_key: str = "") -> None:
        self._gateway_url = _loopback_url(gateway_url)
        self._status_key = (status_key or "").strip()
        self._opener = urllib.request.build_opener(
            urllib.request.ProxyHandler({}),
            DashboardNoRedirectHandler(),
        )

    @property
    def gateway_url(self) -> str:
        return self._gateway_url

    @property
    def status_key(self) -> str:
        return self._status_key

    def _validate_target_url(self, path: str) -> str:
        origin = _loopback_url(self._gateway_url)
        if not path.startswith("/"):
            path = "/" + path
        target_url = origin + path
        parsed = urlsplit(target_url)
        parsed_origin = urlsplit(origin)
        if (parsed.scheme != parsed_origin.scheme
                or parsed.netloc != parsed_origin.netloc
                or parsed.username or parsed.password):
            raise ValueError("Target URL violates gateway loopback authority")
        return target_url

    def get_json(self, path: str, timeout: float = 4.0) -> Tuple[int, dict]:
        """Request a JSON resource from the gateway."""
        url = self._validate_target_url(path)
        headers = {"Accept": "application/json"}
        if self._status_key:
            headers["X-Locus-Gateway-Status-Key"] = self._status_key
        req = Request(url, headers=headers, method="GET")
        try:
            with self._opener.open(req, timeout=timeout) as response:
                raw = response.read(_MAX_GATEWAY_BODY + 1)
                if len(raw) > _MAX_GATEWAY_BODY:
                    return 502, {}
                payload = json.loads(raw)
                return response.status, payload if isinstance(payload, dict) else {}
        except HTTPError as exc:
            try:
                raw = exc.read(_MAX_GATEWAY_BODY + 1)
                payload = json.loads(raw)
            except (ValueError, TypeError, OSError):
                payload = {}
            return exc.code, payload if isinstance(payload, dict) else {}
        except (URLError, TimeoutError, OSError, ValueError):
            return 0, {}

    def get_text(self, path: str, timeout: float = 3.0, max_bytes: int = 4096) -> Tuple[int, str]:
        """Request a plain-text resource from the gateway."""
        url = self._validate_target_url(path)
        headers = {"Accept": "text/plain"}
        if self._status_key:
            headers["X-Locus-Gateway-Status-Key"] = self._status_key
        req = Request(url, headers=headers, method="GET")
        try:
            with self._opener.open(req, timeout=timeout) as response:
                body = response.read(max_bytes + 1)
                if len(body) > max_bytes:
                    return 502, ""
                return response.status, body.decode("utf-8", "replace")
        except HTTPError as exc:
            try:
                body = exc.read(max_bytes + 1).decode("utf-8", "replace")
            except OSError:
                body = ""
            return exc.code, body
        except (URLError, TimeoutError, OSError, ValueError):
            return 0, ""

    def proxy_json(self, method: str, path: str, body: bytes = b"", timeout: float = 8.0) -> Tuple[int, bytes]:
        """Proxy a JSON API request (with path and header fallback) to the gateway."""
        legacy_path = path.replace("/__locus_gateway_", "/__fi_gateway_", 1)
        paths = (path, legacy_path) if legacy_path != path else (path,)
        status_headers = ["X-Locus-Gateway-Status-Key"]
        if self._status_key:
            status_headers.append("X-FI-Gateway-Status-Key")
        last_response = None
        for target in paths:
            target_url = self._validate_target_url(target)
            for status_header in status_headers:
                headers = {"Accept": "application/json"}
                if self._status_key:
                    headers[status_header] = self._status_key
                if body:
                    headers["Content-Type"] = "application/json"
                req = Request(target_url, data=body or None, headers=headers, method=method)
                try:
                    with self._opener.open(req, timeout=timeout) as response:
                        return _validated_json_response(
                            response.status, response.read(_MAX_GATEWAY_BODY + 1))
                except HTTPError as exc:
                    raw = exc.read(_MAX_GATEWAY_BODY + 1)
                    last_response = _validated_json_response(exc.code, raw)
                    if exc.code in (401, 404):
                        continue
                    return last_response
                except (URLError, TimeoutError, OSError):
                    return _proxy_error(
                        "gateway_unreachable",
                        "The gateway could not be reached.",
                    )
        return last_response or _proxy_error(
            "gateway_unreachable", "The gateway could not be reached.")

    def proxy_text(self, path: str, timeout: float = 4.0, max_bytes: int = 4096) -> Tuple[int, str]:
        """Proxy a text probe request to the gateway."""
        legacy_path = path.replace("/__locus_gateway_", "/__fi_gateway_", 1)
        paths = (path, legacy_path) if legacy_path != path else (path,)
        for target in paths:
            target_url = self._validate_target_url(target)
            headers = {"Accept": "text/plain"}
            if self._status_key:
                headers["X-Locus-Gateway-Status-Key"] = self._status_key
            try:
                with self._opener.open(Request(target_url, headers=headers), timeout=timeout) as response:
                    body = response.read(max_bytes + 1)
                    if len(body) > max_bytes:
                        return 502, "probe response exceeds limit"
                    return response.status, body.decode("utf-8", "replace")
            except HTTPError as exc:
                body = exc.read(max_bytes + 1).decode("utf-8", "replace")
                if exc.code != 404 or target == legacy_path:
                    return exc.code, body
            except (URLError, TimeoutError, OSError):
                return 0, ""
        return 404, ""
