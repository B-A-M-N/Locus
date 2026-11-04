"""Local Locus operations dashboard with a small authenticated API proxy."""
from __future__ import annotations

import argparse
import hashlib
import ipaddress
import json
import os
import re
import socket
import ssl
import stat
import sys
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from http.cookies import SimpleCookie
from typing import Optional
from urllib.error import HTTPError, URLError
from urllib.parse import parse_qs, urlsplit
from urllib.request import Request, urlopen

from gateway.environment import normalize_gateway_environment
from gateway.environment import gateway_env

normalize_gateway_environment()

_MAX_BODY = 65536
#: The gateway status payload is the largest response the dashboard reads.
#: It carries the per-environment view for every installed route, so its
#: size grows with the route count. The cap exists to bound a local
#: response, not to reject a legitimate one: the gateway bounds the
#: per-route view, and this limit leaves room for that growth.
_MAX_GATEWAY_BODY = 4 * _MAX_BODY
_RELOADABLE_SETTINGS = {
    "max_concurrent_per_client",
    "max_concurrent_per_credential",
    "max_concurrent_per_model", "model_max_concurrent",
    "max_queue_wait_seconds", "circuit_breaker_threshold",
    "max_retries_small", "max_retries_medium",
    "max_retries_large", "max_retries_very_large", "provider_limits",
    "client_permissions", "client_quotas", "priority_clients",
    "environment_providers", "routing_policy", "declared_models",
    "declared_providers", "declared_accounts",
    # Batch inference policy (generation-checked like every other setting).
    "batch_enabled", "batch_execution_mode",
    "batch_max_job_size", "batch_max_active_jobs",
    "batch_scheduling_priority", "batch_budget_usd",
    "batch_retention_seconds",
    "batch_client_permissions", "batch_provider_permissions",
}
_SESSION_COOKIE = "locus_dashboard_session"
_DASHBOARD_FONTS = frozenset({
    "IBMPlexSans-Regular.woff2", "IBMPlexSans-Medium.woff2",
    "IBMPlexSans-SemiBold.woff2", "IBMPlexSans-Bold.woff2",
    "IBMPlexMono-Regular.woff2", "IBMPlexMono-Medium.woff2",
    "IBMPlexMono-SemiBold.woff2",
})


def _unique_json_object(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate JSON property")
        result[key] = value
    return result


def _valid_provider_limits(value) -> bool:
    if not isinstance(value, dict) or len(value) > 64:
        return False
    for name, limit in value.items():
        if (not isinstance(name, str)
                or not name
                or len(name) > 96
                or not all(ch in "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_.-"
                           for ch in name)
                or isinstance(limit, bool)
                or not isinstance(limit, int)
                or not 0 <= limit <= 512):
            return False
    return True


def _attach_managed_credentials(provider_rows, credential_payload):
    """Join safe managed-key metadata to the same provider/account rows."""
    credentials = (credential_payload.get("credentials")
                   if isinstance(credential_payload, dict) else None)
    if not isinstance(credentials, list):
        return
    grouped = {}
    for credential in credentials[:512]:
        if not isinstance(credential, dict):
            continue
        provider = credential.get("provider")
        account = credential.get("account")
        if not isinstance(provider, str) or not isinstance(account, str):
            continue
        fingerprint = credential.get("fingerprint")
        version = credential.get("version")
        status = credential.get("status")
        inflight = credential.get("inflight")
        safe = {
            "fingerprint": (fingerprint.lower()
                            if isinstance(fingerprint, str) and
                            re.fullmatch(r"[0-9a-f]{12,64}", fingerprint.lower())
                            else None),
            "version": version if isinstance(version, (str, int)) else None,
            "status": status if status in {
                "active", "staged", "retired", "revoked", "pending",
                "rotation_pending", "unknown"} else "unknown",
            "in_flight": inflight if isinstance(inflight, int) and not isinstance(inflight, bool) and inflight >= 0 else None,
        }
        grouped.setdefault((provider[:96], account[:96]), []).append(safe)
    if not isinstance(provider_rows, list):
        return
    for row in provider_rows:
        if not isinstance(row, dict):
            continue
        identity = (row.get("provider"), row.get("account"))
        row["managed_credentials"] = list(grouped.get(identity, ()))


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
        is_loopback = host == "localhost"
    if not is_loopback:
        raise ValueError("dashboard may connect only to a loopback gateway")
    return "http://%s:%d" % ("[" + host + "]" if ":" in host else host,
                              parsed.port or 18769)


def _loopback_bind(value: str) -> bool:
    if value.lower() == "localhost":
        return True
    try:
        return ipaddress.ip_address(value).is_loopback
    except ValueError:
        return False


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


def _local_status_key() -> str:
    """Resolve the dashboard credential without sharing the client key."""
    configured = (gateway_env("STATUS_API_KEY", "") or "").strip()
    if configured:
        return configured
    home = Path.home()
    for path in (home / ".local" / "state" / "locus" / "status_secret",
                 home / ".fi-gateway" / "status_secret"):
        try:
            if path.is_symlink() or stat.S_IMODE(path.stat().st_mode) & 0o077:
                continue
            value = path.read_text(encoding="utf-8").strip()
            if value:
                return value
        except OSError:
            continue
    return ""


def make_handler(gateway_url: str, status_key: str, page: bytes,
                 dev_page_path: Optional[str] = None, *,
                 telemetry=None, asset_dir: Optional[str] = None,
                 admin_store=None, live_publisher=None):
    from gateway.dashboard_auth import (
        AdminAccountStore, LoginLimiter, SessionStore,
    )
    admin_store = admin_store or AdminAccountStore()
    sessions = SessionStore()
    login_limiter = LoginLimiter()

    def _valid_session(headers) -> bool:
        try:
            cookies = SimpleCookie()
            cookies.load(headers.get("Cookie", ""))
            morsel = cookies.get(_SESSION_COOKIE)
            token = morsel.value if morsel else ""
            revision = admin_store.current_revision()
            return sessions.validate(token, revision)
        except (OSError, TypeError, ValueError):
            return False

    def _session_actor(headers) -> str:
        try:
            cookies = SimpleCookie()
            cookies.load(headers.get("Cookie", ""))
            morsel = cookies.get(_SESSION_COOKIE)
            token = morsel.value if morsel else ""
            revision = admin_store.current_revision()
            return sessions.actor(token, revision)
        except (OSError, TypeError, ValueError):
            return ""

    def _audit(action: str, *, actor: str = "anonymous",
               outcome: str = "success", target: str = "") -> None:
        try:
            admin_store.record_audit(
                action, actor=actor, outcome=outcome, target=target)
        except Exception as exc:
            # Audit storage failures must not expose details or credentials to
            # an HTTP response. Report only the exception type; event fields
            # and request data are never printed.
            try:
                print("[locus-dashboard] security audit write failed (%s)" %
                      type(exc).__name__, file=sys.stderr)
            except Exception:
                pass
            return

    def select_telemetry_source(status):
        nonlocal telemetry
        from gateway.dashboard_data import DashboardData
        from gateway.dashboard_index import (
            SQLiteTelemetryIndex, default_index_path,
        )

        source = status.get("request_log_source") if isinstance(status, dict) else None
        if not isinstance(source, dict) or not source.get("configured"):
            if telemetry is not None:
                # Older deployed gateways do not report their log source.
                # Preserve the explicitly selected dashboard source, while
                # reporting provenance as unknown instead of claiming a
                # mismatch. A usable source from status below is authoritative.
                telemetry.index.gateway_source_match = None
            return False
        path = source.get("path")
        if not isinstance(path, str) or not os.path.isabs(path):
            if telemetry is not None:
                telemetry.index.gateway_source_match = None
            return False
        path = os.path.abspath(os.path.expanduser(path))
        if telemetry is None:
            return False
        if os.path.abspath(telemetry.index.log_path) != path:
            import hashlib
            source_ref = hashlib.sha256(path.encode("utf-8")).hexdigest()[:16]
            telemetry = DashboardData(SQLiteTelemetryIndex(
                log_path=path,
                database_path=default_index_path() + "." + source_ref,
            ))
        telemetry.index.gateway_source_match = True
        return True

    def live_snapshot():
        """One read-only gateway + indexed-history snapshot shared by SSE clients."""
        nonlocal telemetry
        from gateway.dashboard_data import DashboardData

        def gateway_json(path):
            headers = {"Accept": "application/json"}
            if status_key:
                headers["X-Locus-Gateway-Status-Key"] = status_key
            request = Request(gateway_url + path, headers=headers)
            try:
                with urlopen(request, timeout=4) as response:
                    raw = response.read(_MAX_GATEWAY_BODY + 1)
                    if len(raw) > _MAX_GATEWAY_BODY:
                        return 502, {}
                    payload = json.loads(raw)
                    return response.status, payload if isinstance(payload, dict) else {}
            except HTTPError as exc:
                try:
                    payload = json.loads(exc.read(_MAX_GATEWAY_BODY + 1))
                except (ValueError, TypeError):
                    payload = {}
                return exc.code, payload if isinstance(payload, dict) else {}
            except (URLError, TimeoutError, OSError, ValueError):
                return 0, {}

        status_code, status = gateway_json("/__locus_gateway_status")
        live_code, live_body = 0, ""
        try:
            headers = {"Accept": "text/plain"}
            if status_key:
                headers["X-Locus-Gateway-Status-Key"] = status_key
            with urlopen(Request(gateway_url + "/__locus_gateway_liveness",
                                headers=headers), timeout=3) as response:
                live_code = response.status
                live_body = response.read(4097).decode("utf-8", "replace")
                if len(live_body) > 4096:
                    live_code, live_body = 502, ""
        except (HTTPError, URLError, TimeoutError, OSError):
            pass
        ready_code, readiness = gateway_json("/__locus_gateway_readiness")
        select_telemetry_source(status)
        batches = {"available": False}
        batch_code, batch_payload = gateway_json(
            "/__locus_gateway_batches?limit=50")
        if batch_code == 200:
            jobs = batch_payload.get("jobs")
            jobs = jobs if isinstance(jobs, list) else []
            states = {}
            for job in jobs:
                if isinstance(job, dict):
                    state = job.get("state")
                    if isinstance(state, str) and len(state) <= 32:
                        states[state] = states.get(state, 0) + 1
            batches = {
                "available": True,
                "enabled": batch_payload.get("enabled"),
                "reported_job_count": (batch_payload.get("count")
                                        if isinstance(batch_payload.get("count"), int)
                                        and not isinstance(batch_payload.get("count"), bool)
                                        and batch_payload.get("count") >= 0 else None),
                "listed_jobs": len(jobs),
                "has_more": bool(batch_payload.get("has_more")),
                "states": states,
            }
        if telemetry is None:
            return {
                "schema_version": 1, "generated_at": __import__("time").time(),
                "dashboard_connected": True, "gateway_connected": status_code == 200,
                "telemetry_current": False,
                "error": "telemetry_unavailable", "batches": batches,
            }
        snapshot = telemetry.live_snapshot(
            gateway_status=status, liveness_status=live_code,
            liveness_body=live_body, readiness_status=ready_code,
            readiness=readiness, status_connected=status_code == 200,
            batches=batches)
        credential_code, credential_payload = gateway_json(
            "/__locus_gateway_credentials")
        if credential_code == 200:
            _attach_managed_credentials(
                snapshot.get("live_capacity", {}).get("providers"),
                credential_payload)
        return snapshot

    if live_publisher is None:
        from gateway.dashboard_live import DashboardLivePublisher
        live_publisher = DashboardLivePublisher(live_snapshot)

    class DashboardHandler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"
        server_version = "LocusDashboard/1"

        def _valid_host(self) -> bool:
            try:
                host = urlsplit("//" + self.headers.get("Host", "")).hostname
                port = urlsplit("//" + self.headers.get("Host", "")).port
                if not host or port != self.server.server_port:
                    return False
                try:
                    return ipaddress.ip_address(host).is_loopback
                except ValueError:
                    return host.lower() == "localhost"
            except ValueError:
                return False

        def _same_origin(self) -> bool:
            """Require a browser Origin matching this exact local HTTP origin."""
            origin = self.headers.get("Origin", "")
            host_header = self.headers.get("Host", "")
            if not origin or not host_header:
                return False
            try:
                parsed_origin = urlsplit(origin)
                parsed_host = urlsplit("//" + host_header)
                origin_host = parsed_origin.hostname
                request_host = parsed_host.hostname
                origin_port = parsed_origin.port
                request_port = parsed_host.port
                return bool(
                    parsed_origin.scheme.lower() == "http"
                    and origin_host and request_host
                    and origin_host.lower() == request_host.lower()
                    and origin_port == self.server.server_port
                    and request_port == self.server.server_port
                    and not parsed_origin.username
                    and not parsed_origin.password
                    and parsed_origin.path == ""
                    and not parsed_origin.query
                    and not parsed_origin.fragment
                )
            except ValueError:
                return False

        def _json_content_type(self) -> bool:
            value = self.headers.get("Content-Type", "")
            media_type = value.split(";", 1)[0].strip().lower()
            return media_type == "application/json"

        def _send(self, status: int, payload: bytes, content_type: str):
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(payload)))
            self.send_header("Cache-Control", "no-store")
            self.send_header("X-Content-Type-Options", "nosniff")
            self.send_header("X-Frame-Options", "DENY")
            self.send_header("Referrer-Policy", "no-referrer")
            self.send_header("Content-Security-Policy",
                             "default-src 'self'; style-src 'self'; "
                             "script-src 'self'; connect-src 'self'; "
                             "img-src 'self' data:; base-uri 'none'; frame-ancestors 'none'")
            self.send_header("Connection", "close")
            self.end_headers()
            self.wfile.write(payload)

        def _proxy(self, method: str, path: str, body: bytes = b""):
            legacy_path = path.replace("/__locus_gateway_", "/__fi_gateway_", 1)
            paths = (path, legacy_path) if legacy_path != path else (path,)
            status_headers = ["X-Locus-Gateway-Status-Key"]
            if status_key:
                status_headers.append("X-FI-Gateway-Status-Key")
            last_response = None
            for target in paths:
                for status_header in status_headers:
                    headers = {"Accept": "application/json"}
                    if status_key:
                        headers[status_header] = status_key
                    if body:
                        headers["Content-Type"] = "application/json"
                    req = Request(gateway_url + target, data=body or None,
                                  headers=headers, method=method)
                    try:
                        with urlopen(req, timeout=8) as response:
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

        def _proxy_text(self, path: str):
            legacy_path = path.replace("/__locus_gateway_", "/__fi_gateway_", 1)
            paths = (path, legacy_path) if legacy_path != path else (path,)
            for target in paths:
                headers = {"Accept": "text/plain"}
                if status_key:
                    headers["X-Locus-Gateway-Status-Key"] = status_key
                try:
                    with urlopen(Request(gateway_url + target, headers=headers), timeout=4) as response:
                        body = response.read(4097)
                        if len(body) > 4096:
                            return 502, "probe response exceeds limit"
                        return response.status, body.decode("utf-8", "replace")
                except HTTPError as exc:
                    body = exc.read(4096).decode("utf-8", "replace")
                    if exc.code != 404 or target == legacy_path:
                        return exc.code, body
                except (URLError, TimeoutError, OSError):
                    return 0, ""
            return 404, ""

        def _local_json(self, status: int, payload):
            try:
                body = json.dumps(payload, separators=(",", ":"),
                                  ensure_ascii=True).encode("utf-8")
            except (TypeError, ValueError):
                status, body = _proxy_error("dashboard_serialization_failed",
                                            "Dashboard data could not be serialized.")
            if len(body) > _MAX_BODY:
                status, body = 500, json.dumps({
                    "error": {"code": "dashboard_response_too_large",
                              "message": "Dashboard response exceeds its size limit.",
                              "status": 500}}, separators=(",", ":")).encode()
            self._send(status, body, "application/json; charset=utf-8")

        def _send_local_json(self, status: int, payload, headers=None):
            try:
                body = json.dumps(payload, separators=(",", ":"),
                                  ensure_ascii=True).encode("utf-8")
            except (TypeError, ValueError):
                status, body = _proxy_error(
                    "dashboard_serialization_failed",
                    "Dashboard response could not be serialized.")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            self.send_header("X-Content-Type-Options", "nosniff")
            self.send_header("X-Frame-Options", "DENY")
            self.send_header("Referrer-Policy", "no-referrer")
            self.send_header("Content-Security-Policy",
                             "default-src 'self'; style-src 'self'; "
                             "script-src 'self'; connect-src 'self'; "
                             "img-src 'self' data:; base-uri 'none'; frame-ancestors 'none'")
            self.send_header("Connection", "close")
            for name, value in (headers or {}).items():
                self.send_header(name, value)
            self.end_headers()
            self.wfile.write(body)

        def _auth_error(self):
            self._send_local_json(401, {
                "error": {"code": "dashboard_auth_required",
                          "message": "Sign in to the local Locus dashboard.",
                          "status": 401}})

        def _login(self):
            if not self._same_origin():
                _audit("authorization_failure", outcome="failure",
                       target="login_origin")
                self._send_local_json(403, {"error": {"code": "same_origin_required",
                    "message": "Dashboard sign-in requires a same-origin request.", "status": 403}})
                return
            if not self._json_content_type():
                _audit("authorization_failure", outcome="failure",
                       target="login_content_type")
                self._send_local_json(415, {"error": {"code": "application_json_required",
                    "message": "Dashboard sign-in requires application/json.", "status": 415}})
                return
            try:
                length = int(self.headers.get("Content-Length", "-1"))
                if length < 0 or length > 4096:
                    raise ValueError
                data = json.loads(self.rfile.read(length),
                                  object_pairs_hook=_unique_json_object)
                username = data.get("username") if isinstance(data, dict) else None
                password = data.get("password") if isinstance(data, dict) else None
                if (set(data) != {"username", "password"}
                        or not isinstance(username, str) or len(username) > 64
                        or not isinstance(password, str) or len(password) > 1024):
                    raise ValueError
            except (ValueError, TypeError, json.JSONDecodeError):
                _audit("login_failure", outcome="failure")
                self._send_local_json(400, {"error": {"code": "invalid_login",
                    "message": "Username or password was not accepted.", "status": 400}})
                return
            peer = str(getattr(self, "client_address", ("unknown",))[0])
            limiter_key = peer + ":" + username.strip().casefold()
            peer_key = peer + ":*"
            wait = max(login_limiter.blocked_for(limiter_key),
                       login_limiter.blocked_for(peer_key))
            if wait > 0:
                _audit("login_failure", outcome="failure", target="throttled")
                self._send_local_json(429, {"error": {"code": "invalid_login",
                    "message": "Username or password was not accepted.",
                    "status": 429}},
                    {"Retry-After": str(max(1, int(wait + 0.999)))})
                return
            try:
                accepted, revision = admin_store.authenticate(username, password)
            except Exception:
                accepted, revision = False, ""
            if not accepted:
                login_limiter.failure(limiter_key)
                login_limiter.failure(peer_key)
                _audit("login_failure", outcome="failure")
                self._send_local_json(401, {"error": {"code": "invalid_login",
                    "message": "Username or password was not accepted.", "status": 401}})
                return
            login_limiter.success(limiter_key)
            login_limiter.success(peer_key)
            token = sessions.create(revision, username.strip())
            _audit("login_success", actor=username.strip())
            secure = isinstance(self.connection, ssl.SSLSocket)
            max_age = 8 * 60 * 60
            cookie = (f"{_SESSION_COOKIE}={token}; Path=/; HttpOnly; "
                      f"SameSite=Strict; Max-Age={max_age}"
                      + ("; Secure" if secure else ""))
            self._send_local_json(200, {"authenticated": True},
                                  {"Set-Cookie": cookie})

        def _logout(self):
            if not self._same_origin():
                _audit("authorization_failure", actor=_session_actor(self.headers),
                       outcome="failure", target="logout_origin")
                self._send_local_json(403, {"error": {"code": "same_origin_required",
                    "message": "Sign-out requires a same-origin request.", "status": 403}})
                return
            actor = _session_actor(self.headers)
            try:
                cookies = SimpleCookie()
                cookies.load(self.headers.get("Cookie", ""))
                morsel = cookies.get(_SESSION_COOKIE)
                token = morsel.value if morsel else ""
                sessions.revoke(token)
            except (TypeError, ValueError):
                pass
            _audit("logout", actor=actor or "anonymous")
            self._send_local_json(200, {"authenticated": False}, {
                "Set-Cookie": f"{_SESSION_COOKIE}=; Path=/; HttpOnly; SameSite=Strict; Max-Age=0" +
                ("; Secure" if isinstance(self.connection, ssl.SSLSocket) else "")})

        def _require_dashboard_auth(self, path: str) -> bool:
            if path in ("/api/auth", "/api/login", "/api/dev-version"):
                return True
            if not path.startswith("/api/"):
                return True
            if _valid_session(self.headers):
                return True
            self._auth_error()
            return False

        def _query(self, allowed):
            parsed = urlsplit(self.path)
            query = parsed.query
            # An empty query string is a valid empty parameter set (a request
            # with no '?query' at all) on every supported interpreter. The
            # stdlib's parse_qs only became strict about it in Python >= 3.11;
            # on 3.9/3.10, strict_parsing raises ValueError("bad query field:
            # ''") for an empty query, turning every query-less dashboard
            # request into an HTTP 400. Handle the empty case explicitly so
            # parsing is version-independent, while still delegating all
            # non-empty queries to parse_qs unchanged (so strict_parsing,
            # max_num_fields, and the allowlist/repeated checks below keep
            # their existing meaning on every interpreter).
            values = ({} if not query else parse_qs(
                query, keep_blank_values=True, max_num_fields=16,
                strict_parsing=True))
            if set(values) - set(allowed) or any(len(v) != 1 for v in values.values()):
                raise ValueError("unsupported or repeated query parameter")
            return {key: items[0] for key, items in values.items()}

        def _gateway_snapshot(self):
            status_code, status_body = self._proxy("GET", "/__locus_gateway_status")
            try:
                status = json.loads(status_body) if status_code == 200 else {}
            except (ValueError, TypeError):
                status = {}
            live_status, live_body = self._proxy_text("/__locus_gateway_liveness")
            ready_status, ready_body = self._proxy("GET", "/__locus_gateway_readiness")
            try:
                readiness = json.loads(ready_body) if ready_status in (200, 503) else {}
            except (ValueError, TypeError):
                readiness = {}
            return status, status_code == 200, live_status, live_body, ready_status, readiness

        def _gateway_status_only(self):
            status_code, status_body = self._proxy("GET", "/__locus_gateway_status")
            try:
                status = json.loads(status_body) if status_code == 200 else {}
            except (ValueError, TypeError):
                status = {}
            return status, status_code == 200

        def _telemetry_api(self, path):
            if telemetry is None:
                self._local_json(503, {"error": {"code": "telemetry_unavailable",
                                                   "message": "Dashboard telemetry index is not configured.",
                                                   "status": 503}})
                return
            try:
                query = self._query({"window", "provider", "model", "outcome",
                                     "source_ip", "caller", "limit", "cursor"})
                window = query.get("window", "15m")
                provider = query.get("provider", "")
                model = query.get("model", "")
                if path in ("/api/overview", "/api/providers"):
                    status, connected, live_code, live_body, ready_code, ready = self._gateway_snapshot()
                else:
                    status, connected = self._gateway_status_only()
                    live_code, live_body, ready_code, ready = 0, "", 0, {}
                select_telemetry_source(status)
                if telemetry is None:
                    raise OSError("dashboard telemetry source unavailable")
                if path == "/api/overview":
                    result = telemetry.overview(window=window, gateway_status=status,
                        liveness_status=live_code, liveness_body=live_body,
                        readiness_status=ready_code, readiness=ready,
                        status_connected=connected)
                elif path == "/api/timeseries":
                    result = telemetry.timeseries(window=window, provider=provider, model=model)
                elif path == "/api/requests":
                    result = telemetry.requests(window=window, provider=provider,
                        model=model, outcome=query.get("outcome", ""),
                        source_ip=query.get("source_ip", ""),
                        caller=query.get("caller", ""),
                        limit=query.get("limit", 50), cursor=query.get("cursor", ""))
                elif path == "/api/muse-activity":
                    result = telemetry.muse_activity(window=window)
                elif path.startswith("/api/requests/"):
                    request_id = path[len("/api/requests/"):]
                    result = telemetry.request_detail(request_id)
                elif path == "/api/providers":
                    if ready_code not in (200, 503):
                        ready = {"status": "unknown"}
                    result = telemetry.providers(window=window, provider=provider,
                        model=model, readiness=ready, gateway_status=status)
                    credential_status, credential_body = self._proxy(
                        "GET", "/__locus_gateway_credentials")
                    if credential_status == 200:
                        try:
                            _attach_managed_credentials(
                                result.get("providers"),
                                json.loads(credential_body))
                        except (TypeError, ValueError):
                            pass
                elif path == "/api/cache":
                    result = telemetry.cache(window=window, provider=provider, model=model)
                elif path == "/api/diagnostics":
                    result = telemetry.diagnostics(window=window, provider=provider, model=model)
                else:
                    self._send(404, b"Not found", "text/plain; charset=utf-8")
                    return
                self._local_json(200, result)
            except KeyError:
                self._local_json(404, {"error": {"code": "request_not_found",
                                                    "message": "Request not found.",
                                                    "status": 404}})
            except (ValueError, OverflowError) as exc:
                self._local_json(400, {"error": {"code": "invalid_query",
                                                    "message": str(exc), "status": 400}})
            except (OSError, TimeoutError):
                self._local_json(503, {"error": {"code": "telemetry_unavailable",
                                                   "message": "Dashboard telemetry is temporarily unavailable.",
                                                   "status": 503}})

        def do_GET(self):
            if not self._valid_host():
                self._send(400, b"Invalid Host", "text/plain; charset=utf-8")
                return
            path = urlsplit(self.path).path
            if not self._require_dashboard_auth(path):
                _audit("authorization_failure", outcome="failure",
                       target=path[:96])
                return
            if self.path == "/":
                document = page
                if dev_page_path:
                    try:
                        document = Path(dev_page_path).read_bytes()
                        document = document.replace(
                            b'<html lang="en">',
                            b'<html lang="en" data-dev-reload="1">', 1)
                    except OSError:
                        self._send(500, b"Dashboard source is unavailable",
                                   "text/plain; charset=utf-8")
                        return
                self._send(200, document, "text/html; charset=utf-8")
            elif self.path in ("/static/dashboard.css", "/static/dashboard.js"):
                if not asset_dir:
                    self._send(404, b"Not found", "text/plain; charset=utf-8")
                    return
                filename = "dashboard.css" if self.path.endswith(".css") else "dashboard.js"
                try:
                    asset = (Path(asset_dir) / filename).read_bytes()
                    content_type = "text/css; charset=utf-8" if filename.endswith(".css") else "text/javascript; charset=utf-8"
                    self._send(200, asset, content_type)
                except OSError:
                    self._send(404, b"Not found", "text/plain; charset=utf-8")
            elif path.startswith("/static/fonts/"):
                filename = path.rsplit("/", 1)[-1]
                if not asset_dir or filename not in _DASHBOARD_FONTS:
                    self._send(404, b"Not found", "text/plain; charset=utf-8")
                    return
                try:
                    asset = (Path(asset_dir) / "dashboard_fonts" / filename).read_bytes()
                    self._send(200, asset, "font/woff2")
                except OSError:
                    self._send(404, b"Not found", "text/plain; charset=utf-8")
            elif self.path == "/api/dev-version" and dev_page_path:
                try:
                    stat = os.stat(dev_page_path)
                    version = "%s:%s" % (stat.st_mtime_ns, stat.st_size)
                except OSError:
                    version = "unavailable"
                self._send(200, version.encode(), "text/plain; charset=utf-8")
            elif path == "/api/auth":
                self._send_local_json(200, {"authenticated": _valid_session(self.headers)})
            elif path == "/api/live":
                # Serve the shared publisher's fresh snapshot; only a
                # stale/missing snapshot triggers one coalesced refresh.
                # Per-request refresh_once() would re-query the gateway
                # and re-advance telemetry indexing for every fallback
                # poll during an SSE outage.
                self._send_local_json(200, live_publisher.latest_or_refresh())
            elif path == "/api/events":
                self._serve_live_events()
            elif path == "/api/status":
                status, body = self._proxy("GET", "/__locus_gateway_status")
                self._send(status, body, "application/json; charset=utf-8")
            elif path == "/api/policies":
                status, body = self._proxy("GET", "/__locus_gateway_status")
                if status == 200:
                    try:
                        payload = json.loads(body)
                        self._local_json(200, {"schema_version": 1,
                            "generation": payload.get("generation"),
                            "settings": payload.get("settings", {}),
                            "setting_mutability": payload.get("setting_mutability", {}),
                            "restart_required_settings": payload.get("restart_required_settings", []),
                            "routes": payload.get("route_environments", []),
                            "disabled_routes": payload.get("disabled_routes", {}),
                            "route_policies": payload.get("route_policies", {}),
                            "batch_policy": payload.get("batch_policy", {})})
                    except (TypeError, ValueError):
                        self._send(status, body, "application/json; charset=utf-8")
                else:
                    self._send(status, body, "application/json; charset=utf-8")
            elif path == "/api/settings":
                # The editable view of the active policy: the current
                # values plus how each one can be changed. The gateway
                # owns the classification so the interface cannot promise
                # a hot reload the gateway would reject.
                status, body = self._proxy("GET", "/__locus_gateway_status")
                if status == 200:
                    try:
                        from gateway.dashboard_data import _source_identity
                        payload = json.loads(body)
                        settings = payload.get("settings") or {}
                        mutability = payload.get("setting_mutability") or {}
                        self._local_json(200, {"schema_version": 1,
                            "generation": payload.get("generation"),
                            "settings": settings,
                            "setting_mutability": mutability,
                            "restart_required_settings": payload.get("restart_required_settings", []),
                            "source_identity": _source_identity(payload.get("deployment")),
                            "deployment": payload.get("deployment") or {}})
                    except (TypeError, ValueError):
                        self._send(status, body, "application/json; charset=utf-8")
                else:
                    self._send(status, body, "application/json; charset=utf-8")
            elif path == "/api/credentials":
                status, body = self._proxy("GET", "/__locus_gateway_credentials")
                if status in (200, 503):
                    try:
                        payload = json.loads(body)
                        payload["schema_version"] = 1
                        body = json.dumps(payload, separators=(",", ":")).encode()
                    except (TypeError, ValueError):
                        pass
                self._send(status, body, "application/json; charset=utf-8")
            elif path == "/api/client-keys":
                status, body = self._proxy("GET", "/__locus_gateway_client_keys")
                if status in (200, 503):
                    try:
                        payload = json.loads(body)
                        payload["schema_version"] = 1
                        body = json.dumps(payload, separators=(",", ":")).encode()
                    except (TypeError, ValueError):
                        pass
                self._send(status, body, "application/json; charset=utf-8")
            elif path == "/api/batches":
                query = urlsplit(self.path).query
                target = "/__locus_gateway_batches" + (("?" + query) if query else "")
                status, body = self._proxy("GET", target)
                self._send(status, body, "application/json; charset=utf-8")
            elif path.startswith("/api/batches/"):
                job_id = path[len("/api/batches/"):].rstrip("/")
                if not job_id or "/" in job_id:
                    self._send(404, b"Not found", "text/plain; charset=utf-8")
                    return
                status, body = self._proxy(
                    "GET", "/__locus_gateway_batches/" + job_id)
                self._send(status, body, "application/json; charset=utf-8")
            elif path.startswith("/api/"):
                self._telemetry_api(path)
            else:
                self._send(404, b"Not found", "text/plain; charset=utf-8")

        def _serve_live_events(self):
            if not live_publisher.subscribe():
                self._send_local_json(503, {
                    "error": {"code": "dashboard_live_capacity",
                              "message": "The live dashboard subscriber limit has been reached.",
                              "status": 503}})
                return
            try:
                raw_last = self.headers.get("Last-Event-ID", "")
                try:
                    last_epoch, raw_sequence = raw_last.split(":", 1)
                    last_sequence = int(raw_sequence)
                    if last_epoch != live_publisher.epoch:
                        last_sequence = 0
                    if last_sequence < 0 or last_sequence > 2**63 - 1:
                        raise ValueError
                except (TypeError, ValueError):
                    last_sequence = 0
                live_publisher.start()
                self.send_response(200)
                self.send_header("Content-Type", "text/event-stream; charset=utf-8")
                self.send_header("Cache-Control", "no-store")
                self.send_header("X-Accel-Buffering", "no")
                self.send_header("X-Content-Type-Options", "nosniff")
                self.send_header("Connection", "keep-alive")
                self.end_headers()
                self.wfile.write(b"retry: 2000\n\n")
                self.wfile.flush()
                sequence = last_sequence
                while True:
                    if not _valid_session(self.headers):
                        break
                    value = live_publisher.latest_after(sequence, timeout=12.0)
                    if value is None:
                        break
                    if not value:
                        self.wfile.write(b": heartbeat\n\n")
                        self.wfile.flush()
                        continue
                    sequence = int(value.get("sequence") or sequence)
                    event = json.dumps(value, separators=(",", ":"),
                                       ensure_ascii=True)
                    self.wfile.write(("id: %s:%d\nevent: snapshot\ndata: %s\n\n"
                                      % (live_publisher.epoch, sequence, event)).encode("utf-8"))
                    self.wfile.flush()
            except (BrokenPipeError, ConnectionResetError, OSError):
                pass
            finally:
                live_publisher.unsubscribe()

        def do_POST(self):
            if not self._valid_host():
                self._send(400, b"Invalid Host", "text/plain; charset=utf-8")
                return
            path = urlsplit(self.path).path
            if path == "/api/login":
                self._login()
                return
            if path == "/api/logout":
                if not self._require_dashboard_auth(path):
                    return
                self._logout()
                return
            if not self._require_dashboard_auth(path):
                _audit("authorization_failure", outcome="failure",
                       target=urlsplit(self.path).path[:96])
                return
            if path == "/api/batches":
                # Batch submission via the operator composer: same-origin,
                # application/json, bounded at the gateway's submission
                # ceiling, then proxied to the gateway control endpoint
                # under the status credential. Payloads are transient.
                if not self._same_origin():
                    self._send(403, json.dumps({
                        "error": {"code": "same_origin_required",
                                  "message": "Batch submission requires a same-origin request.",
                                  "status": 403}}).encode(),
                        "application/json; charset=utf-8")
                    return
                if not self._json_content_type():
                    self._send(415, json.dumps({
                        "error": {"code": "application_json_required",
                                  "message": "Batch submission requires application/json.",
                                  "status": 415}}).encode(),
                        "application/json; charset=utf-8")
                    return
                try:
                    length = int(self.headers.get("Content-Length", "-1"))
                    if length < 0 or length > 16 * 1024 * 1024:
                        raise ValueError("request body is not bounded")
                    raw = self.rfile.read(length) if length else b""
                    data = json.loads(raw, object_pairs_hook=_unique_json_object) if raw.strip() else {}
                    if not isinstance(data, dict):
                        raise ValueError("invalid batch submission request")
                    body = json.dumps(data, separators=(",", ":")).encode()
                except (ValueError, TypeError, json.JSONDecodeError) as exc:
                    self._send(400, json.dumps({
                        "error": {"code": "invalid_batch_submission",
                                  "message": str(exc), "status": 400}}).encode(),
                        "application/json; charset=utf-8")
                    return
                status, response = self._proxy(
                    "POST", "/__locus_gateway_batches/submit", body)
                _audit("batch_submit", actor=_session_actor(self.headers),
                       outcome="success" if status < 400 else "failure",
                       target=str(data.get("provider", ""))[:96])
                self._send(status, response, "application/json; charset=utf-8")
                return
            if path.startswith("/api/batches/") and path.endswith("/cancel"):
                # A split mutation: requires the local operator session (above),
                # a same-origin request, and application/json, then flows to the
                # gateway's batch control endpoint under the status credential.
                job_id = path[len("/api/batches/"): -len("/cancel")]
                if not job_id or "/" in job_id:
                    self._send(404, b"Not found", "text/plain; charset=utf-8")
                    return
                if not self._same_origin():
                    self._send(403, json.dumps({
                        "error": {"code": "same_origin_required",
                                  "message": "Batch cancellation requires a same-origin request.",
                                  "status": 403}}).encode(),
                        "application/json; charset=utf-8")
                    return
                if not self._json_content_type():
                    self._send(415, json.dumps({
                        "error": {"code": "application_json_required",
                                  "message": "Batch cancellation requires application/json.",
                                  "status": 415}}).encode(),
                        "application/json; charset=utf-8")
                    return
                try:
                    length = int(self.headers.get("Content-Length", "-1"))
                    if length < 0 or length > _MAX_BODY:
                        raise ValueError("request body is not bounded")
                    raw = self.rfile.read(length) if length else b""
                    data = json.loads(raw, object_pairs_hook=_unique_json_object) if raw.strip() else {}
                    if not isinstance(data, dict) or set(data) - {"reason"} \
                            or ("reason" in data and not isinstance(data["reason"], str)):
                        raise ValueError("invalid batch cancel request")
                    body = json.dumps({"reason": str(data.get("reason", ""))[:256]},
                                      separators=(",", ":")).encode()
                except (ValueError, TypeError, json.JSONDecodeError) as exc:
                    self._send(400, json.dumps({
                        "error": {"code": "invalid_batch_cancel",
                                  "message": str(exc), "status": 400}}).encode(),
                        "application/json; charset=utf-8")
                    return
                status, response = self._proxy(
                    "POST", "/__locus_gateway_batches/" + job_id + "/cancel", body)
                _audit("batch_cancel", actor=_session_actor(self.headers),
                       outcome="success" if status < 400 else "failure",
                       target=job_id[:96])
                self._send(status, response, "application/json; charset=utf-8")
                return
            if path not in ("/api/settings", "/api/policies", "/api/credentials/rotate",
                            "/api/credentials/create", "/api/client-keys/create",
                            "/api/client-keys/rotate", "/api/client-keys/revoke",
                            "/api/routes"):
                self._send(404, b"Not found", "text/plain; charset=utf-8")
                return
            if not self._same_origin():
                self._send(403, json.dumps({
                    "error": {"code": "same_origin_required",
                              "message": "Settings changes require a same-origin request.",
                              "status": 403},
                }).encode(), "application/json; charset=utf-8")
                return
            if not self._json_content_type():
                self._send(415, json.dumps({
                    "error": {"code": "application_json_required",
                              "message": "Settings changes require application/json.",
                              "status": 415},
                }).encode(), "application/json; charset=utf-8")
                return
            try:
                length = int(self.headers.get("Content-Length", "-1"))
                if length < 0 or length > _MAX_BODY:
                    raise ValueError("request body must be between 0 and 65536 bytes")
                data = json.loads(self.rfile.read(length),
                                  object_pairs_hook=_unique_json_object)
                if not isinstance(data, dict):
                    raise ValueError("invalid settings request")
                if path in ("/api/settings", "/api/policies"):
                    if set(data) - {"config", "expected_generation"}:
                        raise ValueError("invalid policy request")
                elif path == "/api/routes":
                    if (set(data) - {"action", "environment", "reason"}
                            or data.get("action") not in ("enable", "disable")
                            or not isinstance(data.get("environment"), str)
                            or not data["environment"] or len(data["environment"]) > 96
                            or ("reason" in data and not isinstance(data["reason"], str))):
                        raise ValueError("invalid route action")
                    status, body = self._proxy("POST", "/__locus_gateway_route",
                        json.dumps(data, separators=(",", ":")).encode())
                    _audit("route_change", actor=_session_actor(self.headers),
                           outcome="success" if status < 400 else "failure",
                           target=data["environment"])
                    self._send(status, body, "application/json; charset=utf-8")
                    return
                elif path.startswith("/api/client-keys/"):
                    action = path.rsplit("/", 1)[-1]
                    required = {"name"} if action in ("rotate", "revoke") else None
                    if action == "create":
                        if (set(data) - {"name", "environments", "applications"}
                                or not isinstance(data.get("name"), str)
                                or ("environments" in data and
                                    (not isinstance(data["environments"], list)
                                     or any(not isinstance(v, str)
                                            for v in data["environments"])))
                                or ("applications" in data and
                                    (not isinstance(data["applications"], list)
                                     or not data["applications"]
                                     or any(not isinstance(v, str)
                                            for v in data["applications"])))):
                            raise ValueError("invalid application key request")
                    elif action in ("rotate", "revoke"):
                        if (set(data) != required
                                or not isinstance(data.get("name"), str)):
                            raise ValueError("invalid application key request")
                    target = "/__locus_gateway_client_keys/" + action
                    status, body = self._proxy(
                        "POST", target,
                        json.dumps(data, separators=(",", ":")).encode())
                    _audit("client_api_key_" + action,
                           actor=_session_actor(self.headers),
                           outcome="success" if status < 400 else "failure",
                           target=str(data.get("name", ""))[:64])
                    self._send(status, body, "application/json; charset=utf-8")
                    return
                else:
                    if path == "/api/credentials/create":
                        if (set(data) - {"provider", "account", "secret", "expires_at"}
                                or any(not isinstance(data.get(k), str)
                                       for k in ("provider", "account", "secret"))
                                or not data["provider"] or not data["account"]
                                or not data["secret"]):
                            raise ValueError("provider, account, and new key are required")
                        status, body = self._proxy(
                            "POST", "/__locus_gateway_credentials/create",
                            json.dumps(data, separators=(",", ":")).encode())
                        _audit("credential_creation",
                               actor=_session_actor(self.headers),
                               outcome="success" if status < 400 else "failure",
                               target=(data["provider"] + ":" + data["account"]))
                        self._send(status, body, "application/json; charset=utf-8")
                        return
                    if (set(data) != {"provider", "account", "secret"}
                            or any(not isinstance(data[k], str) for k in data)
                            or not data["provider"] or not data["account"] or not data["secret"]):
                        raise ValueError("provider, account, and new key are required")
                    status, body = self._proxy("POST", "/__locus_gateway_credentials/rotate",
                        json.dumps(data, separators=(",", ":")).encode())
                    _audit("credential_rotation",
                           actor=_session_actor(self.headers),
                           outcome="success" if status < 400 else "failure",
                           target=(data["provider"] + ":" + data["account"]))
                    self._send(status, body, "application/json; charset=utf-8")
                    return
                generation = data.get("expected_generation")
                if isinstance(generation, bool) or not isinstance(generation, int) or generation < 0:
                    raise ValueError("expected_generation must be a non-negative integer")
                config = data.get("config", {})
                if not isinstance(config, dict) or set(config) - _RELOADABLE_SETTINGS:
                    raise ValueError("unsupported setting")
                if not config:
                    raise ValueError("choose at least one setting")
                if ("provider_limits" in config
                        and not _valid_provider_limits(config["provider_limits"])):
                    raise ValueError(
                        "provider limits must map provider names to integers from 0 to 512")
                # The browser sends only edited provider keys. Rebuild the
                # replacement map from the authenticated active generation,
                # then let the gateway enforce the generation precondition
                # again at publication time.
                if "provider_limits" in config:
                    status_code, status_body = self._proxy("GET", "/__locus_gateway_status")
                    try:
                        active = json.loads(status_body) if status_code == 200 else {}
                    except (ValueError, TypeError):
                        active = {}
                    settings = active.get("settings") if isinstance(active, dict) else None
                    current = settings.get("provider_limits") if isinstance(settings, dict) else None
                    if active.get("generation") != generation or not isinstance(current, dict):
                        self._send(409, json.dumps({
                            "error": {"code": "generation_conflict",
                                      "message": "Active policy changed or provider limits are unavailable. Refresh before applying edits.",
                                      "status": 409}}, separators=(",", ":")).encode(),
                            "application/json; charset=utf-8")
                        return
                    config["provider_limits"] = {**current, **config["provider_limits"]}
                payload = json.dumps(data, separators=(",", ":")).encode()
            except (ValueError, TypeError, json.JSONDecodeError) as exc:
                self._send(400, json.dumps({"error": "invalid_settings",
                                             "message": str(exc)}).encode(),
                           "application/json; charset=utf-8")
                return
            status, body = self._proxy("POST", "/__locus_gateway_reload", payload)
            _audit("settings_change", actor=_session_actor(self.headers),
                   outcome="success" if status < 400 else "failure",
                   target=",".join(sorted(config))[:96])
            self._send(status, body, "application/json; charset=utf-8")

        def log_message(self, _format, *_args):
            # Do not log query strings, headers, request bodies, or credentials.
            return

    DashboardHandler.live_publisher = live_publisher
    return DashboardHandler


def main(argv=None):
    parser = argparse.ArgumentParser(description="Launch the local Locus dashboard")
    parser.add_argument("--gateway", default=os.environ.get(
        "LOCUS_DASHBOARD_GATEWAY", "http://127.0.0.1:18769"))
    parser.add_argument("--log-file", default=os.environ.get(
        "LOCUS_DASHBOARD_LOG_FILE", ""),
        help="request log to use when the gateway status source is unavailable")
    parser.add_argument("--bind", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=18800)
    parser.add_argument("--dev", action="store_true",
                        help="serve dashboard.html from the checkout with browser auto-reload")
    args = parser.parse_args(argv)
    if not _loopback_bind(args.bind):
        parser.error("dashboard bind must be a loopback address")
    try:
        gateway_url = _loopback_url(args.gateway)
    except ValueError as exc:
        parser.error(str(exc))
    status_key = _local_status_key()
    asset_dir = str(Path(__file__).parent)
    page = (Path(asset_dir) / "dashboard.html").read_bytes()
    from gateway.dashboard_data import DashboardData
    from gateway.dashboard_index import SQLiteTelemetryIndex
    telemetry = DashboardData(SQLiteTelemetryIndex(
        log_path=args.log_file or None))
    class DashboardServer(ThreadingHTTPServer):
        address_family = socket.AF_INET6 if ":" in args.bind else socket.AF_INET

    server = DashboardServer((args.bind, args.port),
                             make_handler(
                                 gateway_url, status_key, page,
                                 dev_page_path=(str(Path(asset_dir) / "dashboard.html") if args.dev else None),
                                 telemetry=telemetry, asset_dir=asset_dir))
    server.daemon_threads = True
    print("Locus dashboard: http://%s:%d" % (args.bind, server.server_address[1]), flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
        publisher = getattr(server.RequestHandlerClass, "live_publisher", None)
        if publisher is not None:
            publisher.close()


if __name__ == "__main__":
    main()
