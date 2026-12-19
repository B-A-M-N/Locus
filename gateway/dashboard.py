"""Local Locus operations dashboard with a small authenticated API proxy."""
from __future__ import annotations

import argparse
import ipaddress
import json
import os
import socket
import ssl
import stat
import sys
from http.server import BaseHTTPRequestHandler
from pathlib import Path
from typing import Optional
import time
import threading
from urllib.parse import urlsplit

from gateway.control.body import ControlBodyError, read_control_body
from gateway.dashboard_gateway_client import (
    _MAX_GATEWAY_BODY,
    _loopback_url,
    _proxy_error,
    _validated_json_response,
    DashboardGatewayClient,
    DashboardNoRedirectHandler,
)
from gateway.dashboard_server import BoundedDashboardServer, DashboardServer
from gateway.dashboard_assets import DashboardAssetResolver
from gateway.dashboard_batch_controller import DashboardBatchController
from gateway.dashboard_client_keys_controller import (
    DashboardClientKeysController,
)
from gateway.dashboard_credential_controller import (
    DashboardCredentialController,
)
from gateway.dashboard_route_controller import DashboardRouteController
from gateway.dashboard_operator_read_controller import (
    DashboardOperatorReadController,
)
from gateway.dashboard_release_guard import release_alignment
from gateway.dashboard_opencode_go_usage_controller import (
    DashboardOpenCodeGoUsageController,
)
from gateway.dashboard_opencode_catalog_controller import (
    DashboardOpenCodeCatalogController,
)
from gateway.dashboard_telemetry_controller import DashboardTelemetryController
from gateway.dashboard_batch_projection import project_batch_live_status
from gateway.dashboard_settings_controller import (
    DashboardSettingsController,
    _RELOADABLE_SETTINGS,
    _valid_provider_limits,
)
from gateway.security.http_framing import (
    HttpFramingError,
    inspect_framing,
    validate_host_authority,
)

from gateway.environment import normalize_gateway_environment
from gateway.environment import gateway_env
from gateway.state_paths import locus_state_paths, state_dir_is_configured

normalize_gateway_environment()

_MAX_BODY = 65536
_SESSION_COOKIE = "locus_dashboard_session"
def dashboard_release_manifest() -> dict:
    """Return the verified release manifest for this dashboard environment.

    A manifest is reported only when it proves its own contents. An
    unverified or tampered release has no usable identity.
    """
    from gateway.runtime.deployment_identity import verified_release_identity
    dashboard_prefix = Path(sys.prefix).resolve()
    if dashboard_prefix.name != "venv":
        return {}
    result = verified_release_identity(dashboard_prefix.parent)
    return result if isinstance(result, dict) else {}


def dashboard_release_identity() -> str:
    """Return this dashboard's release ID only when its artifacts verify."""
    manifest = dashboard_release_manifest()
    return str(manifest.get("release_id") or "unknown")


def dashboard_artifact_identity() -> str:
    """Return the verified deployed-artifact digest for this dashboard."""
    manifest = dashboard_release_manifest()
    return str(manifest.get("artifact_identity") or "unknown")


def _unique_json_object(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate JSON property")
        result[key] = value
    return result


def _loopback_bind(value: str) -> bool:
    if value.lower() == "localhost":
        return True
    try:
        return ipaddress.ip_address(value).is_loopback
    except ValueError:
        return False


def _local_status_key() -> str:
    """Resolve the dashboard credential without sharing the client key."""
    configured = (gateway_env("STATUS_API_KEY", "") or "").strip()
    if configured:
        return configured
    credential_directory = os.environ.get("CREDENTIALS_DIRECTORY", "").strip()
    if credential_directory:
        credential_path = Path(credential_directory) / "status-api-key"
        flags = os.O_RDONLY | getattr(os, "O_CLOEXEC", 0)
        flags |= getattr(os, "O_NOFOLLOW", 0)
        try:
            fd = os.open(credential_path, flags)
            try:
                info = os.fstat(fd)
                if (not stat.S_ISREG(info.st_mode) or info.st_size > 4096
                        or stat.S_IMODE(info.st_mode) & 0o077):
                    return ""
                value = os.read(fd, 4097)
                if len(value) > 4096:
                    return ""
                return value.decode("utf-8").strip()
            finally:
                os.close(fd)
        except (OSError, UnicodeError):
            return ""
    home = Path.home()
    paths = ((locus_state_paths().state_dir / "status_secret",)
             if state_dir_is_configured() else (
                 home / ".local" / "state" / "locus" / "status_secret",
                 home / ".fi-gateway" / "status_secret"))
    for path in paths:
        try:
            if path.is_symlink() or stat.S_IMODE(path.stat().st_mode) & 0o077:
                continue
            value = path.read_text(encoding="utf-8").strip()
            if value:
                return value
        except OSError:
            continue
    return ""


class DashboardBodyError(ValueError):
    """Structured body-reading failure with HTTP status, code, and message."""

    def __init__(self, status: int, code: str, message: str) -> None:
        super().__init__(message)
        self.status = status
        self.code = code
        self.message = message


def make_handler(gateway_url: str, status_key: str, page: bytes,
                 dev_page_path: Optional[str] = None, *,
                 telemetry=None, asset_dir: Optional[str] = None,
                 admin_store=None, live_publisher=None,
                 gateway_client: Optional[DashboardGatewayClient] = None,
                 require_release_alignment: bool = False):
    # The dashboard is a separate console script. Resolve identity from the
    # Python environment that actually runs it, not inherited gateway env.
    dashboard_manifest = dashboard_release_manifest()
    dashboard_release_id = str(dashboard_manifest.get("release_id") or "unknown")
    dashboard_artifact_id = str(
        dashboard_manifest.get("artifact_identity") or "unknown")
    dashboard_has_identity = any(
        isinstance(dashboard_manifest.get(field), str)
        and dashboard_manifest.get(field)
        and dashboard_manifest.get(field) != "unknown"
        for field in ("release_id", "artifact_identity"))
    from gateway.dashboard_auth import (
        AdminAccountStore, DashboardAuthController, LoginLimiter,
        SessionStore,
    )
    admin_store = admin_store or AdminAccountStore()
    sessions = SessionStore()
    login_limiter = LoginLimiter()
    if gateway_client is None:
        gateway_client = DashboardGatewayClient(gateway_url, status_key)
    from gateway.dashboard_telemetry_source import DashboardTelemetrySource
    telemetry_source = DashboardTelemetrySource(telemetry)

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

    auth_controller = DashboardAuthController(
        admin_store, sessions, login_limiter,
        cookie_name=_SESSION_COOKIE, audit=_audit)

    def _valid_session(headers) -> bool:
        return auth_controller.valid_session(headers.get("Cookie", ""))

    def _session_actor(headers) -> str:
        return auth_controller.session_actor(headers.get("Cookie", ""))

    def client_key_last_use(keys):
        """Project key use from the selected, freshly checked telemetry source."""
        from gateway.dashboard_client_key_usage import last_successful_use

        try:
            status_code, status = gateway_client.get_json(
                "/__locus_gateway_status")
            if status_code != 200 or not isinstance(status, dict):
                return {}
            telemetry_source.select(status)
            selected = telemetry_source.current
            if selected is None:
                return {}
            # One bounded ingest pass. If it leaves backlog, the read model
            # reports Unknown instead of serving an older apparent latest use.
            selected.index.ingest_once()
            completeness = selected.index.completeness()
            return last_successful_use(
                selected.index, keys, completeness)
        except Exception:
            # Key listing remains available if local telemetry cannot be read;
            # the controller fills each key with an explicit Unknown state.
            return {}

    from gateway.dashboard_live_snapshot import DashboardLiveSnapshotBuilder
    live_snapshot_builder = DashboardLiveSnapshotBuilder(
        gateway_client=gateway_client, telemetry_source=telemetry_source,
        batch_projector=project_batch_live_status,
        attach_credentials=DashboardCredentialController.attach_to_provider_rows)
    asset_resolver = DashboardAssetResolver(asset_dir)
    if live_publisher is None:
        from gateway.dashboard_live import DashboardLivePublisher
        live_publisher = DashboardLivePublisher(live_snapshot_builder.build)

    class DashboardHandler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"
        server_version = "LocusDashboard/1"

        def handle_one_request(self):
            header_timeout = getattr(self.server, "_header_timeout", 10.0)
            timed_out = threading.Event()

            def interrupt_header_read():
                timed_out.set()
                try:
                    self.connection.shutdown(socket.SHUT_RD)
                except OSError:
                    pass

            deadline = max(0.1, float(header_timeout))
            timer = threading.Timer(deadline, interrupt_header_read)
            timer.daemon = True
            timer.start()

            self.raw_requestline = b""
            self.requestline = ""
            self.request_version = ""
            self.command = ""

            try:
                self.raw_requestline = self.rfile.readline(65537)
                if len(self.raw_requestline) > 65536:
                    self.send_error(414)
                    return
                if not self.raw_requestline:
                    self.close_connection = True
                    if timed_out.is_set():
                        try:
                            self.send_error(408, "Request Header Timeout")
                        except Exception:
                            pass
                    return
                if not self.parse_request():
                    return
                if timed_out.is_set():
                    self.close_connection = True
                    self.send_error(408, "Request Header Timeout")
                    return
            except (socket.timeout, TimeoutError):
                self.close_connection = True
                try:
                    self.send_error(408, "Request Header Timeout")
                except Exception:
                    pass
                return
            except OSError:
                self.close_connection = True
                if timed_out.is_set():
                    try:
                        self.send_error(408, "Request Header Timeout")
                    except Exception:
                        pass
                return
            finally:
                timer.cancel()

            if timed_out.is_set():
                self.close_connection = True
                try:
                    self.send_error(408, "Request Header Timeout")
                except Exception:
                    pass
                return

            if not self._validate_request_envelope():
                return

            mname = "do_" + self.command
            if not hasattr(self, mname):
                self.close_connection = True
                self.send_error(501, f"Unsupported method ({self.command!r})")
                return
            method = getattr(self, mname)
            try:
                method()
                self.wfile.flush()
            except (socket.timeout, TimeoutError):
                self.close_connection = True
            except OSError:
                self.close_connection = True

        def _validate_request_envelope(self) -> bool:
            try:
                validate_host_authority(
                    self.headers,
                    self.server.server_port,
                    getattr(self, "request_version", "HTTP/1.1"),
                )
                inspect_framing(self.headers, getattr(self, "command", None))
            except HttpFramingError as exc:
                self.close_connection = True
                self._send_local_json(
                    exc.status,
                    {
                        "error": {
                            "code": exc.code,
                            "message": exc.message,
                            "status": exc.status,
                        }
                    },
                )
                return False
            return True

        def _valid_host(self) -> bool:
            return True

        def _read_request_body(self, max_bytes: int, timeout: Optional[float] = None) -> bytes:
            if timeout is None:
                timeout = getattr(self.server, "_body_timeout", 15.0)
            deadline = time.monotonic() + max(0.1, float(timeout))
            try:
                return read_control_body(
                    self.rfile, self.headers, max_bytes=max_bytes, deadline=deadline
                )
            except ControlBodyError as exc:
                self.close_connection = True
                status = exc.status
                if status == 408:
                    code = "request_body_timeout"
                elif status == 413:
                    code = "request_body_too_large"
                elif "truncated" in str(exc).lower() or "premature" in str(exc).lower():
                    code = "request_body_incomplete"
                else:
                    code = "invalid_request_framing"
                raise DashboardBodyError(status, code, str(exc)) from exc
            except (socket.timeout, TimeoutError) as exc:
                self.close_connection = True
                raise DashboardBodyError(408, "request_body_timeout", "Request body read timed out.") from exc
            except OSError as exc:
                self.close_connection = True
                raise DashboardBodyError(400, "request_body_incomplete", str(exc)) from exc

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
            self.send_header("X-Locus-Release-ID", dashboard_release_id[:96])
            self.send_header("X-Locus-Artifact-Identity", dashboard_artifact_id[:128])
            self.send_header("X-Locus-PID", str(os.getpid()))
            self.send_header("X-Frame-Options", "DENY")
            self.send_header("Referrer-Policy", "no-referrer")
            self.send_header("Content-Security-Policy",
                             "default-src 'self'; style-src 'self'; "
                             "script-src 'self'; connect-src 'self'; "
                             "img-src 'self' data:; base-uri 'none'; frame-ancestors 'none'")
            self.send_header("Connection", "close")
            self.end_headers()
            self.wfile.write(payload)
            try:
                self.wfile.flush()
            except OSError:
                pass

        def _proxy(self, method: str, path: str, body: bytes = b""):
            return gateway_client.proxy_json(method, path, body)

        def _batch_controller(self) -> DashboardBatchController:
            return DashboardBatchController(
                proxy=self._proxy,
                read_body=self._read_request_body,
                same_origin=self._same_origin,
                json_content_type=self._json_content_type,
                actor=_session_actor(self.headers),
                audit=_audit,
                unique_json_object=_unique_json_object,
                body_error_type=DashboardBodyError,
                cancel_body_limit=_MAX_BODY,
            )

        def _client_keys_controller(self) -> DashboardClientKeysController:
            return DashboardClientKeysController(
                proxy=self._proxy,
                audit=_audit,
                actor=_session_actor(self.headers),
                last_use=client_key_last_use,
            )

        def _credential_controller(self) -> DashboardCredentialController:
            return DashboardCredentialController(
                proxy=self._proxy,
                audit=_audit,
                actor=_session_actor(self.headers),
            )

        def _route_controller(self) -> DashboardRouteController:
            return DashboardRouteController(
                proxy=self._proxy,
                audit=_audit,
                actor=_session_actor(self.headers),
            )

        def _operator_read_controller(self) -> DashboardOperatorReadController:
            from gateway.dashboard_data import _source_identity
            return DashboardOperatorReadController(
                proxy=self._proxy, source_identity=_source_identity,
                max_response_bytes=_MAX_BODY)

        def _opencode_go_usage_controller(
                self) -> DashboardOpenCodeGoUsageController:
            return DashboardOpenCodeGoUsageController(proxy=self._proxy)

        def _opencode_catalog_controller(
                self) -> DashboardOpenCodeCatalogController:
            return DashboardOpenCodeCatalogController(proxy=self._proxy)

        def _proxy_text(self, path: str):
            return gateway_client.proxy_text(path)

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
            try:
                self.wfile.flush()
            except OSError:
                pass

        def _send_local_error(self, status: int, code: str, message: str,
                              headers=None):
            """Send the canonical bounded JSON error envelope."""
            self._send_local_json(status, {
                "error": {"code": code, "message": message,
                          "status": status},
            }, headers)

        def _auth_error(self):
            self._send_local_json(401, {
                "error": {"code": "dashboard_auth_required",
                          "message": "Sign in to the local Locus dashboard.",
                          "status": 401}})

        def _login(self):
            if not self._same_origin():
                _audit("authorization_failure", outcome="failure",
                       target="login_origin")
                self._send_local_error(
                    403, "same_origin_required",
                    "Dashboard sign-in requires a same-origin request.")
                return
            if not self._json_content_type():
                _audit("authorization_failure", outcome="failure",
                       target="login_content_type")
                self._send_local_error(
                    415, "application_json_required",
                    "Dashboard sign-in requires application/json.")
                return
            try:
                raw = self._read_request_body(max_bytes=4096)
                data = json.loads(raw, object_pairs_hook=_unique_json_object)
                username = data.get("username") if isinstance(data, dict) else None
                password = data.get("password") if isinstance(data, dict) else None
                if (set(data) != {"username", "password"}
                        or not isinstance(username, str) or len(username) > 64
                        or not isinstance(password, str) or len(password) > 1024):
                    raise ValueError
            except DashboardBodyError as exc:
                self._send_local_error(exc.status, exc.code, exc.message)
                return
            except (ValueError, TypeError, json.JSONDecodeError):
                _audit("login_failure", outcome="failure")
                self._send_local_json(400, {"error": {"code": "invalid_login",
                    "message": "Username or password was not accepted.", "status": 400}})
                return
            peer = str(getattr(self, "client_address", ("unknown",))[0])
            decision = auth_controller.login(username, password, peer)
            if decision.outcome == "throttled":
                self._send_local_json(429, {"error": {"code": "invalid_login",
                    "message": "Username or password was not accepted.",
                    "status": 429}},
                    {"Retry-After": str(decision.retry_after)})
                return
            if decision.outcome != "authenticated":
                self._send_local_json(401, {"error": {"code": "invalid_login",
                    "message": "Username or password was not accepted.", "status": 401}})
                return
            token = decision.token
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
                self._send_local_error(
                    403, "same_origin_required",
                    "Sign-out requires a same-origin request.")
                return
            auth_controller.logout(self.headers.get("Cookie", ""))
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

        def _release_alignment(self):
            status, available = self._gateway_status_only()
            if not available:
                return "unknown"
            return release_alignment(dashboard_manifest, status)

        def _telemetry_api(self, path):
            response = DashboardTelemetryController(
                telemetry=lambda: telemetry_source.current,
                select_source=telemetry_source.select,
                gateway_snapshot=self._gateway_snapshot,
                gateway_status_only=self._gateway_status_only,
                proxy=self._proxy,
                attach_credentials=(
                    DashboardCredentialController.attach_to_provider_rows),
            ).get(path, urlsplit(self.path).query)
            if response.content_type == "application/json; charset=utf-8":
                self._local_json(response.status, response.payload)
            else:
                self._send(response.status, response.payload,
                           response.content_type)

        def do_GET(self):
            if not self._valid_host():
                self._send(400, b"Invalid Host", "text/plain; charset=utf-8")
                return
            path = urlsplit(self.path).path
            if not self._require_dashboard_auth(path):
                _audit("authorization_failure", outcome="failure",
                       target=path[:96])
                return
            if path == "/api/batches" or path.startswith("/api/batches/"):
                batch_response = self._batch_controller().get(
                    path, urlsplit(self.path).query)
                if batch_response is not None:
                    self._send(batch_response.status, batch_response.body,
                               batch_response.content_type)
                    return
            asset_response = asset_resolver.resolve(self.path, path)
            if asset_response is not None:
                self._send(asset_response.status, asset_response.body,
                           asset_response.content_type)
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
            elif self.path == "/api/dev-version" and dev_page_path:
                try:
                    stat = os.stat(dev_page_path)
                    version = "%s:%s" % (stat.st_mtime_ns, stat.st_size)
                except OSError:
                    version = "unavailable"
                self._send(200, version.encode(), "text/plain; charset=utf-8")
            elif path == "/api/auth":
                self._send_local_json(200, {
                    "authenticated": _valid_session(self.headers),
                })
            elif path == "/api/release-alignment":
                alignment = (self._release_alignment()
                             if (require_release_alignment or dashboard_has_identity)
                             else "development")
                self._send_local_json(200, {
                    "schema_version": 1,
                    "release_alignment": alignment,
                })
            elif path == "/api/live":
                # Serve the shared publisher's fresh snapshot; only a
                # stale/missing snapshot triggers one coalesced refresh.
                # Per-request refresh_once() would re-query the gateway
                # and re-advance telemetry indexing for every fallback
                # poll during an SSE outage.
                self._send_local_json(200, live_publisher.latest_or_refresh())
            elif path == "/api/events":
                self._serve_live_events()
            elif path in ("/api/status", "/api/capacity", "/api/policies",
                          "/api/settings"):
                status, body = self._operator_read_controller().get(path)
                self._send(status, body, "application/json; charset=utf-8")
            elif path == "/api/credentials":
                status, body = self._credential_controller().get()
                self._send(status, body, "application/json; charset=utf-8")
            elif path == "/api/opencode-go/usage":
                # Dashboard session auth was checked above. The gateway
                # independently requires its status credential on this
                # operator-only account usage request.
                status, body = self._opencode_go_usage_controller().get(
                    urlsplit(self.path).query)
                self._send(status, body, "application/json; charset=utf-8")
            elif path == "/api/opencode/catalog":
                # Both dashboard session auth and the gateway status key are
                # required; only an explicit click causes the upstream read.
                status, body = self._opencode_catalog_controller().get(
                    urlsplit(self.path).query)
                self._send(status, body, "application/json; charset=utf-8")
            elif path == "/api/client-keys":
                status, body = self._client_keys_controller().get()
                self._send(status, body, "application/json; charset=utf-8")
            elif path.startswith("/api/"):
                self._telemetry_api(path)
            else:
                self._send(404, b"Not found", "text/plain; charset=utf-8")

        def _serve_live_events(self):
            server_acquire = getattr(self.server, "acquire_sse_slot", None)
            if callable(server_acquire) and not server_acquire():
                self._send_local_json(503, {
                    "error": {"code": "dashboard_sse_saturated",
                              "message": "Maximum concurrent SSE streams reached.",
                              "status": 503}})
                return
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
                server_release = getattr(self.server, "release_sse_slot", None)
                if callable(server_release):
                    server_release()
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
            mutating_batch = (path == "/api/batches"
                              or (path.startswith("/api/batches/")
                                  and path.endswith("/cancel")))
            control_write = path in (
                "/api/settings", "/api/policies",
                "/api/credentials/reconcile", "/api/opencode/catalog/sync",
                "/api/client-keys/create", "/api/client-keys/preview",
                "/api/client-keys/plan", "/api/client-keys/rotate",
                "/api/client-keys/stage-rotate",
                "/api/client-keys/stage_rotate", "/api/client-keys/revoke",
                "/api/client-keys/retire-rotation", "/api/routes",
            ) or mutating_batch
            # A stale dashboard can render controls from a different release.
            # Keep its mutations away from the gateway until both release
            # identities agree; the gateway remains the policy owner.
            if control_write and (require_release_alignment
                                  or dashboard_has_identity):
                alignment = self._release_alignment()
                if alignment != "aligned":
                    self._send_local_error(
                        409 if alignment == "mismatch" else 503,
                        "dashboard_release_mismatch" if alignment == "mismatch"
                        else "dashboard_release_unverified",
                        "Dashboard controls are restricted until dashboard and gateway release identities are verified and aligned.")
                    return
            if (path == "/api/batches"
                    or (path.startswith("/api/batches/")
                        and path.endswith("/cancel"))):
                batch_response = self._batch_controller().post(path)
                if batch_response is not None:
                    self._send(batch_response.status, batch_response.body,
                               batch_response.content_type)
                    return
            if path not in ("/api/settings", "/api/policies", "/api/credentials/reconcile",
                            "/api/opencode/catalog/sync",
                            "/api/client-keys/create", "/api/client-keys/preview",
                            "/api/client-keys/plan",
                            "/api/client-keys/rotate", "/api/client-keys/stage-rotate",
                            "/api/client-keys/stage_rotate", "/api/client-keys/revoke",
                            "/api/client-keys/retire-rotation",
                            "/api/routes"):
                self._send(404, b"Not found", "text/plain; charset=utf-8")
                return
            settings_error_headers = {
                "X-Locus-Release-ID": dashboard_release_id[:96],
                "X-Locus-Artifact-Identity": dashboard_artifact_id[:128],
                "X-Locus-PID": str(os.getpid()),
            }
            if not self._same_origin():
                self._send_local_error(
                    403, "same_origin_required",
                    "Settings changes require a same-origin request.",
                    settings_error_headers)
                return
            if not self._json_content_type():
                self._send_local_error(
                    415, "application_json_required",
                    "Settings changes require application/json.",
                    settings_error_headers)
                return
            try:
                raw = self._read_request_body(max_bytes=_MAX_BODY)
                data = json.loads(raw, object_pairs_hook=_unique_json_object)
                if not isinstance(data, dict):
                    raise ValueError("invalid settings request")
                if path in ("/api/settings", "/api/policies"):
                    response = DashboardSettingsController(
                        proxy=self._proxy, audit=_audit,
                        actor=_session_actor(self.headers),
                    ).post(path, data)
                    self._send(response.status, response.body,
                               response.content_type)
                    return
                elif path == "/api/opencode/catalog/sync":
                    status, body = self._opencode_catalog_controller().post(data)
                    self._send(status, body, "application/json; charset=utf-8")
                    _audit("opencode_catalog_sync", actor=_session_actor(self.headers),
                           outcome="success" if status < 400 else "failure",
                           target=str(data.get("provider", ""))[:96])
                    return
                elif path == "/api/routes":
                    status, body = self._route_controller().post(data)
                    self._send(status, body, "application/json; charset=utf-8")
                    return
                elif path.startswith("/api/client-keys/"):
                    status, body = self._client_keys_controller().post(
                        path, data)
                    self._send(status, body, "application/json; charset=utf-8")
                    return
                else:
                    if path == "/api/credentials/reconcile":
                        response = self._credential_controller().reconcile(data)
                        self._send(response.status, response.body,
                                   response.content_type)
                        return
            except DashboardBodyError as exc:
                self._send_local_error(
                    exc.status, exc.code, exc.message, settings_error_headers)
                return
            except (ValueError, TypeError, json.JSONDecodeError) as exc:
                self._send(400, json.dumps({"error": "invalid_settings",
                                             "message": str(exc)}).encode(),
                           "application/json; charset=utf-8")
                return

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
    server = BoundedDashboardServer((args.bind, args.port),
                             make_handler(
                                 gateway_url, status_key, page,
                                 dev_page_path=(str(Path(asset_dir) / "dashboard.html") if args.dev else None),
                                 telemetry=telemetry, asset_dir=asset_dir,
                                 require_release_alignment=not args.dev))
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
