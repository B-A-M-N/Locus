"""Request routing, path validation, and client-facing errors."""
from __future__ import annotations

import json
import logging
import socket
import threading
import re
from collections.abc import Mapping
from typing import Optional

from gateway.admission import AdmissionController
from gateway.config import (
    GatewayConfig, RouteContext, RouteResolutionError, active_generation_config,
    resolve_route,
)
from gateway.router import RoutingError
from gateway.security.auth import PrincipalError

logger = logging.getLogger("locus")

def _log_unsupported_http_method(method: str, request_target: str) -> None:
    """Emit one bounded JSON diagnostic for a method rejected at the edge."""
    raw_method = str(method or "")[:32].upper()
    safe_method = "".join(
        char if char.isascii() and (
            char.isalnum() or char in "!#$%&'*+-.^_`|~"
        ) else "?"
        for char in raw_method
    )
    pathname = str(request_target or "").split("?", 1)[0]
    safe_route = "".join(
        char if char.isascii() and (char.isalnum() or char in "/._:-") else "?"
        for char in pathname
    )[:160]
    logger.warning("%s", json.dumps({
        "event": "unsupported_http_method",
        "method": safe_method or "UNKNOWN",
        "route": safe_route or "/",
        "status": 501,
        # Retain a human-searchable summary for existing log queries while
        # keeping the record itself valid structured JSON.
        "summary": (
            f"method={safe_method or 'UNKNOWN'} "
            f"route={safe_route or '/'} status=501"
        ),
    }, separators=(",", ":")))



class GatewayRequestMixin:
    def handle_one_request(self):
        """Apply one aggregate deadline to the request line and all headers."""
        timed_out = threading.Event()

        def interrupt_header_read():
            timed_out.set()
            try:
                self.connection.shutdown(socket.SHUT_RD)
            except OSError:
                pass

        deadline = max(0.1, float(self.config.request_header_timeout))
        timer = threading.Timer(deadline, interrupt_header_read)
        timer.daemon = True
        timer.start()
        request_method = None
        # Safe defaults so stdlib send_error -> send_response -> log_request
        # can never raise AttributeError before parse_request() has run (the
        # 414 branch below relies on the same invariant).
        self.requestline = ""
        self.request_version = ""
        self.command = ""
        try:
            self.raw_requestline = self.rfile.readline(65537)
            if len(self.raw_requestline) > 65536:
                self.requestline = ""
                self.request_version = ""
                self.command = ""
                self.send_error(414)
                return
            if not self.raw_requestline:
                self.close_connection = True
                if timed_out.is_set():
                    try:
                        self.send_error(408, "request header deadline exceeded")
                    except OSError:
                        pass
                return
            if not self.parse_request():
                return
            if timed_out.is_set():
                self.close_connection = True
                self.send_error(408, "request header deadline exceeded")
                return
            method_name = "do_" + self.command
            if not hasattr(self, method_name):
                # Unsupported methods are rejected before their do_* handler
                # could enforce the origin-form boundary. Keep that boundary
                # authoritative for every HTTP method.
                if not self._is_origin_form_target():
                    self._send_invalid_target()
                    return
                _log_unsupported_http_method(self.command, self.path)
                self._send_unsupported_method()
                return
            request_method = getattr(self, method_name)
        except TimeoutError as exc:
            self.close_connection = True
            if timed_out.is_set():
                try:
                    self.send_error(408, "request header deadline exceeded")
                except OSError:
                    pass
            else:
                # The socket read timed out before the aggregate timer fired:
                # the header deadline still expired, so answer 408 rather
                # than only logging and closing silently.
                self.send_error(408, "request header deadline exceeded")
            return
        finally:
            timer.cancel()
        if timed_out.is_set():
            self.close_connection = True
            try:
                self.send_error(408, "request header deadline exceeded")
            except OSError:
                pass
            return
        try:
            request_method()
            self.wfile.flush()
        except TimeoutError as exc:
            self.log_error("Request timed out: %r", exc)
            self.close_connection = True

    @property
    def route(self) -> RouteContext:
        """The route this request was assigned, defaulting to the primary."""
        if self.active_route is not None:
            return self.active_route
        return RouteContext(
            environment=self.config.provider_id,
            upstream_root=self.config.upstream,
            forwarded_path=self.path,
        )


    def _select_route(self) -> Optional[RouteContext]:
        """Resolve this request's environment, or None when it is unknown.

        Selection is by local path prefix only: an explicit environment prefix
        that is not configured returns None so the caller fails locally. No
        request header influences this, so a client cannot relabel a request
        into another environment.
        """
        try:
            route = resolve_route(self.path, self.config)
        except RouteResolutionError as exc:
            self.route_error = exc
            return None
        self.active_route = route
        return route


    def _send_route_error(self) -> None:
        """Reject a request whose environment is not configured.

        Answered locally with no upstream call and no credential evaluation,
        so an unknown environment can never be served by another environment.
        """
        error = self.route_error or RouteResolutionError(
            "", "unknown environment (unresolved)"
        )
        body = json.dumps(
            {
                "error": {
                    "type": "invalid_request_error",
                    "code": "unknown_environment",
                    "message": (
                        f"Unknown FreeInference environment "
                        f"{error.environment!r}. Configure it with FI_GW_UPSTREAMS "
                        f"or remove the environment prefix from the request path."
                    ),
                }
            }
        ).encode("utf-8")
        try:
            self.send_response(400)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Connection", "close")
            self.end_headers()
            self.wfile.write(body)
        except Exception:
            # Client already went away; nothing further to report.
            pass


    def _controller_for_route(self, route: RouteContext) -> AdmissionController:
        """Admission controller owning this environment's budget and circuits."""
        return self.admission_controllers.get(route.environment) or self.controller


    def _ctl(self) -> AdmissionController:
        """Admission controller for the request being served.

        Resolved per request from active_route, which _select_route() sets
        before any controller access. Falls back to the primary controller so
        a route-less call path still has a valid, primary-scoped controller
        rather than None.
        """
        route = self.active_route
        if route is not None:
            controller = self.admission_controllers.get(route.environment)
            if controller is not None:
                return controller
        if len(self.admission_controllers) == 1:
            return next(iter(self.admission_controllers.values()))
        primary = self.admission_controllers.get(self.config.provider_id)
        if primary is not None:
            return primary
        if self.admission_controller is not None:
            return self.admission_controller
        raise RuntimeError("no admission controller configured")


    def _active_config(self) -> GatewayConfig:
        """The ACTIVE configuration generation.

        Control-plane handlers are fresh instances that never pass through
        _proxy()'s per-request generation pinning, so their ``self.config``
        would resolve to the STARTUP class attribute even after a reload.
        This accessor follows the ConfigManager's current snapshot when the
        reload opt-in is configured, and falls back to ``self.config``
        otherwise (opt-in off -> byte-for-byte the previous behaviour).
        NEVER call this inside _proxy()'s data path: an in-flight request
        must stay pinned to the generation it was accepted under.
        """
        return active_generation_config(self)


    def do_GET(self):
        if not self._is_origin_form_target():
            self._send_invalid_target()
            return
        path = self.path.split("?", 1)[0]
        if path == "/__fi_gateway_status":
            self._handle_status()
        elif path == "/__fi_gateway_health":
            self._handle_health()
        elif path == "/__fi_gateway_liveness":
            self._handle_liveness()
        elif path == "/__fi_gateway_readiness":
            self._handle_readiness()
        elif path == "/muse-code/models":
            self._handle_muse_catalog()
        elif self._is_proxy_path(path):
            self._proxy(method="GET")
        else:
            self.send_error(404, "not found")


    def do_POST(self):
        if not self._is_origin_form_target():
            self._send_invalid_target()
            return
        path = self.path.split("?", 1)[0]
        if path == "/responses":
            # Muse's endpoint transport uses the origin path for Responses,
            # while this gateway's public OpenAI-compatible surface is /v1.
            # Canonicalize at the edge so every existing auth, model routing,
            # session, accounting, and receipt stage remains shared.
            query = self.path[len(path):]
            self.path = "/v1/responses" + query
            self._proxy(method="POST")
        elif self._is_proxy_path(path):
            self._proxy(method="POST")
        elif path == "/__fi_gateway_reload":
            self._handle_reload()
        else:
            self.send_error(404, "not found")


    def _handle_muse_catalog(self):
        """Serve Muse's origin-root catalog from the executable model registry.

        The request uses the normal request coordinator for authentication,
        environment selection, provider/account authorization, and rate limits.
        A model appears only when the same router can currently resolve it for
        this principal and environment. Muse-specific metadata is copied only
        from the registered model's verified capability metadata; context
        limits are also taken from the registry's capability record.
        """
        from gateway.runtime.coordinator import RequestCoordinator

        coordinator = RequestCoordinator(self)
        generation = coordinator.prepare_request()
        # The catalog is deliberately at the origin root, outside /v1. Route
        # resolution treats unknown first path segments as environment names,
        # so bind this local compatibility surface to the primary /v1 route
        # while the coordinator resolves authentication and authorization.
        original_path = self.path
        self.path = "/v1/models"
        try:
            plan = coordinator.resolve_plan(generation)
        finally:
            self.path = original_path
        if isinstance(plan, tuple):
            if plan[0] == "route_error":
                self._send_route_error()
            else:
                _, status, code, message = plan
                self._send_client_error(status, code, message)
            return

        router = getattr(generation, "model_router", None)
        if router is None:
            self._send_client_error(
                503, "gateway_model_catalog_unavailable",
                "Muse model discovery requires a configured model registry.",
            )
            return

        permissions = plan.principal.permissions
        scoped = any(
            token.startswith(("provider:", "account:", "model:"))
            for token in permissions
        )
        if not scoped:
            permissions = None

        from gateway.router.errors import RoutingError
        from gateway.security.auth import PrincipalError

        data = []
        for spec in router.catalog():
            try:
                decision = router.resolve(spec.model_id, permissions=permissions)
            except (RoutingError, PrincipalError):
                # Unknown/unhealthy/not-permitted entries are not visible.
                continue
            target = decision.target
            if target.environment and target.environment != plan.route.environment:
                continue
            try:
                self._authorize_model(plan.principal, "", spec.model_id, "GET")
            except PrincipalError:
                continue

            registered = spec.capabilities.metadata
            muse = registered.get("muse-code", {})
            muse = dict(muse) if isinstance(muse, Mapping) else {}
            if muse.get("is_hidden", registered.get("is_hidden", False)):
                continue
            if "release_date" not in muse and isinstance(registered.get("release_date"), str):
                muse["release_date"] = registered["release_date"]
            limits = muse.get("limit", {})
            limits = dict(limits) if isinstance(limits, Mapping) else {}
            if spec.capabilities.context_window is not None:
                limits.setdefault("context", spec.capabilities.context_window)
            for key in ("output", "max_output_tokens", "output_limit"):
                value = registered.get(key)
                if isinstance(value, int) and not isinstance(value, bool) and value > 0:
                    limits.setdefault("output", value)
            if limits:
                muse["limit"] = limits
            muse["is_hidden"] = False
            data.append({
                "id": spec.model_id,
                "object": "model",
                "metadata": {"muse-code": muse},
            })

        body = json.dumps(
            {"object": "list", "data": data}, separators=(",", ":")
        ).encode("utf-8")
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Connection", "close")
        self.end_headers()
        self.wfile.write(body)


    def _is_origin_form_target(self) -> bool:
        """Reject absolute-form and authority-form request targets.

        ``self.path`` correctly rejects absolute-form targets (e.g.
        ``http://evil.invalid/x``), which do not start with "/" at all. It
        CANNOT reject authority-form targets: CPython's stdlib
        ``BaseHTTPRequestHandler.parse_request`` normalizes a leading ``//``
        to a single ``/`` BEFORE the handler runs (gh-87389), so a
        protocol-relative target such as ``//evil.invalid/x`` reaches this
        method already rewritten to ``/evil.invalid/x``. The raw request
        line is therefore inspected instead: it still carries the original
        target. A leading ``//`` (authority-form) or a scheme separator
        ``://`` (absolute-form) is rejected; a ``//`` that appears only
        mid-path (e.g. ``/v1/models//x``) is not a target-form violation
        and is accepted. An ``OPTIONS *`` target is also accepted.
        """
        if not self.path.startswith("/") or self.path.startswith("//"):
            return False
        # Defensive: requestline has the form "METHOD TARGET HTTP/x.y"; a
        # missing or odd request line falls back to the self.path check.
        parts = getattr(self, "requestline", "").split()
        if len(parts) >= 2:
            raw_target = parts[1]
            if raw_target.startswith("//") or "://" in raw_target:
                return False
        return True


    def _send_invalid_target(self) -> None:
        """Return a local error without reflecting an untrusted request target."""
        body = json.dumps({
            "error": {
                "type": "invalid_request_error",
                "code": "invalid_request_target",
                "message": "Only origin-form request targets are accepted.",
            }
        }).encode("utf-8")
        self.send_response(400)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Connection", "close")
        self.end_headers()
        self.wfile.write(body)
        self.close_connection = True


    def _send_client_error(self, status: int, code: str, message: str) -> None:
        """Send a JSON error response for a request the gateway itself rejects."""
        body = json.dumps({
            "error": {
                "type": "invalid_request_error",
                "code": code,
                "message": message,
            }
        }).encode("utf-8")
        try:
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Connection", "close")
            self.end_headers()
            self.wfile.write(body)
        except Exception:
            # Client already went away; nothing further to report.
            pass
        self.close_connection = True


    def _send_unsupported_method(self) -> None:
        """Reject an unsupported method without reflecting request data.

        Close the connection because the body, if any, is intentionally left
        unread. This prevents those bytes from being parsed as another request.
        """
        body = json.dumps({
            "error": {
                "type": "invalid_request_error",
                "code": "unsupported_http_method",
                "error_code": "unsupported_http_method",
                "message": "This HTTP method is not supported by the gateway.",
            }
        }, separators=(",", ":")).encode("utf-8")
        self.close_connection = True
        try:
            self.send_response(501)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Connection", "close")
            self.end_headers()
            self.wfile.write(body)
        except (OSError, TimeoutError):
            # The peer may have closed while the local rejection was sent.
            pass


    def _is_proxy_path(self, path: str) -> bool:
        """True for any path this gateway proxies: primary or an environment.

        Accepts the primary surfaces (/v1..., /anthropic/v1...) and any
        ``/<segment>/v1...`` shape, where ``<segment>`` names an environment.
        An explicitly named but unconfigured environment therefore reaches
        _proxy() and is rejected there with a local configuration error naming
        the available environments, instead of masquerading as a 404 or being
        served by the primary environment.
        """
        for surface in ("/v1", "/anthropic/v1"):
            if path == surface or path.startswith(surface + "/"):
                return True
        # ``/<segment>/v1`` or ``/<segment>/anthropic/v1`` asks for an
        # environment; whether it exists is decided in _proxy(), not here.
        segments = [seg for seg in path.split("/") if seg]
        if len(segments) >= 2 and re.fullmatch(
            r"[A-Za-z0-9][A-Za-z0-9._-]{0,63}", segments[0]
        ):
            if segments[1] == "v1" or segments[1] == "anthropic":
                return True
            # Jev uses a typed, non-v1 Decisions endpoint. Keep this exact
            # shape behind the same configured-environment routing checks as
            # the versioned provider surfaces; resolve_route() strips the
            # environment prefix and binds its adapter and credential.
            if segments[1:] == ["api", "alpha", "decisions"]:
                return True
        return False
