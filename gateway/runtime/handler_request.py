"""Request routing, path validation, and client-facing errors."""
from __future__ import annotations

import json
import logging
import socket
import threading
from typing import Optional

from gateway.admission import AdmissionController
from gateway.config import (
    GatewayConfig, RouteContext, RouteResolutionError, active_generation_config,
    resolve_route,
)
from gateway.runtime.handler_edge_gate import (
    GatewayEdgeGateMixin,
    _log_unsupported_http_method,
)

logger = logging.getLogger("locus")

__all__ = ["GatewayRequestMixin", "_log_unsupported_http_method"]

_LEGACY_GATEWAY_CONTROL_PATHS = {
    "/__fi_gateway_status": "/__locus_gateway_status",
    "/__fi_gateway_health": "/__locus_gateway_health",
    "/__fi_gateway_liveness": "/__locus_gateway_liveness",
    "/__fi_gateway_readiness": "/__locus_gateway_readiness",
    "/__fi_gateway_credentials": "/__locus_gateway_credentials",
    "/__fi_gateway_reload": "/__locus_gateway_reload",
    "/__fi_gateway_credentials/rotate": "/__locus_gateway_credentials/rotate",
    "/__fi_gateway_credentials/create": "/__locus_gateway_credentials/create",
    "/__fi_gateway_route": "/__locus_gateway_route",
}


def _canonical_control_path(path: str) -> str:
    """Map the established FI control paths onto their Locus names."""
    return _LEGACY_GATEWAY_CONTROL_PATHS.get(path, path)


def _is_valid_batch_job_id(value: str) -> bool:
    """A batch job id is a single, bounded, URL-safe token.

    Job ids are gateway-generated (uuid4 hex by default) but the validator
    stays permissive within a safe alphabet so operator-assigned ids remain
    possible; a value containing a path separator is always rejected so it
    cannot smuggle a nested route.
    """
    return bool(value) and len(value) <= 128 and "/" not in value \
        and all(ch.isalnum() or ch in "._-" for ch in value)


class GatewayRequestMixin(GatewayEdgeGateMixin):
    def _new_request_coordinator(self):
        """Construct the request service with its serving application bound.

        A directly invoked handler fixture has no server application and
        keeps the coordinator's legacy binding-adoption behavior.
        """
        from gateway.runtime.coordinator import RequestCoordinator

        application = getattr(
            getattr(self, "server", None), "application", None)
        if application is None:
            return RequestCoordinator(self)
        return RequestCoordinator(self, application=application)

    def handle_one_request(self):
        """Run one keep-alive request inside a clean request scope."""
        from gateway.runtime.coordinator import RequestCoordinator

        missing = object()
        binding_names = ("config",) + tuple(
            RequestCoordinator._PINNED_BINDINGS)
        previous_bindings = {
            name: self.__dict__.get(name, missing) for name in binding_names
        }
        self._reset_request_local_state()
        try:
            self._handle_one_request()
        finally:
            self._reset_request_local_state()
            for name, value in previous_bindings.items():
                if value is missing:
                    self.__dict__.pop(name, None)
                else:
                    self.__dict__[name] = value

    def _reset_request_local_state(self) -> None:
        """Clear fields written by one request before the next can run."""
        self.active_route = None
        self._request_generation = None
        self.route_error = None
        self.guard_bridge = None
        self._proxy_entry_monotonic = 0.0
        self._proxy_entry_to_admission_ms = None
        self._proxy_admission_return_monotonic = 0.0
        self.path = ""
        self.headers = None
        self.raw_requestline = b""
        self.requestline = ""
        self.request_version = ""
        self.command = ""

    def _handle_one_request(self):
        """Apply one aggregate deadline to the request line and all headers."""
        timed_out = threading.Event()

        def interrupt_header_read():
            timed_out.set()
            try:
                self.connection.shutdown(socket.SHUT_RD)
            except OSError:
                pass

        # The HTTP parser runs before the request coordinator pins its plan,
        # so resolve the active serving generation here instead of trusting
        # the handler's startup-time config mirror.
        config = active_generation_config(self)
        deadline = max(0.1, float(config.request_header_timeout))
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
            if not self._validate_request_envelope():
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
        active_route = getattr(self, "active_route", None)
        if active_route is not None:
            return active_route
        return RouteContext(
            environment=self.config.provider_id,
            upstream_root=self.config.upstream,
            forwarded_path=self.path,
        )


    def _select_route(self, config: Optional[GatewayConfig] = None
                      ) -> Optional[RouteContext]:
        """Resolve this request's environment, or None when it is unknown.

        Selection is by local path prefix only: an explicit environment prefix
        that is not configured returns None so the caller fails locally. No
        request header influences this, so a client cannot relabel a request
        into another environment. Request planning passes its pinned config;
        the handler mirror remains a compatibility fallback for direct callers.
        """
        try:
            route = resolve_route(
                self.path, config if config is not None else self.config)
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
        error = getattr(self, "route_error", None) or RouteResolutionError(
            "", "unknown environment (unresolved)"
        )
        body = json.dumps(
            {
                "error": {
                    "type": "invalid_request_error",
                    "code": "unknown_environment",
                    "message": (
                        f"Unknown FreeInference environment "
                        f"{error.environment!r}. Configure it with LOCUS_UPSTREAMS "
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
        from gateway.runtime.request_admission_binding import controller_for_route

        return controller_for_route(self, route)


    def _ctl(self) -> AdmissionController:
        """Admission controller for the route and generation being served."""
        from gateway.runtime.request_admission_binding import (
            active_controller,
            bound_route_controller,
        )

        if (getattr(self, "_request_generation", None) is not None
                and getattr(self, "active_route", None) is not None):
            return bound_route_controller(self)
        return active_controller(self)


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
        path = _canonical_control_path(self.path.split("?", 1)[0])
        if path == "/__locus_gateway_status":
            self._handle_status()
        elif path == "/__locus_gateway_capacity":
            self._handle_capacity()
        elif path == "/__locus_gateway_health":
            self._handle_health()
        elif path == "/__locus_gateway_liveness":
            self._handle_liveness()
        elif path == "/__locus_gateway_readiness":
            self._handle_readiness()
        elif path == "/__locus_gateway_credentials":
            self._handle_credentials(rotate=False)
        elif path == "/__locus_gateway_opencode_go_usage":
            self._handle_opencode_go_usage()
        elif path == "/__locus_gateway_opencode_catalog":
            self._handle_opencode_catalog()
        elif path == "/__locus_gateway_client_keys":
            self._handle_client_api_keys("list")
        elif path == "/__locus_gateway_batches":
            self._handle_batch_control_list()
        elif path.startswith("/__locus_gateway_batches/"):
            job_id = path[len("/__locus_gateway_batches/"):]
            if not _is_valid_batch_job_id(job_id):
                self.send_error(404, "not found")
                return
            self._handle_batch_control_detail(job_id)
        elif path.startswith("/v1/batches/"):
            job_id = path[len("/v1/batches/"):]
            if not _is_valid_batch_job_id(job_id):
                self.send_error(404, "not found")
                return
            self._handle_batch_get(job_id)
        elif path == "/muse-code/models":
            self._handle_muse_catalog()
        elif (path.endswith("/v1/models")
              or path.endswith("/anthropic/v1/models")):
            prepared = self._handle_scoped_provider_model_catalog()
            if prepared is True:
                return
            self._proxy(method="GET", pre_resolved=prepared)
        elif self._is_proxy_path(path):
            self._proxy(method="GET")
        else:
            self.send_error(404, "not found")


    def do_POST(self):
        if not self._is_origin_form_target():
            self._send_invalid_target()
            return
        path = _canonical_control_path(self.path.split("?", 1)[0])
        if path == "/v1/batches":
            self._handle_batch_submit()
        elif path == "/__locus_gateway_batches/submit":
            self._handle_batch_control_submit()
        elif path.startswith("/__locus_gateway_batches/"):
            job_id = path[len("/__locus_gateway_batches/"): -len("/cancel")] \
                if path.endswith("/cancel") else path[len("/__locus_gateway_batches/"):]
            if not path.endswith("/cancel") or not _is_valid_batch_job_id(job_id):
                self.send_error(404, "not found")
                return
            self._handle_batch_control_cancel(job_id)
        elif path.startswith("/v1/batches/") and path.endswith("/cancel"):
            job_id = path[len("/v1/batches/"): -len("/cancel")]
            if not _is_valid_batch_job_id(job_id):
                self.send_error(404, "not found")
                return
            self._handle_batch_cancel(job_id)
        elif path == "/responses":
            # Muse's endpoint transport uses the origin path for Responses,
            # while this gateway's public OpenAI-compatible surface is /v1.
            # Canonicalize at the edge so every existing auth, model routing,
            # session, accounting, and receipt stage remains shared.
            query = self.path[len(path):]
            self.path = "/v1/responses" + query
            self._proxy(method="POST")
        elif self._is_proxy_path(path):
            self._proxy(method="POST")
        elif path == "/__locus_gateway_reload":
            self._handle_reload()
        elif path == "/__locus_gateway_opencode_catalog/sync":
            self._handle_opencode_catalog(sync=True)
        elif path == "/__locus_gateway_credentials/rotate":
            self._handle_credentials(rotate=True)
        elif path == "/__locus_gateway_credentials/create":
            self._handle_credentials(create=True)
        elif path == "/__locus_gateway_credentials/reconcile":
            self._handle_credentials(reconcile=True)
        elif path == "/__locus_gateway_client_keys/create":
            self._handle_client_api_keys("create")
        elif path == "/__locus_gateway_client_keys/preview_create":
            self._handle_client_api_keys("preview_create")
        elif path == "/__locus_gateway_client_keys/stage_rotate":
            self._handle_client_api_keys("stage_rotate")
        elif path == "/__locus_gateway_client_keys/rotate":
            self._handle_client_api_keys("rotate")
        elif path == "/__locus_gateway_client_keys/revoke":
            self._handle_client_api_keys("revoke")
        elif path == "/__locus_gateway_client_keys/retire_rotation":
            self._handle_client_api_keys("retire_rotation")
        elif path == "/__locus_gateway_route":
            self._handle_route_policy()
        else:
            self.send_error(404, "not found")


    def _send_client_error(self, status: int, code: str, message: str,
                           *, extra_headers=None) -> None:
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
            for name, value in (extra_headers or {}).items():
                self.send_header(str(name), str(value))
            self.send_header("Connection", "close")
            self.end_headers()
            self.wfile.write(body)
        except Exception:
            # Client already went away; nothing further to report.
            pass
        self.close_connection = True


    # Edge-target gate methods (_is_origin_form_target, _send_invalid_target,
    # _send_unsupported_method, _is_proxy_path) live on GatewayEdgeGateMixin.
