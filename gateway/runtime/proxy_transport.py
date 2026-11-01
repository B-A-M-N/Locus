"""Request-body, route-auth, and downstream-connection helpers."""
from __future__ import annotations

import json
import select
import socket
import time
from typing import List, Optional, Tuple

from gateway.providers import ProviderAdapter, ProviderUnavailableError
from gateway.streaming import _resolve_route_adapter


class ProxyTransportMixin:
    def _collect_downstream_secrets(self, upstream_api_key: str) -> Tuple[str, ...]:
        """Collect the secret VALUES that must not cross the client boundary.

        See ``gateway.security.secrets`` for why value-based redaction is
        required: the upstream can echo a credential the gateway sent it,
        under an arbitrary header name or inside a body. Only values this
        request actually sent upstream (plus the gateway's own configured
        secrets as defense in depth) are collected — never the client's
        unforwarded input. Empty values are ignored by the redaction
        helpers.
        """
        secrets: List[str] = [upstream_api_key]
        if not upstream_api_key:
            # Pass-through mode: the client's own credential headers ARE the
            # upstream credential (build_outbound_headers keeps them only
            # when no managed key is set), so they can be echoed too. Both
            # the raw header value and, for "scheme credentials" shaped
            # values (RFC 9110), the bare credentials part are collected —
            # an upstream that echoes the token omits the scheme.
            for header_name in ("Authorization", "X-Api-Key"):
                value = self.headers.get(header_name, "")
                secrets.append(value)
                parts = value.split(" ", 1)
                if len(parts) == 2 and parts[0] and parts[1]:
                    secrets.append(parts[1])
        for credential in self.config.client_credentials:
            secrets.append(credential.secret)
        secrets.append(self.config.status_api_key)
        return tuple(secrets)

    def _route_adapter(self) -> Optional[ProviderAdapter]:
        """The provider adapter for THIS request's route environment.

        Resolution order: the per-environment map
        (``GatewayHandler.environment_adapters``, built once at startup from
        FI_GW_ENVIRONMENT_PROVIDERS), then the global
        FI_GW_PROVIDER_ADAPTER binding, then None. Never raises: a missing
        route (test doubles, control-plane paths) falls through to the
        global binding via the module-level ``_resolve_route_adapter``.
        """
        return _resolve_route_adapter(self)

    def _outbound_auth_scheme(self) -> str:
        """The outbound credential scheme for this request's provider.

        OPT-IN: with no adapter bound for the request's route (the default)
        this returns the historical "bearer" and build_outbound_headers
        behaves exactly as before. When an adapter IS bound — globally via
        FI_GW_PROVIDER_ADAPTER, or for the route's own environment via
        FI_GW_ENVIRONMENT_PROVIDERS (``_route_adapter``) — the ADAPTER owns
        the scheme (gateway.providers.base.AuthScheme -> plain string,
        because gateway.security is a leaf and must not import the provider
        package). A bound adapter whose capabilities() raises is a
        FAIL-CLOSED configuration/provider defect: substituting the historical
        default for a configured provider is unsafe, so
        ProviderUnavailableError is raised instead of downgrading the
        credential (see below). With no adapter bound (the explicitly
        configured legacy passthrough route) the historical default is
        retained."""
        adapter = _resolve_route_adapter(self)
        if adapter is None:
            return "bearer"
        try:
            scheme = adapter.capabilities().auth_scheme
        except Exception as exc:
            raise ProviderUnavailableError(
                f"provider adapter {type(adapter).__name__} cannot supply "
                f"its auth scheme ({type(exc).__name__}); refusing to "
                f"substitute a default scheme for a configured provider"
            ) from exc
        value = getattr(scheme, "value", scheme)
        if not value:
            raise ProviderUnavailableError(
                f"provider adapter {type(adapter).__name__} declares no "
                f"auth scheme; refusing to substitute a default scheme "
                f"for a configured provider"
            )
        return str(value)

    def _read_body(self) -> Optional[bytes]:
        transfer_encoding = self.headers.get("Transfer-Encoding", "").strip().lower()
        if transfer_encoding:
            self.close_connection = True
            self.send_error(400, "chunked request bodies are not supported")
            return None
        raw_length = self.headers.get("Content-Length")
        if raw_length is None:
            self.close_connection = True
            self.send_error(411, "Content-Length required")
            return None
        try:
            length = int(raw_length)
        except (TypeError, ValueError):
            self.close_connection = True
            self.send_error(400, "invalid Content-Length")
            return None
        if length < 0:
            self.close_connection = True
            self.send_error(400, "invalid Content-Length")
            return None
        if length > self.config.max_body_size:
            self.close_connection = True
            self.send_error(413, "request body too large")
            return None
        body_parts = []
        remaining = length
        deadline = time.monotonic() + self.config.request_body_timeout
        try:
            while remaining:
                time_left = deadline - time.monotonic()
                if time_left <= 0:
                    raise TimeoutError("request body deadline exceeded")
                self.connection.settimeout(time_left)
                # read1 returns available bytes without waiting to fill the
                # requested length, allowing the aggregate deadline to be
                # rechecked between slow upload fragments.
                read1 = getattr(self.rfile, "read1", self.rfile.read)
                chunk = read1(remaining)
                if not chunk:
                    self.close_connection = True
                    return None
                body_parts.append(chunk)
                remaining -= len(chunk)
        except (TimeoutError, socket.timeout):
            self.close_connection = True
            try:
                self.send_error(408, "request body read timeout")
            except (OSError, ValueError):
                pass
            return None
        finally:
            try:
                self.connection.settimeout(self.config.request_header_timeout)
            except OSError:
                pass
        body = b"".join(body_parts)
        if len(body) != length:
            self.close_connection = True
            return None
        return body

    def _extract_model(self, body: bytes) -> str:
        try:
            request = json.loads(body)
        except (json.JSONDecodeError, UnicodeDecodeError):
            return ""
        model = request.get("model") if isinstance(request, dict) else ""
        return model if isinstance(model, str) else ""

    @staticmethod
    def _extract_stream_requested(body: bytes) -> bool:
        """Return only the stream flag; never retain or log visual input data."""
        try:
            request = json.loads(body)
        except (json.JSONDecodeError, UnicodeDecodeError):
            return False
        return isinstance(request, dict) and request.get("stream") is True

    def _client_is_disconnected(self) -> bool:
        """Check for a closed downstream socket without consuming request data."""
        return self._client_disconnect_kind() != "connected"

    def _client_disconnect_kind(self) -> str:
        """Classify the settled downstream shutdown without consuming data.

        Returns one of "connected", "orderly_close", "reset_or_error",
        or "unknown". An orderly FIN after fully-relayed output means the
        bytes reached the peer (TCP delivers pre-FIN data reliably);
        a reset may have destroyed them, so it stays a failure signal.
        "unknown" preserves the legacy fail-closed reading when the
        socket itself is unusable.
        """
        connection = getattr(self, "connection", None)
        if connection is None:
            return "unknown"
        try:
            readable, _, _ = select.select([connection], [], [], 0)
            if not readable:
                return "connected"
            try:
                data = connection.recv(1, socket.MSG_PEEK)
            except (BlockingIOError, InterruptedError):
                return "connected"
            except OSError:
                # Reset or otherwise failed peer: the client is gone,
                # not merely busy. (An RST surfaces here as
                # ConnectionResetError, not as empty bytes.)
                return "reset_or_error"
            # PEEK data means the peer sent something (still alive);
            # empty bytes mean an orderly FIN with nothing left to read.
            return "orderly_close" if data == b"" else "connected"
        except TypeError:
            # Some embedded handlers and tests expose a transport sentinel
            # that is not selectable. Lack of a file descriptor is missing
            # evidence, not proof that the peer reset the connection.
            return "unknown"
        except (OSError, ValueError):
            return "reset_or_error"

