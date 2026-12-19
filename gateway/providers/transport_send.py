"""Provider request dispatch under isolated transport policy."""
from __future__ import annotations

import urllib.error
import urllib.request


class ProviderSendMixin:
    """Shared validated HTTP dispatch behavior for provider adapters."""

    def send(
        self,
        request: ProviderRequest,
        *,
        timeout: float = 60.0,
        transport_backend: str = "python",
        vector_socket: str = "",
        vector_expected_uid: int | None = None,
        transport_context: object = None,
    ) -> Execution:
        """Send one serialized request under the adapter's transport policy.

        When ``transport_backend`` is ``"vector"`` or ``"shadow"`` (pinned by
        the serving ``RuntimeGeneration``), delegates through
        :func:`gateway.providers.transport_backend.select_transport_backend`.
        Never falls back to Python after a possibly dispatched Vector attempt.
        """
        backend_name = str(transport_backend or "python").strip().lower()
        if backend_name in {"vector", "shadow"} and transport_context is not None:
            from gateway.providers.transport_backend import select_transport_backend
            backend = select_transport_backend(
                backend_name,
                adapter=self,
                vector_socket=vector_socket,
                expected_uid=vector_expected_uid,
            )
            return backend.execute(request, context=transport_context)
        from gateway.providers.base import (
            Execution, PreDispatchValidationError, ProviderResponse,
            _DIRECT_CONNECTION_POOL, _connection_reuse_enabled,
            _credential_connection_fingerprint,
            _insecure_upstream_auth_permitted, _is_loopback_host,
            _loopback_plaintext_permitted, build_isolated_opener,
            classify_transport_failure,
        )
        policy = self.transport_policy()
        execution = Execution(provider=self.name, request=request)
        transport_timings = {"connection_reused": False}
        parsed = urllib.request.urlsplit(request.url)
        if parsed.scheme not in {"http", "https"} or not parsed.hostname:
            raise PreDispatchValidationError(
                "upstream must be an HTTP(S) URL with a hostname")
        if parsed.username is not None or parsed.password is not None:
            raise PreDispatchValidationError(
                "credential-bearing upstream URLs are not allowed")
        if parsed.scheme == "http" and not policy.allow_http:
            # P1-04: a strict HTTPS-only adapter refuses plaintext, and a
            # loopback destination does not override the adapter's own
            # transport policy. The single explicit exception is an
            # operator-pinned loopback-plaintext policy for local
            # test/sidecar fixtures (FI_GW_ALLOW_LOOPBACK_HTTP=1);
            # without it the refusal happens here with zero upstream
            # contact. Matches the forward_via_adapter refusal, which
            # has no implicit carve-out.
            if not _loopback_plaintext_permitted(parsed.hostname or ""):
                raise PreDispatchValidationError(
                    f"{self.name}: plain-text HTTP upstream is not allowed "
                    "by transport policy (set LOCUS_ALLOW_LOOPBACK_HTTP=1 "
                    "to permit loopback cleartext explicitly)"
                )
        if parsed.scheme == "http":
            # P0-08: a credential-bearing plaintext upstream requires
            # explicit operator opt-in, else it is refused pre-dispatch
            # with zero upstream contact. The loopback carve-out above
            # stays the only trusted-plaintext case. Mirrors the
            # install-time config refusal
            # (FI_GW_ALLOW_INSECURE_UPSTREAM_AUTH). Generation-pinned:
            # the in-flight attempt uses the pinned snapshot, never a
            # live environment flip mid-attempt.
            if not _is_loopback_host(parsed.hostname or ""):
                lowered = {str(k).lower() for k in (request.headers or {})}
                carries_credential = bool(
                    lowered & {"authorization", "x-api-key"}
                )
                if (carries_credential
                        and not _insecure_upstream_auth_permitted()):
                    raise PreDispatchValidationError(
                        f"{self.name}: credential-bearing plain-text HTTP "
                        "upstream requires LOCUS_ALLOW_INSECURE_UPSTREAM_AUTH=1"
                    )
        reuse_connections = (
            _connection_reuse_enabled(self.name)
            and not policy.follow_redirects
            and not policy.use_environment_proxies
        )
        if reuse_connections:
            headers = {
                key: value for key, value in request.headers.items()
                if str(key).lower() not in {"connection", "proxy-connection"}
            }
        elif not policy.follow_redirects:
            headers = dict(request.headers)
            headers["Connection"] = "close"
        else:  # pragma: no cover - no adapter ships follow_redirects today
            headers = dict(request.headers)
        http_request = urllib.request.Request(
            request.url,
            data=request.body if request.body else None,
            method=request.method,
            headers=headers,
        )
        if reuse_connections:
            scope = tuple(request.connection_scope or ())
            scope += (self.name, _credential_connection_fingerprint(
                request.headers))
            status, headers_map, body, stream, raw_handle = (
                _DIRECT_CONNECTION_POOL.request(
                    request, timeout, isolation_scope=scope,
                    transport_timings=transport_timings))
            execution.response = ProviderResponse(
                status=status, headers=headers_map, body=body, stream=stream,
                transport_timings=dict(transport_timings))
            execution.raw_handle = raw_handle
            return execution
        opener = build_isolated_opener(transport_timings)
        try:
            response = opener.open(http_request, timeout=timeout)
        except urllib.error.HTTPError as exc:
            body = exc.read(65_536) if exc.fp else b""
            # Lowercase keys match the legacy _forward contract: every
            # internal consumer reads normalized names and the relayed
            # wire bytes carry the same casing as the legacy path.
            headers_map = {str(k).lower(): str(v) for k, v in (exc.headers or {}).items()}
            if 300 <= exc.code < 400:
                # P0-08: redirects are refused, never followed, and the
                # Location is dropped at transport so it cannot be
                # relayed downstream across a route boundary (mirrors
                # normalize_upstream_open, which drops body AND Location).
                # The dropped body must not leave framing headers behind:
                # a stale Content-Length would read as a truncated body
                # downstream (retryable transport failure) instead of the
                # terminal redirect refusal, repeating the refused dispatch.
                headers_map.pop("location", None)
                headers_map.pop("content-length", None)
                headers_map.pop("transfer-encoding", None)
                body = b""
            execution.response = ProviderResponse(
                status=exc.code, headers=headers_map, body=body, stream=None,
                transport_timings=dict(transport_timings),
            )
            exc.close()
            return execution
        except (urllib.error.URLError, OSError, TimeoutError) as exc:
            # The isolated urllib path is the production default. Preserve
            # bounded, content-free transport facts here so the attempt and
            # request logs can distinguish timeout/reset classes without
            # recording exception text, URLs, headers, or credentials.
            phase = transport_timings.pop("failure_phase", "unknown")
            diagnostic = classify_transport_failure(
                getattr(exc, "reason", exc), phase=phase, reused=False)
            if isinstance(exc, urllib.error.URLError):
                try:
                    exc._gw_transport_diagnostic = diagnostic
                    exc._gw_transport_timings = dict(transport_timings)
                except (AttributeError, TypeError):
                    wrapped = urllib.error.URLError(exc.reason)
                    wrapped._gw_transport_diagnostic = diagnostic
                    wrapped._gw_transport_timings = dict(transport_timings)
                    raise wrapped from exc
                raise
            wrapped = urllib.error.URLError(exc)
            wrapped._gw_transport_diagnostic = diagnostic
            wrapped._gw_transport_timings = dict(transport_timings)
            raise wrapped from exc
        headers_map = {str(k).lower(): str(v) for k, v in response.headers.items()}
        if 300 <= int(getattr(response, "status", 0) or 0) < 400:
            # Same refusal on the non-error path: no Location survives
            # for a downstream relay, and no framing header may claim
            # the dropped body (see above).
            headers_map.pop("location", None)
            headers_map.pop("content-length", None)
            headers_map.pop("transfer-encoding", None)
        execution.response = ProviderResponse(
            status=response.status, headers=headers_map, body=b"", stream=response,
            transport_timings=dict(transport_timings),
        )
        execution.raw_handle = response
        return execution

