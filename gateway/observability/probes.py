"""Opt-in, bounded provider metadata reachability probes.

These probes use each provider adapter's existing ``models`` metadata
operation. They establish API endpoint reachability and credential acceptance;
they do not establish model inference readiness and never send inference.
"""
from __future__ import annotations

import os
import threading
import time
import urllib.error
from typing import Any, Optional


MIN_PROBE_INTERVAL_SECONDS = 60
MAX_PROBE_INTERVAL_SECONDS = 86_400
MAX_PROBE_ROUTES = 16
PROBE_TIMEOUT_SECONDS = 2.0


def configured_probe_interval() -> int:
    """Return the opt-in metadata probe period; zero means disabled."""
    raw = os.environ.get("LOCUS_PROVIDER_PROBE_INTERVAL_SECONDS", "").strip()
    if not raw:
        return 0
    try:
        interval = int(raw, 10)
    except (TypeError, ValueError):
        raise ValueError("LOCUS_PROVIDER_PROBE_INTERVAL_SECONDS must be an integer")
    if interval == 0:
        return 0
    if not MIN_PROBE_INTERVAL_SECONDS <= interval <= MAX_PROBE_INTERVAL_SECONDS:
        raise ValueError(
            "LOCUS_PROVIDER_PROBE_INTERVAL_SECONDS must be 0 or between "
            f"{MIN_PROBE_INTERVAL_SECONDS} and {MAX_PROBE_INTERVAL_SECONDS}"
        )
    return interval


class ProviderProbeScheduler:
    """One serial worker that probes at most 16 configured routes per cycle."""

    def __init__(self, runtime: Any, interval_seconds: int, *,
                 timeout_seconds: float = PROBE_TIMEOUT_SECONDS,
                 clock=time.time) -> None:
        if not MIN_PROBE_INTERVAL_SECONDS <= int(interval_seconds) <= MAX_PROBE_INTERVAL_SECONDS:
            raise ValueError("probe interval is outside its supported bounds")
        if not 0.1 <= float(timeout_seconds) <= PROBE_TIMEOUT_SECONDS:
            raise ValueError("probe timeout is outside its supported bounds")
        self.runtime = runtime
        self.interval_seconds = int(interval_seconds)
        self.timeout_seconds = float(timeout_seconds)
        self._clock = clock
        self._stop = threading.Event()
        self._thread: Optional[threading.Thread] = None
        # Fair-scheduling cursor: route offset keyed by generation identity.
        # A new generation restarts from the head of the route order; the
        # same generation resumes where the previous cycle stopped so no
        # sorted-prefix starves.
        self._cursor_key: Any = None
        self._cursor_offset = 0

    def start(self) -> None:
        if self._thread is not None:
            return
        self._thread = threading.Thread(
            target=self._run, name="locus-provider-metadata-probes", daemon=True)
        self._thread.start()

    def stop(self, timeout: float = 3.0) -> None:
        self._stop.set()
        thread = self._thread
        if thread is not None and thread is not threading.current_thread():
            thread.join(max(0.0, min(float(timeout), 3.0)))

    def run_once(self) -> int:
        """Run one bounded pass. Exposed for offline, mocked qualification."""
        generation = getattr(self.runtime, "generation", None)
        health = getattr(generation, "health_service", None)
        if generation is None or health is None:
            return 0
        config = getattr(generation, "config", None)
        environments = getattr(generation, "environments", {}) or {}
        provider_for_environment = getattr(config, "environment_providers", {}) or {}
        core_provider = getattr(config, "provider_id", "")
        adapters = getattr(generation, "environment_adapters", {}) or {}
        global_adapter = getattr(generation, "provider_adapter", None)
        try:
            from gateway.config import provider_for_environment as resolve_provider
            from gateway.credentials.resolution import (
                resolve_credential_binding, route_account_identity,
            )
            from gateway.credentials.route_state import route_status
            from gateway.providers.types import (
                CanonicalRequest, ProviderCredential, ProviderTarget,
            )
        except Exception:
            return 0

        routes = sorted(
            (str(environment), str(base_url))
            for environment, base_url in environments.items()
            if isinstance(environment, str) and isinstance(base_url, str)
        )
        observed = 0
        route_count = len(routes)
        if route_count == 0:
            return observed
        cursor_key = (getattr(generation, "generation", None), id(generation))
        if cursor_key != self._cursor_key:
            self._cursor_key = cursor_key
            self._cursor_offset = 0
        start = self._cursor_offset % route_count
        order = routes[start:] + routes[:start]
        consumed = 0
        for index, (environment, base_url) in enumerate(order):
            if self._stop.is_set() or getattr(self.runtime, "generation", None) is not generation:
                break
            try:
                provider = str(resolve_provider(config, environment) or
                               provider_for_environment.get(environment) or
                               core_provider)
            except Exception:
                provider = str(provider_for_environment.get(environment) or core_provider)
            try:
                account = str(route_account_identity(environment))
            except Exception:
                account = environment

            if index >= MAX_PROBE_ROUTES:
                self._report(health, environment, "capacity_limited",
                             "Probe route cap reached; this route was not contacted.",
                             configured=True)
                continue
            consumed += 1
            try:
                route = route_status(environment)
            except Exception:
                route = {"effective_enabled": False}
            if not route.get("effective_enabled", True):
                self._report(health, environment, "route_disabled",
                             "Route is disabled; no metadata request was sent.",
                             configured=True)
                continue

            adapter = adapters.get(environment) or global_adapter
            if adapter is None:
                self._report(health, environment, "unsupported",
                             "No registered provider adapter owns a metadata request for this route.",
                             configured=True)
                continue

            target = ProviderTarget(
                base_url=base_url, provider=provider, account=account)
            try:
                binding = resolve_credential_binding(
                    getattr(generation, "credential_manager", None),
                    provider, account, environment, str(core_provider),
                    allow_passthrough=False,
                )
            except Exception as exc:
                reason = ("Credential unavailable for metadata probe."
                          if type(exc).__name__ != "ManagedCredentialUnavailable"
                          else "No eligible gateway-managed credential is available for metadata probe.")
                self._report(health, environment, "credential_unavailable",
                             reason, configured=True)
                continue

            try:
                credential = ProviderCredential(
                    secret=binding.secret, provider=provider,
                    account=account, managed_route=True)
                request = adapter.build_request(
                    CanonicalRequest(endpoint="models"), target, credential)
                # A provider adapter's metadata capability is required to be
                # a body-free GET; do not let a future adapter change turn a
                # scheduled probe into inference or a mutation.
                if (str(getattr(request, "method", "")).upper() != "GET"
                        or bool(getattr(request, "body", b""))):
                    self._report(health, environment, "unsupported",
                                 "Provider metadata probe is not a body-free GET; no request was sent.",
                                 configured=True)
                    continue
                execution = adapter.send(request, timeout=self.timeout_seconds)
                response = getattr(execution, "response", None)
                status = int(getattr(response, "status", 0) or 0)
                if 200 <= status < 300:
                    probe_status = "reachable"
                    reason = f"Provider metadata endpoint responded (HTTP {status}); inference was not tested."
                elif status in (401, 403):
                    probe_status = "credential_rejected"
                    reason = f"Provider metadata endpoint rejected its credential (HTTP {status})."
                elif status == 429:
                    probe_status = "rate_limited"
                    reason = "Provider metadata endpoint rate limited the probe (HTTP 429)."
                elif status >= 500:
                    probe_status = "provider_error"
                    reason = f"Provider metadata endpoint returned HTTP {status}."
                elif status:
                    probe_status = "endpoint_error"
                    reason = f"Provider metadata endpoint returned HTTP {status}."
                else:
                    probe_status = "transport_error"
                    reason = "Provider metadata endpoint returned no HTTP status."
                self._report(health, environment, probe_status, reason,
                             configured=True, status_code=status or None)
                if response is not None:
                    stream = getattr(response, "stream", None)
                    close = getattr(stream, "close", None)
                    if callable(close):
                        try:
                            close()
                        except Exception:
                            # A cleanup failure does not negate an already
                            # observed HTTP status and must not leak details.
                            pass
                observed += 1
            except urllib.error.URLError as exc:
                reason = ("Provider metadata request timed out." if
                          isinstance(getattr(exc, "reason", None), TimeoutError)
                          else "Provider metadata transport failed.")
                self._report(health, environment, "transport_error", reason,
                             configured=True)
            except Exception:
                self._report(health, environment, "probe_error",
                             "Provider metadata probe failed before a verified response.",
                             configured=True)
            finally:
                lease = getattr(binding, "lease", None)
                if lease is not None:
                    try:
                        lease.release()
                    except Exception:
                        pass
        self._cursor_offset = (start + consumed) % route_count
        return observed

    def _report(self, health: Any, environment: str, status: str,
                reason: str, *, configured: bool,
                status_code: Optional[int] = None) -> None:
        try:
            health.report_provider_probe(
                environment, status, reason=reason,
                last_observed_at=self._clock(), configured=configured,
                status_code=status_code,
                stale_after_seconds=self.interval_seconds * 2,
            )
        except Exception:
            pass

    def _run(self) -> None:
        while not self._stop.is_set():
            try:
                self.run_once()
            except Exception:
                pass
            self._stop.wait(self.interval_seconds)
