"""Run the bound gateway server and release process-owned resources."""
from __future__ import annotations

import sys

from gateway.runtime.operator_control import start_operator_control
from gateway.runtime.application import GatewayApplication
from gateway.observability.probes import (
    ProviderProbeScheduler, configured_probe_interval,
)


def serve_gateway(
    config, handler, parser, *, runtime, credential_receiver, stop_receipt,
    server_factory, log_file_factory,
):
    """Create the listener, serve requests, and close runtime resources."""
    try:
        probe_interval = configured_probe_interval()
    except ValueError as exc:
        parser.error(str(exc))
    generation = getattr(runtime, "generation", None)
    health_service = getattr(generation, "health_service", None)
    if probe_interval and health_service is None:
        parser.error(
            "LOCUS_PROVIDER_PROBE_INTERVAL_SECONDS requires "
            "LOCUS_OPERATIONAL_VIEWS=1 (legacy aliases are supported)"
        )
    # The shared guard supplies classification, fingerprinting and the
    # wasted-work fuse. Bridges are created per logical request in _proxy().
    if config.log_enabled and config.log_file:
        try:
            try:
                log_sink = log_file_factory(
                    config.log_file,
                    max_bytes=int(getattr(config, "log_max_bytes", 0) or 0),
                    retention_days=int(getattr(config, "log_retention_days", 14) or 0),
                )
            except TypeError:
                log_sink = log_file_factory(config.log_file)
            if runtime is not None:
                runtime.request_log_sink = log_sink
            else:
                handler.log_file_handle = log_sink
        except OSError as exc:
            parser.error(f"unable to initialize required gateway telemetry log ({type(exc).__name__})")
    server = server_factory(
        (config.bind, config.port), handler,
        max_workers=config.max_inbound_connections,
        header_timeout=config.request_header_timeout,
    )
    server.application = GatewayApplication(runtime=runtime)
    print(f"Locus listening on {config.bind}:{config.port}")
    print(f"Upstream: {config.upstream}")
    print(f"Log: {config.log_file}")
    print(f"Status: http://{config.bind}:{config.port}/__locus_gateway_status")
    # Operator status/drain/stop control is a separate control-plane boundary.
    try:
        control_server = start_operator_control(
            config, handler, server, stop_receipt)
    except RuntimeError as exc:
        parser.error(str(exc))
    probe_scheduler = None
    try:
        if probe_interval:
            probe_scheduler = ProviderProbeScheduler(
                runtime, probe_interval)
            probe_scheduler.start()
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        if probe_scheduler is not None:
            probe_scheduler.stop()
        server.server_close()
        if control_server is not None:
            try:
                control_server.stop()
            except Exception:
                pass
        if credential_receiver is not None:
            credential_receiver.close()
        # The active generation owns the credential manager. The handler
        # field remains a compatibility fallback for legacy fixtures, but
        # shutdown closes the service published by the runtime that actually
        # served requests.
        active_generation = getattr(runtime, "generation", None)
        credential_manager = getattr(
            active_generation, "credential_manager", None)
        if runtime is None:
            credential_manager = getattr(handler, "credential_manager", None)
        if credential_manager is not None:
            try:
                credential_manager.close()
            except Exception as exc:
                print(
                    f"[locus] credential store close failed ({type(exc).__name__})",
                    file=sys.stderr,
                )
        if active_generation is not None:
            controllers = dict(
                getattr(active_generation, "controllers", None) or {})
        else:
            controllers = dict(
                getattr(handler, "admission_controllers", None) or {})
        for controller in controllers.values():
            controller.close()
        log_sink = (getattr(runtime, "request_log_sink", None)
                    if runtime is not None else
                    getattr(handler, "log_file_handle", None))
        if log_sink:
            log_sink.close()
