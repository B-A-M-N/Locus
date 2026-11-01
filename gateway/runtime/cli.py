"""Command-line startup orchestration for the gateway runtime."""

from __future__ import annotations

import argparse
import os
import signal
import sys
import threading

from gateway.config import (
    ConfigFileError, GatewayConfig, active_generation_config,
    build_config_from_file,
)
from gateway.environment import gateway_env
from gateway.runtime.composition import (
    RuntimePublicationError,
    record_startup_source,
)
from gateway.runtime.serve import serve_gateway
from gateway.runtime.startup import initialize_gateway_runtime


def _credential_rotation_requires_validation(handler) -> bool:
    """Read the active generation's managed-credential rotation policy."""
    active_config = active_generation_config(handler)
    return (
        getattr(active_config, "security_profile", "compatibility")
        == "hardened"
        and not getattr(
            active_config,
            "allow_unverified_credential_rotation",
            False,
        )
    )


def run_gateway_cli(
    handler,
    *,
    reload_config,
    server_factory,
    log_file_factory,
    stop_receipt,
    log_path_factory,
    argv=None,
):
    """Parse process options, initialize runtime, then start serving."""
    parser = argparse.ArgumentParser(description="Locus local inference gateway")
    parser.add_argument("--port", type=int, default=None,
                        help="port to listen on (default: 18769)")
    parser.add_argument("--bind", default=None,
                        help="local address to listen on (default: 127.0.0.1)")
    parser.add_argument("--upstream", default=None,
                        help="inference service URL")
    parser.add_argument("--log-file", default=None,
                        help="where to save request diagnostics")
    parser.add_argument(
        "--config", default=None,
        help="TOML settings file; values override LOCUS_* environment "
        "settings, and command-line options override the file",
    )
    args = parser.parse_args(argv)

    if args.config is not None:
        try:
            config = build_config_from_file(args.config)
        except ConfigFileError as exc:
            parser.error(str(exc))
    else:
        config = GatewayConfig.from_env()
    for key in ("port", "bind", "upstream", "log_file"):
        value = getattr(args, key)
        if value is not None:
            setattr(config, key, value)
    if not config.log_file:
        config.log_file = log_path_factory()
        os.makedirs(os.path.dirname(config.log_file), mode=0o700, exist_ok=True)

    handler.startup_config_source = record_startup_source(
        kind="toml" if args.config is not None else "env",
        path=args.config,
        cli={
            key: value for key, value in (
                ("port", args.port), ("bind", args.bind),
                ("upstream", args.upstream), ("log_file", args.log_file),
            ) if value is not None
        },
    )

    initialize_gateway_runtime(config, handler, parser)
    credential_receiver = None
    credential_socket = (gateway_env("CREDENTIAL_SOCKET", "") or "").strip()
    if credential_socket:
        if handler.credential_manager is None:
            parser.error(
                "FI_GW_CREDENTIAL_SOCKET requires FI_GW_CREDENTIAL_MANAGER=1"
            )
        raw_uids = (gateway_env("CREDENTIAL_UIDS", "") or "").strip()
        try:
            allowed_uids = {
                int(item.strip(), 10) for item in raw_uids.split(",")
                if item.strip()
            }
            if not allowed_uids or any(uid < 0 for uid in allowed_uids):
                raise ValueError("empty or negative UID list")
            from gateway.credentials.recipient import CredentialRecipient

            def _require_provider_validation():
                return _credential_rotation_requires_validation(handler)

            credential_receiver = CredentialRecipient(
                handler.credential_manager, credential_socket, allowed_uids,
                require_provider_validation=_require_provider_validation,
            )
        except Exception as exc:
            parser.error(
                "unable to start the credential recipient socket "
                f"({type(exc).__name__})"
            )

    if handler.config_manager is not None:
        def _on_sighup(signum, frame):
            def _worker():
                try:
                    result = reload_config()
                    if result is None:
                        return
                    previous, new_generation = result
                    print(
                        f"[fi-gateway] SIGHUP: configuration generation "
                        f"{previous} -> {new_generation}", file=sys.stderr,
                    )
                except Exception as exc:
                    if isinstance(exc, RuntimePublicationError):
                        print(
                            "[fi-gateway] SIGHUP installed generation "
                            f"{exc.generation}, but required publication "
                            "effects failed; dispatch is blocked until a "
                            f"successful reload ({', '.join(exc.effects)})",
                            file=sys.stderr,
                        )
                    else:
                        print(
                            "[fi-gateway] SIGHUP reload rejected; previous "
                            f"generation remains active ({exc})",
                            file=sys.stderr,
                        )

            threading.Thread(
                target=_worker, name="sighup-reload", daemon=True,
            ).start()

        if hasattr(signal, "SIGHUP"):
            signal.signal(signal.SIGHUP, _on_sighup)

    serve_gateway(
        config, handler, parser,
        credential_receiver=credential_receiver,
        stop_receipt=stop_receipt,
        server_factory=server_factory,
        log_file_factory=log_file_factory,
    )
