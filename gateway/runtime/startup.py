"""Validate configuration and publish the initial executable runtime."""

from __future__ import annotations

import json
import sys
from typing import Any

from gateway.guard import (
    GUARD_ENABLED, GuardUnavailableError, ensure_guard_available,
)
from gateway.config import validate_gateway_config
from gateway.providers import UnknownProviderError
from gateway.runtime.deployment_identity import (
    build_deployment_receipt, startup_build_identity,
)
from gateway.runtime.composition import build_runtime, publish_runtime_to_handler
from gateway.runtime.composition_helpers import (
    admission_policy_snapshot, effective_config_manifest, fingerprint_manifest,
)


def initialize_gateway_runtime(config: Any, handler: Any, parser: Any) -> None:
    """Validate and install startup bindings, then emit the receipt record."""
    try:
        endpoint_id = validate_gateway_config(config)
    except ValueError as exc:
        parser.error(str(exc))

    if config.fuse_enabled and not GUARD_ENABLED:
        parser.error(
            "FI_GW_FUSE is enabled but runaway_guard is unavailable; install it "
            "or explicitly disable the fuse"
        )
    try:
        guard_record = ensure_guard_available()
    except GuardUnavailableError as exc:
        parser.error(str(exc))
    print(
        f"[fi-gateway] guard source={guard_record.get('source')} "
        f"digest={(guard_record.get('digest') or 'none')[:12]}",
        file=sys.stderr,
    )
    print(
        f"[fi-gateway] provider={config.provider_id} endpoint={endpoint_id}",
        file=sys.stderr,
    )

    try:
        runtime = build_runtime(config, source="startup")
    except UnknownProviderError as exc:
        parser.error(str(exc))
    publish_runtime_to_handler(runtime, handler)

    build_commit, code_identity = startup_build_identity()
    handler.build_commit = build_commit
    handler.code_identity = code_identity
    controllers = runtime.generation.controllers
    admission_limits = admission_policy_snapshot(controllers)
    config_manifest = effective_config_manifest(config, controllers)
    config_manifest["runtime_generation"] = int(
        getattr(runtime.generation, "generation", 0) or 0)
    config_fingerprint = fingerprint_manifest(config_manifest)
    receipt = build_deployment_receipt(
        commit=build_commit,
        code_identity=code_identity,
        config_fingerprint=config_fingerprint,
        guard_source=str(guard_record.get("source") or ""),
        guard_digest=guard_record.get("digest"),
    )
    handler.deployment_receipt = dict(receipt)
    startup_record = {
        "admission_limits": admission_limits,
        "config_manifest": config_manifest,
        "event": "gateway_startup",
        "deployed_commit": build_commit,
        "code_identity": code_identity,
        "config_fingerprint": config_fingerprint,
        "release_id": receipt["release_id"],
        "dependency_revision": receipt["dependency_revision"],
        "guard_source": receipt["guard_source"],
        "guard_digest": receipt["guard_digest"],
        "pid": receipt["pid"],
        "startup_time": receipt["startup_time"],
        "runtime_generation": int(
            getattr(runtime.generation, "generation", 0) or 0),
        "shared_admission": any(
            getattr(controller, "shared_budget", None) is not None
            for controller in controllers.values()
        ),
    }
    print(json.dumps(startup_record, sort_keys=True), file=sys.stderr)
