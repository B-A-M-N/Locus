"""Validate configuration and publish the initial executable runtime."""

from __future__ import annotations

import json
import sys
from typing import Any

from gateway.guard import (
    GUARD_ENABLED, GuardUnavailableError, ensure_guard_available,
)
from gateway.config import validate_gateway_config
from gateway.admission import (
    DRAIN_ORIGIN_STARTUP, DRAIN_REASON_START_PAUSED, annotate_gateway_drain,
    set_gateway_draining,
)
from gateway.environment import gateway_env
from gateway.providers import UnknownProviderError
from gateway.runtime.deployment_identity import (
    build_deployment_receipt, runtime_credential_provenance,
    startup_build_identity,
)
from gateway.runtime.composition import build_runtime, publish_runtime_to_handler
from gateway.runtime.composition_helpers import (
    admission_policy_snapshot, effective_config_manifest, fingerprint_manifest,
)


def configure_startup_admission() -> bool:
    """Seed the existing process-wide admission authority before serving."""
    requested = gateway_env("LOCUS_START_PAUSED", "0").strip() == "1"
    if requested:
        set_gateway_draining(
            True, origin=DRAIN_ORIGIN_STARTUP,
            reason_code=DRAIN_REASON_START_PAUSED)
    return requested


def initialize_gateway_runtime(config: Any, handler: Any, parser: Any) -> Any:
    """Validate and install startup bindings, then return the runtime owner."""
    try:
        endpoint_id = validate_gateway_config(config)
    except ValueError as exc:
        parser.error(str(exc))

    if config.fuse_enabled and not GUARD_ENABLED:
        parser.error(
            "LOCUS_FUSE is enabled but runaway_guard is unavailable; install it "
            "or explicitly disable the fuse"
        )
    try:
        guard_record = ensure_guard_available()
    except GuardUnavailableError as exc:
        parser.error(str(exc))
    print(
        f"[locus] guard source={guard_record.get('source')} "
        f"digest={(guard_record.get('digest') or 'none')[:12]}",
        file=sys.stderr,
    )
    print(
        f"[locus] provider={config.provider_id} endpoint={endpoint_id}",
        file=sys.stderr,
    )

    # Set the existing admission authority before controllers are constructed
    # and before the listener can accept a request. This survives the startup
    # window without introducing a second drain owner.
    start_paused = configure_startup_admission()

    try:
        runtime = build_runtime(config, source="startup")
    except UnknownProviderError as exc:
        parser.error(str(exc))
    publish_runtime_to_handler(runtime, handler)

    if getattr(config, "batch_enabled", False):
        from gateway.runtime.batch_lifecycle import initialize_batch_runtime
        try:
            initialize_batch_runtime(runtime=runtime, handler=handler)
        except Exception as exc:
            parser.error(f"failed to initialize batch runtime: {exc}")

    build_commit, code_identity = startup_build_identity()
    handler.build_commit = build_commit
    handler.code_identity = code_identity
    controllers = runtime.generation.controllers
    admission_limits = admission_policy_snapshot(controllers)
    config_manifest = effective_config_manifest(config, controllers)
    config_manifest["runtime_generation"] = int(
        getattr(runtime.generation, "generation", 0) or 0)
    config_manifest["start_paused"] = start_paused
    config_manifest["lifecycle_v2"] = bool(
        getattr(runtime.generation, "lifecycle_v2", False))
    config_fingerprint = fingerprint_manifest(config_manifest)
    runtime_generation = int(
        getattr(runtime.generation, "generation", 0) or 0)
    credential_provenance = runtime_credential_provenance(
        runtime_generation)
    from gateway.security.identity import client_identity_snapshot
    client_identity = client_identity_snapshot(config, controllers)
    receipt = build_deployment_receipt(
        commit=build_commit,
        code_identity=code_identity,
        config_fingerprint=config_fingerprint,
        guard_source=str(guard_record.get("source") or ""),
        guard_digest=guard_record.get("digest"),
    )
    # The receipt names the deployed-artifact identity when the running
    # release can prove its own contents. A release that cannot is
    # WITHHELD a name: the receipt reports the state and the reasons
    # instead of asserting an identity the release does not have.
    from gateway.runtime.deployment_identity import (
        deployed_release_root, verified_release_artifacts)
    root = deployed_release_root()
    if root:
        artifacts = verified_release_artifacts(root)
    else:
        artifacts = {"state": "unavailable", "verified": False,
                     "artifact_identity": "", "problems": []}
    receipt["artifact_identity"] = str(artifacts.get("artifact_identity") or "")
    receipt["artifact_state"] = str(artifacts.get("state") or "unavailable")
    if artifacts.get("state") in ("failed", "unverified"):
        receipt["release_id"] = "unknown"
        receipt["artifact_problems"] = list(artifacts.get("problems") or [])[:8]
    receipt["credential_provenance"] = credential_provenance
    receipt["client_identity"] = client_identity
    from gateway.runtime.deployment_identity import operational_views_capability
    from gateway.runtime.generation_components import _operational_views_requested
    views_requested = bool(_operational_views_requested())
    views_active = (
        getattr(runtime.generation, "operational_views", None) is not None
        and getattr(runtime.generation, "health_service", None) is not None
    )
    receipt["operational_views"] = operational_views_capability(
        requested=views_requested, active=views_active)
    from gateway.credentials.resolution import (
        MANAGED_ONLY_ENVIRONMENTS, describe_credential_policy,
    )
    receipt["credential_policy"] = describe_credential_policy(
        manager_configured=(
            getattr(runtime.generation, "credential_manager", None) is not None
        ),
        legacy_allowed=bool(
            getattr(config, "allow_legacy_credential_passthrough", False)),
        managed_only_environments=tuple(MANAGED_ONLY_ENVIRONMENTS),
    )
    if start_paused:
        # Attribute the protected start to this deployment: the drain
        # provenance names the release whose startup requested it, so a
        # later paused state is attributable (no second drain owner).
        annotate_gateway_drain(
            deployment_release_id=str(receipt.get("release_id") or ""))
    handler.deployment_receipt = dict(receipt)
    startup_record = {
        "operational_views": receipt["operational_views"],
        "credential_policy": receipt["credential_policy"],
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
        "runtime_generation": runtime_generation,
        "credential_provenance": credential_provenance,
        "client_identity": client_identity,
        "shared_admission": any(
            getattr(controller, "shared_budget", None) is not None
            for controller in controllers.values()
        ),
        "start_paused": start_paused,
    }
    print(json.dumps(startup_record, sort_keys=True), file=sys.stderr)
    return runtime
