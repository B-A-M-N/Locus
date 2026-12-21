"""Executable bounded provider qualification runner (LOC-R24-01..04)."""
from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal
import hashlib
import json
from pathlib import Path
import time
from typing import Any, Mapping, Sequence

from ops.qualification.provider_budget import (
    BudgetExceededError,
    InvariantViolationError,
    QualificationBudgetGuard,
    UnknownPricingBlockedError,
)
from ops.qualification.provider_cases import (
    ALL_CAPABILITIES,
    ProbeTransport,
    run_capability_case,
)
from ops.qualification.provider_evidence import (
    CapabilityQualification,
    CapabilityResult,
    QualificationObservation,
    QualificationReceipt,
)


@dataclass(frozen=True)
class ProviderQualificationSpec:
    """Immutable specification for one bounded provider/model qualification run."""

    release_id: str
    runtime_generation: int
    provider: str
    environment: str
    account: str
    model: str
    capabilities: tuple[str, ...]
    max_requests: int
    max_input_tokens: int
    max_output_tokens: int
    max_budget_usd: Decimal
    deadline_seconds: float

    def __post_init__(self) -> None:
        if not self.provider.strip():
            raise ValueError("provider is required")
        if not self.environment.strip():
            raise ValueError("environment is required")
        if not self.model.strip():
            raise ValueError("model is required")
        if not self.capabilities:
            raise ValueError("at least one capability is required")
        unknown = [c for c in self.capabilities if c not in ALL_CAPABILITIES]
        if unknown:
            raise ValueError(f"unsupported qualification capabilities: {unknown}")
        if self.max_requests < 1:
            raise ValueError("max_requests must be >= 1")
        if self.max_input_tokens < 1 or self.max_output_tokens < 1:
            raise ValueError("token limits must be >= 1")
        if not isinstance(self.max_budget_usd, Decimal) or self.max_budget_usd < 0:
            raise ValueError("max_budget_usd must be a non-negative Decimal")
        if self.deadline_seconds <= 0:
            raise ValueError("deadline_seconds must be > 0")


@dataclass(frozen=True)
class DiscoveredTarget:
    """Route/provider/account/model target discovered from serving config."""

    environment: str
    provider: str
    account: str
    model: str
    declared_capabilities: Mapping[str, bool]


def discover_qualification_targets(
    *,
    config_path: Path | None = None,
    status_payload: Mapping[str, Any] | None = None,
) -> list[DiscoveredTarget]:
    """Discover configured routes and models from actual serving config or status.

    Never hardcodes model availability or assumes capabilities across providers.
    """
    targets: list[DiscoveredTarget] = []

    if config_path is not None and config_path.is_file():
        from gateway.config import build_config_from_file
        from gateway.config_file import declared_model_specs

        cfg = build_config_from_file(str(config_path))
        # LOC-R35-006: resolve declared [[models]] through the canonical
        # spec projection. Discovery never invents a default model for an
        # environment that declared none.
        entries = declared_model_specs(cfg)
        if not entries:
            registry = getattr(cfg, "model_registry", None)
            if registry is not None and hasattr(registry, "list_models"):
                entries = [
                    {
                        "model_id": str(getattr(e, "model_id", "") or getattr(e, "id", "")),
                        "provider": str(getattr(e, "provider", "") or ""),
                        "account": str(getattr(e, "account", "") or ""),
                        "environment": str(getattr(e, "environment", "") or ""),
                        "capabilities": getattr(e, "capabilities", None),
                    }
                    for e in registry.list_models()
                ]
        for entry in entries:
            model_id = str(entry.get("model_id", "") or "")
            if not model_id:
                continue
            env = str(entry.get("environment", "") or getattr(cfg, "provider_id", "primary"))
            provider = str(entry.get("provider", "") or env)
            account = str(entry.get("account", "") or "default")
            caps: dict[str, bool] = {}
            raw_caps = entry.get("capabilities")
            if isinstance(raw_caps, Mapping):
                for k, v in raw_caps.items():
                    if isinstance(v, bool):
                        caps[str(k)] = v
            targets.append(
                DiscoveredTarget(
                    environment=env,
                    provider=provider,
                    account=account,
                    model=model_id,
                    declared_capabilities=caps,
                )
            )
        if not targets:
            upstreams = getattr(cfg, "upstreams", None) or {}
            for env_name, env_cfg in sorted(upstreams.items()):
                provider = str(getattr(env_cfg, "provider_id", env_name) or env_name)
                account = str(getattr(env_cfg, "account", "default") or "default")
                default_model = str(getattr(env_cfg, "default_model", "") or "")
                if default_model:
                    targets.append(
                        DiscoveredTarget(
                            environment=env_name,
                            provider=provider,
                            account=account,
                            model=default_model,
                            declared_capabilities={},
                        )
                    )

    if not targets and isinstance(status_payload, Mapping):
        envs = status_payload.get("environments") or {}
        if isinstance(envs, Mapping):
            for env_name, env_data in sorted(envs.items()):
                if not isinstance(env_data, Mapping):
                    continue
                provider = str(env_data.get("provider_id", env_name) or env_name)
                models = env_data.get("models") or ()
                for m in models:
                    if isinstance(m, str) and m.strip():
                        targets.append(
                            DiscoveredTarget(
                                environment=str(env_name),
                                provider=provider,
                                account="default",
                                model=m.strip(),
                                declared_capabilities={},
                            )
                        )
    return targets


@dataclass(frozen=True)
class QualificationTarget:
    """Expected or observed serving target identity (LOC-R32-008)."""

    environment: str
    provider: str
    account: str
    model: str


@dataclass(frozen=True)
class ServingTargetVerification:
    """Affirmative serving-target verification separating expected vs observed (LOC-R32-008)."""

    expected: QualificationTarget
    observed: QualificationTarget
    runtime_generation: int
    serving_release: str
    transport_backend: str
    evidence_digest: str


def verify_serving_target(
    spec: ProviderQualificationSpec,
    status_payload: Mapping[str, Any] | None,
) -> ServingTargetVerification:
    """Verify serving gateway identity before live qualification probes (LOC-R31-011, LOC-R32-008).

    FAILS CLOSED on missing status, missing environments projection, or any missing
    observed provider/account/model field. Never substitutes expected values for
    missing observations.
    """
    if not isinstance(status_payload, Mapping):
        raise InvariantViolationError(
            "serving target status unavailable; cannot verify release, generation, provider, account, and model"
        )
    # Authenticated release identity may surface at the top level, under the
    # 'release' alias, or inside the deployment projection. All present
    # sources must agree; contradictions fail closed (LOC-R35 finding 06).
    release_sources: list[str] = []
    raw_release_values = [
        status_payload.get("release_id"),
        (status_payload.get("release") or {}).get("release_id")
        if isinstance(status_payload.get("release"), Mapping) else None,
        (status_payload.get("deployment") or {}).get("release_id")
        if isinstance(status_payload.get("deployment"), Mapping) else None,
    ]
    for value in raw_release_values:
        if value is None:
            continue
        text = str(value).strip()
        if text and text not in release_sources:
            release_sources.append(text)
    if not release_sources:
        raise InvariantViolationError(
            f"serving release_id mismatch: expected {spec.release_id!r}, observed None"
        )
    if len(release_sources) > 1:
        raise InvariantViolationError(
            f"contradictory serving release_id sources: {sorted(release_sources)}"
        )
    obs_release = release_sources[0]
    if obs_release != spec.release_id:
        raise InvariantViolationError(
            f"serving release_id mismatch: expected {spec.release_id!r}, observed {obs_release!r}"
        )
    # Generation must be an exact integer observation: booleans, floats, and
    # numeric strings are rejected rather than coerced (LOC-R35 finding 06).
    gen_present = [
        value for value in (
            status_payload.get("runtime_generation"),
            status_payload.get("generation"),
        ) if value is not None
    ]
    if len({repr(v) for v in gen_present}) > 1:
        raise InvariantViolationError(
            f"contradictory serving generation sources: {gen_present!r}"
        )
    raw_gen = gen_present[0] if gen_present else None
    obs_gen = raw_gen if (
        isinstance(raw_gen, int) and not isinstance(raw_gen, bool)
    ) else None
    if obs_gen is None or obs_gen != int(spec.runtime_generation):
        raise InvariantViolationError(
            f"serving runtime_generation mismatch: expected {spec.runtime_generation}, observed {obs_gen!r}"
        )
    envs = status_payload.get("environments")
    if not isinstance(envs, Mapping) or not envs:
        raise InvariantViolationError(
            "serving status missing authoritative environments projection; refusing unverified target"
        )
    env_entry = envs.get(spec.environment)
    if not isinstance(env_entry, Mapping):
        raise InvariantViolationError(
            f"serving target environment {spec.environment!r} not configured on gateway"
        )
    obs_provider = str(env_entry.get("provider_id", env_entry.get("provider", "")) or "").strip()
    if not obs_provider:
        raise InvariantViolationError(
            f"serving status missing observed provider for environment {spec.environment!r}"
        )
    if obs_provider != spec.provider:
        raise InvariantViolationError(
            f"serving provider mismatch: expected {spec.provider!r}, observed {obs_provider!r}"
        )
    obs_account = str(env_entry.get("account", "") or "").strip()
    if not obs_account:
        raise InvariantViolationError(
            f"serving status missing observed account for environment {spec.environment!r}"
        )
    if obs_account != spec.account:
        raise InvariantViolationError(
            f"serving account mismatch: expected {spec.account!r}, observed {obs_account!r}"
        )
    models = env_entry.get("models")
    if not isinstance(models, (list, tuple, set)) or not models:
        raise InvariantViolationError(
            f"serving status missing observed model inventory for environment {spec.environment!r}"
        )
    obs_models = {str(m) for m in models}
    if spec.model not in obs_models:
        raise InvariantViolationError(
            f"serving model {spec.model!r} not configured on environment {spec.environment!r}"
        )
    obs_transport = str(
        status_payload.get("transport_backend")
        or env_entry.get("transport_backend")
        or "python"
    ).strip()
    observed = QualificationTarget(
        environment=spec.environment,
        provider=obs_provider,
        account=obs_account,
        model=spec.model,
    )
    expected = QualificationTarget(
        environment=spec.environment,
        provider=spec.provider,
        account=spec.account,
        model=spec.model,
    )
    digest_payload = json.dumps(
        {
            "release": obs_release,
            "generation": obs_gen,
            "environment": observed.environment,
            "provider": observed.provider,
            "account": observed.account,
            "model": observed.model,
            "transport_backend": obs_transport,
        },
        sort_keys=True,
        separators=(",", ":"),
    ).encode("utf-8")
    return ServingTargetVerification(
        expected=expected,
        observed=observed,
        runtime_generation=obs_gen,
        serving_release=obs_release,
        transport_backend=obs_transport,
        evidence_digest=hashlib.sha256(digest_payload).hexdigest(),
    )


class ProviderQualificationRunner:
    """Runs bounded capability probes and emits a release-bound QualificationReceipt."""

    def __init__(
        self,
        *,
        spec: ProviderQualificationSpec,
        transport: ProbeTransport,
        mode: str = "synthetic",
        authorized_live: bool = False,
        price_catalog: Any = None,
        fallback_max_cost_per_request_usd: Decimal | None = None,
        declared_capabilities: Mapping[str, bool] | None = None,
        concurrency_ceiling: int = 2,
        transport_backend: str = "python",
    ) -> None:
        if mode not in {"synthetic", "live"}:
            raise ValueError("mode must be 'synthetic' or 'live'")
        if mode == "live" and not authorized_live:
            raise PermissionError(
                "live provider qualification requires explicit operator authorization"
            )
        self.spec = spec
        self.transport = transport
        self.mode = mode
        self.authorized_live = authorized_live
        self.declared_capabilities = declared_capabilities
        self.concurrency_ceiling = concurrency_ceiling
        self.transport_backend = transport_backend
        self.budget = QualificationBudgetGuard(
            provider=spec.provider,
            model=spec.model,
            max_requests=spec.max_requests,
            max_input_tokens=spec.max_input_tokens,
            max_output_tokens=spec.max_output_tokens,
            max_budget_usd=spec.max_budget_usd,
            deadline_seconds=spec.deadline_seconds,
            mode=mode,
            price_catalog=price_catalog,
            fallback_max_cost_per_request_usd=fallback_max_cost_per_request_usd,
        )

    def run(self) -> QualificationReceipt:
        started_unix = int(time.time())
        results: dict[str, CapabilityResult] = {
            cap: CapabilityResult(capability=cap, status=CapabilityQualification.UNTESTED)
            for cap in self.spec.capabilities
        }
        all_observations: list[QualificationObservation] = []
        interrupted = False
        stop_reason: str | None = None

        if self.mode == "live":
            query_fn = getattr(self.transport, "query_target_status", None)
            status_payload = query_fn() if callable(query_fn) else None
            try:
                verify_serving_target(self.spec, status_payload)
            except InvariantViolationError as exc:
                finished_unix = int(time.time())
                for cap in self.spec.capabilities:
                    results[cap] = CapabilityResult(
                        capability=cap,
                        status=CapabilityQualification.BLOCKED,
                        reason=f"serving target preflight failed: {exc}",
                    )
                return QualificationReceipt(
                    release_id=self.spec.release_id,
                    runtime_generation=self.spec.runtime_generation,
                    mode=self.mode,
                    provider=self.spec.provider,
                    environment=self.spec.environment,
                    account=self.spec.account,
                    model=self.spec.model,
                    transport_backend=self.transport_backend,
                    started_unix=started_unix,
                    finished_unix=finished_unix,
                    interrupted=True,
                    stop_reason=f"serving_target_preflight_failed: {exc}",
                    capabilities=results,
                    budget_summary=self.budget.summary(),
                    observations=all_observations,
                    live_traffic_executed=False,
                )

        for cap in self.spec.capabilities:
            try:
                res = run_capability_case(
                    capability=cap,
                    provider=self.spec.provider,
                    environment=self.spec.environment,
                    account=self.spec.account,
                    model=self.spec.model,
                    declared_capabilities=self.declared_capabilities,
                    transport=self.transport,
                    budget=self.budget,
                    concurrency_ceiling=self.concurrency_ceiling,
                    runtime_generation=self.spec.runtime_generation,
                )
                results[cap] = res
                all_observations.extend(res.observations)
            except UnknownPricingBlockedError as exc:
                results[cap] = CapabilityResult(
                    capability=cap,
                    status=CapabilityQualification.BLOCKED,
                    reason=str(exc),
                )
                interrupted = True
                stop_reason = f"unknown_pricing_blocked: {exc}"
                break
            except BudgetExceededError as exc:
                results[cap] = CapabilityResult(
                    capability=cap,
                    status=CapabilityQualification.BLOCKED,
                    reason=str(exc),
                )
                interrupted = True
                stop_reason = f"budget_exceeded: {exc}"
                break
            except InvariantViolationError as exc:
                results[cap] = CapabilityResult(
                    capability=cap,
                    status=CapabilityQualification.FAILED,
                    reason=str(exc),
                )
                interrupted = True
                stop_reason = f"invariant_violation: {exc}"
                break
            except KeyboardInterrupt:
                results[cap] = CapabilityResult(
                    capability=cap,
                    status=CapabilityQualification.UNTESTED,
                    reason="interrupted before completion",
                )
                interrupted = True
                stop_reason = "operator_interrupted"
                break

        finished_unix = int(time.time())
        return QualificationReceipt(
            release_id=self.spec.release_id,
            runtime_generation=self.spec.runtime_generation,
            mode=self.mode,
            provider=self.spec.provider,
            environment=self.spec.environment,
            account=self.spec.account,
            model=self.spec.model,
            transport_backend=self.transport_backend,
            started_unix=started_unix,
            finished_unix=finished_unix,
            interrupted=interrupted,
            stop_reason=stop_reason,
            capabilities=results,
            budget_summary=self.budget.summary(),
            observations=all_observations,
            # Dispatch accounting (review round 2, item 6): live traffic is
            # evidenced by outcomes, never by reservations alone. A
            # reserved-but-never-dispatched hold is not traffic; only a
            # settled or retained-uncertain outcome proves a request
            # reached (or may have reached) the provider.
            live_traffic_executed=(
                self.mode == "live"
                and (
                    self.budget.completed_requests > 0
                    or self.budget.retained_uncertain_usd > 0
                    or self.budget.retained_uncertain_input_tokens > 0
                    or self.budget.retained_uncertain_output_tokens > 0
                )
            ),
        )
