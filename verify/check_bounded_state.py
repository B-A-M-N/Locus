#!/usr/bin/env python3
"""check_bounded_state — per-identity state must be bounded, not unbounded.

Three axes, all driven through public APIs (plus bounded internals reads):

1. PrincipalResolver identity LRU: flooding 2x MAX_TRACKED_IDENTITIES distinct
   cooperative identities keeps `resolver._audit` and `resolver._rate_windows`
   within the cap (small documented slack of 2), a hot identity that is
   re-touched during the flood survives, and an untouched filler ("filler-0")
   is evicted; the two maps stay key-consistent.
2. AdmissionController model cardinality: 3x MAX_TRACKED_MODELS distinct
   models via record_token_usage keeps `_model_lru` and every dict in
   `_MODEL_STATE_DICTS` within the cap.
3. Model key LENGTH: 300 distinct 1 MiB model ids retain fewer than
   1,000,000 key bytes in aggregate (bounded keys + hash suffix, the raw id
   is not pinned in memory).
4. Live state survives eviction: an active reservation (`acquire`), an active
   429 cooldown (`report_429`, scope="model"), and an OPEN circuit
   (circuit_breaker_threshold=1 + report_transport_error) all survive a
   filler flood; eviction actually evicts ("filler-0" gone from `_model_lru`).
"""

import os
import sys

_REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if _REPO not in sys.path:
    sys.path.insert(0, _REPO)

from verify._harness import check, finish, run_check  # noqa: E402

from gateway.admission import AdmissionController, MAX_TRACKED_MODELS  # noqa: E402
from gateway.config import GatewayConfig  # noqa: E402
from gateway.security import PrincipalResolver  # noqa: E402
from gateway.security.auth import MAX_TRACKED_IDENTITIES  # noqa: E402


def _admission_config(**overrides):
    defaults = dict(log_enabled=False)
    defaults.update(overrides)
    return GatewayConfig(**defaults)


def scenario():
    # -- 1. PrincipalResolver identity LRU bound ---------------------------
    resolver = PrincipalResolver()
    hot = "hot-label"
    hot_touched = 0
    for i in range(2 * MAX_TRACKED_IDENTITIES):
        resolver.resolve_cooperative(f"filler-{i}")
        resolver.check_rate_limit(resolver.resolve_cooperative(f"filler-{i}"))
        if i % 50 == 0:
            resolver.resolve_cooperative(hot)
            resolver.check_rate_limit(resolver.resolve_cooperative(hot))
            hot_touched += 1
    slack = 2
    check(
        len(resolver._audit) <= MAX_TRACKED_IDENTITIES + slack,
        f"resolver._audit must stay within MAX_TRACKED_IDENTITIES + slack "
        f"({MAX_TRACKED_IDENTITIES} + {slack}), got {len(resolver._audit)}",
    )
    check(
        len(resolver._rate_windows) <= MAX_TRACKED_IDENTITIES + slack,
        f"resolver._rate_windows must stay within the same cap, got "
        f"{len(resolver._rate_windows)}",
    )
    check(
        set(resolver._audit) == set(resolver._rate_windows),
        "resolver._audit and resolver._rate_windows must stay key-consistent "
        "under eviction",
    )
    check(
        hot in resolver._audit and hot in resolver._rate_windows,
        "a hot (re-touched) identity must survive the LRU flood",
    )
    check(
        "filler-0" not in resolver._audit,
        "an untouched filler identity ('filler-0') must be evicted",
    )
    check(
        resolver._audit[hot].request_count == 2 * hot_touched,
        f"the hot identity must keep ONE audit entry accumulating all "
        f"{2 * hot_touched} touches, got "
        f"{resolver._audit[hot].request_count}",
    )

    # -- 2. AdmissionController model cardinality bound ---------------------
    controller = AdmissionController(_admission_config())
    try:
        for i in range(3 * MAX_TRACKED_MODELS):
            controller.record_token_usage(f"model-{i}", 100, 100)
        slack_m = 8
        check(
            len(controller._model_lru) <= MAX_TRACKED_MODELS,
            f"_model_lru must stay within MAX_TRACKED_MODELS "
            f"({MAX_TRACKED_MODELS}), got {len(controller._model_lru)}",
        )
        for attr in controller._MODEL_STATE_DICTS:
            mapping = getattr(controller, attr)
            check(
                len(mapping) <= MAX_TRACKED_MODELS + slack_m,
                f"{attr} must stay within MAX_TRACKED_MODELS + slack "
                f"({MAX_TRACKED_MODELS} + {slack_m}), got {len(mapping)}",
            )
        model_keyed_total = sum(
            len(getattr(controller, attr))
            for attr in controller._MODEL_STATE_DICTS
        )
        check(
            model_keyed_total
            <= len(controller._MODEL_STATE_DICTS)
            * (MAX_TRACKED_MODELS + slack_m),
            f"total model-keyed dict entries ({model_keyed_total}) must stay "
            f"within {len(controller._MODEL_STATE_DICTS)} dicts x cap",
        )

        # -- 3. Model key LENGTH bound (1 MiB ids) --------------------------
        id_length = 1024 * 1024
        for i in range(300):
            model = (f"long-{i}-" + "x" * id_length)[: id_length + 16]
            controller.record_token_usage(model, 100, 100)
            controller.report_success(model, latency_seconds=0.05)
        keyed_state = list(controller._model_lru)
        for attr in controller._MODEL_STATE_DICTS:
            keyed_state.extend(getattr(controller, attr).keys())
        keyed_state.extend(controller._circuits.keys())
        keyed_state.extend(route.model for route in controller._circuits.values())
        total_key_bytes = sum(len(key) for key in set(keyed_state))
        check(
            total_key_bytes < 1_000_000,
            f"retained key bytes for 300 x 1 MiB model ids must stay under "
            f"1,000,000 (bounded keys, raw ids not pinned), got "
            f"{total_key_bytes}",
        )
    finally:
        controller.close()

    # -- 4a. Live reservation survives eviction -----------------------------
    controller = AdmissionController(_admission_config())
    try:
        ticket = controller.acquire(
            client="codex", priority=1, timeout=1.0, model="live-model"
        )
        check(
            ticket is not None,
            "acquire() must return a live ticket for the protected model",
        )
        for i in range(3 * MAX_TRACKED_MODELS):
            controller.record_token_usage(f"filler-{i}", 100, 100)
        check(
            controller._active_by_model.get("live-model") == 1,
            "the live reservation must survive the eviction flood "
            "(_active_by_model['live-model'] == 1)",
        )
        check(
            "live-model" in controller._model_limits,
            "the protected model's limits entry must survive the flood",
        )
        controller.release("codex", priority=1, model="live-model")
    finally:
        controller.close()

    # -- 4b. Active 429 cooldown survives eviction --------------------------
    controller = AdmissionController(_admission_config())
    try:
        from gateway.runtime.coordinator_attempt_execution import make_target_dispatch_key
        target = make_target_dispatch_key("provider", "account", "env", "paused-model", "/v1")
        controller.report_429(
            retry_after="60",
            model="paused-model",
            scope="model",
            scope_source="header",
            target_key=target,
        )
        rate_key = controller._model_rate_limit_key("paused-model", target)
        check(
            controller._model_rate_limits[rate_key].not_before
            > controller._clock(),
            "report_429 with scope='model' must open a live cooldown for the "
            "model",
        )
        for i in range(3 * MAX_TRACKED_MODELS):
            controller.record_token_usage(f"filler-{i}", 100, 100)
        check(
            controller._model_rate_limits[rate_key].not_before
            > controller._clock(),
            "the 429 cooldown must survive the eviction flood",
        )
        check(
            controller._model_rate_limits[rate_key].reason == "upstream_429",
            "the cooldown reason ('429') must survive the flood",
        )
    finally:
        controller.close()

    # -- 4c. OPEN circuit survives eviction ---------------------------------
    controller = AdmissionController(_admission_config(circuit_breaker_threshold=1))
    try:
        controller.report_transport_error(
            "connection refused", model="open-model"
        )
        check(
            controller.get_status()["availability_state"] == "OPEN",
            "one transport error at threshold=1 must OPEN the circuit",
        )
        for i in range(3 * MAX_TRACKED_MODELS):
            controller.record_token_usage(f"filler-{i}", 100, 100)
        circuits = controller.get_status()["circuits"]
        check(
            any(c["state"] == "OPEN" for c in circuits),
            "the OPEN circuit must survive the eviction flood, got states: "
            f"{[c['state'] for c in circuits]}",
        )
        check(
            controller._model_key("filler-0") not in controller._model_lru,
            "eviction must actually evict CLOSED fillers ('filler-0' gone "
            "from _model_lru)",
        )
    finally:
        controller.close()


if __name__ == "__main__":
    run_check("bounded_state", scenario)
