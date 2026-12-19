"""LOC-R31 vertical integration and acceptance gates (CACHE, CTX, PRES, VEC, AUTH, ADAPT, BATCH)."""
from __future__ import annotations

from dataclasses import dataclass, replace
from decimal import Decimal
import json
import threading
from types import SimpleNamespace
from typing import Any

from gateway.accounting.pricing import ModelPrice, PriceTable
from gateway.accounting.service import SettlementOutcome
from gateway.models.registry import ModelRegistry, ModelSpec
from gateway.providers.types import CacheTelemetry, ProviderUsage
from gateway.router import affinity as affinity_mod
from gateway.router.affinity import (
    CacheAffinityCandidate,
    CacheAffinityStore,
    CacheAffinityTarget,
    session_key_digest,
)
from gateway.models.aliases import AliasTable
from gateway.router.cache_evidence import CacheDestinationIdentity, CacheLocalityStore
from gateway.router.policy import RoutingPolicy
from gateway.router.resolver import Router
from gateway.runtime.coordinator_credentials import CoordinatorCredentialsMixin
from gateway.runtime.coordinator_terminal import settle_terminal_execution
from gateway.security.authorization import PermissionSet


class _StubCoord(CoordinatorCredentialsMixin):
    def __init__(self, config: Any) -> None:
        self.application = None
        self.handler = SimpleNamespace(
            config=config,
            path="/v1/chat/completions",
            _authorize_model=lambda *a, **kw: None,
        )

    def resolve_execution(
        self,
        *,
        router,
        requested_model,
        permissions,
        inbound_environment,
        routing_mode,
        required_features,
        context_tokens,
        affinity_hint=None,
        adapter_features_for=None,
        cache_scores=None,
    ):
        dec = router.resolve(
            requested_model,
            permissions=permissions,
            required_features=required_features,
            context_tokens=context_tokens,
            affinity_hint=affinity_hint,
            adapter_features_for=adapter_features_for,
            cache_scores=cache_scores,
        )
        return ("ok", dec)

    def bind_executable_target(self, plan, decision):
        return replace(
            plan,
            target_provider=decision.target.provider,
            target_model=decision.served_model,
            upstream_model_id=decision.target.model_id,
        )


@dataclass(frozen=True)
class _TestPlan:
    logical_request_id: str
    principal: Any
    route: Any
    generation: Any
    route_model: str = "chat-smart"
    target_provider: str = ""
    target_model: str = ""
    upstream_model_id: str = ""
    is_metadata: bool = False
    context_requirement: Any = None
    affinity_action: str = ""
    affinity_detail: str = ""
    session_id: str = ""
    affinity_candidate: Any = None
    prefix_characterization: Any = None
    cache_prediction: Any = None


def _build_two_dest_router(
    *,
    price_a: ModelPrice,
    price_b: ModelPrice,
    queue_by_env: dict[str, float] | None = None,
    cache_mode: str = "active",
    objective: str = "balanced",
):
    reg = ModelRegistry()
    reg.register(
        ModelSpec(
            model_id="dest-a",
            upstream_model_id="gpt-4o",
            provider="openai",
            account="acct-a",
            environment="env-a",
        )
    )
    reg.register(
        ModelSpec(
            model_id="dest-b",
            upstream_model_id="claude-sonnet",
            provider="anthropic",
            account="acct-b",
            environment="env-b",
        )
    )
    aliases = AliasTable((("chat-smart", ("dest-a", "dest-b")),))
    prices = {
        "dest-a": price_a,
        "dest-b": price_b,
    }
    router = Router(
        registry=reg,
        aliases=aliases,
        policy=RoutingPolicy(),
        price_table=prices,
    )

    class _Ctl:
        def __init__(self, wait_ms: float) -> None:
            self._wait_ms = wait_ms

        def estimated_queue_wait_ms(self, model_id: str) -> float:
            return self._wait_ms

    qmap = queue_by_env or {}
    controllers = {env: _Ctl(ms) for env, ms in qmap.items()}
    class _CredMgr:
        def select(self, provider: str, account: str, *, now=None, credential_id: str = ""):
            return SimpleNamespace(credential_id=f"cid-{account}", version="cred-v1")

    gen = SimpleNamespace(
        config=SimpleNamespace(
            direct_model_mode="strict",
            routing_mode="provider_routes",
            cache_optimization_mode=cache_mode,
            cache_optimization_objective=objective,
            chars_per_token=3.5,
        ),
        model_router=router,
        accounting_service=None,
        credential_manager=_CredMgr(),
        cache_optimization_mode=cache_mode,
        cache_optimization_objective=objective,
        controllers=controllers,
        price_table=prices,
    )
    return router, gen


def test_r31_cache_01_warm_observation_changes_subsequent_routing_with_real_economics(monkeypatch):
    """CACHE-01 / R31-001, R31-002, R31-005: real pricing + warm locality drives routing."""
    aff_store = CacheAffinityStore()
    loc_store = CacheLocalityStore()
    monkeypatch.setenv("LOCUS_CACHE_AFFINITY_ENABLED", "1")
    monkeypatch.setattr(affinity_mod, "_default_store", aff_store)
    monkeypatch.setattr(affinity_mod, "_default_locality_store", loc_store)

    # Identical base pricing, with 90% cache-read discount so warm dest-b wins economically.
    p = ModelPrice(
        input_rate=Decimal("0.00001"),
        output_rate=Decimal("0.00002"),
        cached_input_rate=Decimal("0.000001"),
    )
    router, gen = _build_two_dest_router(price_a=p, price_b=p, cache_mode="active", objective="economy")
    coord = _StubCoord(gen.config)
    principal = SimpleNamespace(name="app-cache-1", authenticated=True, permissions=())
    payload = {
        "model": "chat-smart",
        "messages": [
            {"role": "system", "content": "Stable system prompt " * 200},
            {"role": "user", "content": "Analyze module A."},
        ],
        "max_tokens": 128,
    }
    body = json.dumps(payload).encode("utf-8")

    # Turn 1: cold -> routes to first candidate (dest-a).
    plan1 = _TestPlan(
        logical_request_id="req-c1",
        principal=principal,
        route=SimpleNamespace(environment="env-a", forwarded_path="/v1/chat/completions"),
        generation=gen,
        session_id="sess-cache-01",
    )
    res1 = coord.bind_executable_plan(
        plan1,
        body,
        raw_model="chat-smart",
        route_model="chat-smart",
        method="POST",
        session_id="sess-cache-01",
    )
    assert res1[0] == "ok"
    bound1 = res1[1]
    assert bound1.target_model == "dest-a"
    assert bound1.prefix_characterization is not None

    # Simulate a completed warm observation on dest-b (e.g., after prior failover/run on dest-b).
    cand_b = CacheAffinityCandidate(
        principal_name="app-cache-1",
        model_key="chat-smart",
        client_session_id="sess-cache-01",
        target=CacheAffinityTarget(
            provider="anthropic",
            account="acct-b",
            model_id="claude-sonnet",
            registry_model="dest-b",
        ),
    )
    plan_b_term = replace(bound1, affinity_candidate=cand_b, logical_request_id="req-c1-b")
    st_b = SimpleNamespace(
        settlement_started=False,
        terminal_override=None,
        terminal_disposition="completed",
        may_have_executed=True,
        attempt_ids=["att-b-1"],
        credential_id="cid-acct-b",
        credential_version="cred-v1",
        latest_result=SimpleNamespace(
            usage=ProviderUsage(
                input_tokens=1000,
                output_tokens=50,
                cache_telemetry=CacheTelemetry(
                    read_tokens=900,
                    eligible_input_tokens=1000,
                    observation_state="HIT",
                ),
            ),
            attempt_id="att-b-1",
        ),
        recorded_entry=None,
        current_reservation=None,
    )
    settle_terminal_execution(
        plan=plan_b_term,
        state=st_b,
        budget_ownership=None,
        settle_budget=lambda *a: None,
        settlement_for=lambda *a: SettlementOutcome.COMPLETED,
        money_is_resolved=lambda *a: True,
    )

    # Turn 2: matching prefix -> active economic routing selects warm dest-b!
    plan2 = _TestPlan(
        logical_request_id="req-c2",
        principal=principal,
        route=SimpleNamespace(environment="env-a", forwarded_path="/v1/chat/completions"),
        generation=gen,
        session_id="sess-cache-01",
    )
    res2 = coord.bind_executable_plan(
        plan2,
        body,
        raw_model="chat-smart",
        route_model="chat-smart",
        method="POST",
        session_id="sess-cache-01",
    )
    assert res2[0] == "ok"
    bound2 = res2[1]
    assert bound2.target_model == "dest-b"
    assert bound2.cache_prediction is not None
    assert bound2.cache_prediction.expected_reusable_tokens > 0

    # R31-005: Missing checkpoints yield 0 compatible prefix tokens (never full input).
    preds_no_cp = loc_store.predict_for_lineage(
        principal_id="app-cache-1",
        session_digest=session_key_digest("sess-cache-01"),
        model_id="dest-b",
        credential_cache_scope="cid-acct-b:cred-v1",
        checkpoint_digests=(),
        checkpoint_tokens=(),
        estimated_input_tokens=5000,
    )
    assert preds_no_cp
    assert preds_no_cp[0].compatible_prefix_tokens == 0
    assert preds_no_cp[0].expected_reusable_tokens == 0.0


def test_r31_cache_02_credential_binding_and_unauthenticated_isolation(monkeypatch):
    """CACHE-02 / R31-004: bound credential_version isolates locality; unauthenticated never learns."""
    loc_store = CacheLocalityStore()
    monkeypatch.setattr(affinity_mod, "_default_locality_store", loc_store)

    cand = CacheAffinityCandidate(
        principal_name="app-cred",
        model_key="gpt-4o",
        client_session_id="sess-cred",
        target=CacheAffinityTarget(provider="openai", account="acct-1", model_id="gpt-4o"),
    )
    telemetry = CacheTelemetry(read_tokens=1200, eligible_input_tokens=1500, observation_state="HIT")

    # 1. Missing/False authenticated -> ZERO learning!
    for bad_principal in (None, SimpleNamespace(name="anon"), SimpleNamespace(name="anon", authenticated=False)):
        plan_bad = SimpleNamespace(
            logical_request_id="req-unauth",
            principal=bad_principal,
            generation=None,
            affinity_candidate=cand,
            prefix_characterization=None,
            cache_prediction=None,
        )
        st = SimpleNamespace(
            settlement_started=False,
            terminal_override=None,
            terminal_disposition="completed",
            may_have_executed=True,
            attempt_ids=["att-unauth"],
            credential_version="cred-v1",
            latest_result=SimpleNamespace(usage=ProviderUsage(cache_telemetry=telemetry)),
            recorded_entry=None,
            current_reservation=None,
        )
        settle_terminal_execution(
            plan=plan_bad,
            state=st,
            budget_ownership=None,
            settle_budget=lambda *a: None,
            settlement_for=lambda *a: SettlementOutcome.COMPLETED,
            money_is_resolved=lambda *a: True,
        )
    assert loc_store.size() == 0

    # 2. Authenticated principal binds actual credential_version; rotating credential scope invalidates it.
    plan_ok = SimpleNamespace(
        logical_request_id="req-auth-1",
        principal=SimpleNamespace(name="app-cred", authenticated=True),
        generation=None,
        affinity_candidate=cand,
        prefix_characterization=None,
        cache_prediction=None,
    )
    st_ok = SimpleNamespace(
        settlement_started=False,
        terminal_override=None,
        terminal_disposition="completed",
        may_have_executed=True,
        attempt_ids=["att-auth-1"],
        credential_version="cred-v1",
        latest_result=SimpleNamespace(usage=ProviderUsage(cache_telemetry=telemetry)),
        recorded_entry=None,
        current_reservation=None,
    )
    settle_terminal_execution(
        plan=plan_ok,
        state=st_ok,
        budget_ownership=None,
        settle_budget=lambda *a: None,
        settlement_for=lambda *a: SettlementOutcome.COMPLETED,
        money_is_resolved=lambda *a: True,
    )
    assert loc_store.size() == 1
    # Querying with rotated credential_cache_scope returns no incompatible predictions.
    rotated_preds = loc_store.predict_for_lineage(
        principal_id="app-cred",
        session_digest=session_key_digest("sess-cred"),
        model_id="gpt-4o",
        credential_cache_scope="cred-v2",
    )
    assert rotated_preds == []


def test_r31_cache_03_hysteresis_queue_migration_and_disabled_mode(monkeypatch):
    """CACHE-03 / R31-003, R31-006: live hysteresis retains warm incumbent until queue justifies migration; disabled mode is a no-op."""
    aff_store = CacheAffinityStore()
    loc_store = CacheLocalityStore()
    monkeypatch.setenv("LOCUS_CACHE_AFFINITY_ENABLED", "1")
    monkeypatch.setattr(affinity_mod, "_default_store", aff_store)
    monkeypatch.setattr(affinity_mod, "_default_locality_store", loc_store)

    p_cheap = ModelPrice(input_rate=Decimal("0.00001"), output_rate=Decimal("0.00002"))
    # Disabled mode: MUST skip terminal learning and publication completely.
    router_dis, gen_dis = _build_two_dest_router(price_a=p_cheap, price_b=p_cheap, cache_mode="disabled")
    cand_dis = CacheAffinityCandidate(
        principal_name="app-dis",
        model_key="chat-smart",
        client_session_id="sess-dis",
        target=CacheAffinityTarget(provider="openai", account="acct-a", model_id="gpt-4o", registry_model="dest-a"),
    )
    st_dis = SimpleNamespace(
        settlement_started=False,
        terminal_override=None,
        terminal_disposition="completed",
        may_have_executed=True,
        attempt_ids=["att-dis-1"],
        credential_version="cred-v1",
        latest_result=SimpleNamespace(
            usage=ProviderUsage(
                cache_telemetry=CacheTelemetry(read_tokens=500, eligible_input_tokens=600, observation_state="HIT")
            )
        ),
        recorded_entry=None,
        current_reservation=None,
    )
    settle_terminal_execution(
        plan=SimpleNamespace(
            logical_request_id="req-dis",
            principal=SimpleNamespace(name="app-dis", authenticated=True),
            generation=gen_dis,
            affinity_candidate=cand_dis,
            prefix_characterization=None,
            cache_prediction=None,
        ),
        state=st_dis,
        budget_ownership=None,
        settle_budget=lambda *a: None,
        settlement_for=lambda *a: SettlementOutcome.COMPLETED,
        money_is_resolved=lambda *a: True,
    )
    assert loc_store.size() == 0

    # Active latency mode: remember dest-a as incumbent; when dest-a has severe queue (5000ms vs 0ms),
    # live evaluate_migration_decision migrates to dest-b!
    affinity_mod.publish_successful_candidate(
        CacheAffinityCandidate(
            principal_name="app-hyst",
            model_key="chat-smart",
            client_session_id="sess-hyst",
            target=CacheAffinityTarget(provider="openai", account="acct-a", model_id="gpt-4o", registry_model="dest-a"),
        )
    )
    router_q, gen_q = _build_two_dest_router(
        price_a=p_cheap,
        price_b=p_cheap,
        queue_by_env={"env-a": 5000.0, "env-b": 0.0},
        cache_mode="active",
        objective="latency",
    )
    coord = _StubCoord(gen_q.config)
    body = json.dumps({
        "model": "chat-smart",
        "messages": [{"role": "user", "content": "Short prompt"}],
        "max_tokens": 64,
    }).encode("utf-8")
    plan_q = _TestPlan(
        logical_request_id="req-hyst",
        principal=SimpleNamespace(name="app-hyst", authenticated=True, permissions=()),
        route=SimpleNamespace(environment="env-a", forwarded_path="/v1/chat/completions"),
        generation=gen_q,
        session_id="sess-hyst",
    )
    res_q = coord.bind_executable_plan(
        plan_q,
        body,
        raw_model="chat-smart",
        route_model="chat-smart",
        method="POST",
        session_id="sess-hyst",
    )
    assert res_q[0] == "ok"
    assert res_q[1].target_model == "dest-b"


def test_r31_ctx_01_02_real_http_agent_loop_with_tool_calls_dedup_and_recovery():
    """CTX-01, CTX-02 / R31-007, R31-008: real HTTP multi-turn tool-calling loop."""
    from http.server import BaseHTTPRequestHandler, HTTPServer
    from examples.cache_aware_client import run_http_agent_loop

    received_requests: list[dict[str, Any]] = []

    class _ToolUpstreamHandler(BaseHTTPRequestHandler):
        def log_message(self, format, *args):
            return

        def do_POST(self):
            length = int(self.headers.get("Content-Length", "0") or 0)
            body = json.loads(self.rfile.read(length).decode("utf-8"))
            received_requests.append({
                "path": self.path,
                "session": self.headers.get("X-Locus-Session-Id"),
                "gen": self.headers.get("X-Locus-Context-Generation"),
                "messages": body.get("messages", []),
            })
            turn = len(received_requests)
            if turn == 1:
                resp = {
                    "id": "chatcmpl-1",
                    "choices": [{
                        "message": {
                            "role": "assistant",
                            "tool_calls": [
                                {"id": "tc1", "type": "function", "function": {"name": "read_file", "arguments": json.dumps({"path": "gateway/router/resolver.py"})}},
                                {"id": "tc2", "type": "function", "function": {"name": "run_command", "arguments": json.dumps({"command": "pytest"})}},
                            ],
                        },
                        "finish_reason": "tool_calls",
                    }],
                }
            elif turn == 2:
                resp = {
                    "id": "chatcmpl-2",
                    "choices": [{
                        "message": {
                            "role": "assistant",
                            "tool_calls": [
                                {"id": "tc3", "type": "function", "function": {"name": "read_file", "arguments": json.dumps({"path": "gateway/router/resolver.py"})}},
                            ],
                        },
                        "finish_reason": "tool_calls",
                    }],
                }
            else:
                resp = {
                    "id": "chatcmpl-3",
                    "choices": [{
                        "message": {"role": "assistant", "content": "Diagnosed test_auth.py:42."},
                        "finish_reason": "stop",
                    }],
                }
            raw = json.dumps(resp).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

    srv = HTTPServer(("127.0.0.1", 0), _ToolUpstreamHandler)
    port = srv.server_address[1]
    t = threading.Thread(target=srv.serve_forever, daemon=True)
    t.start()
    try:
        sample_file = "\n".join(f"def fn_{i}(x): return x + {i}" for i in range(120))
        build_log = "\n".join(
            [f"[build] compiling file_{i}.py" for i in range(60)]
            + ["ERROR: assertion failed in test_auth.py:42"]
            + [f"[build] compiling file_{i}.py" for i in range(61, 120)]
        )
        out = run_http_agent_loop(
            gateway_url=f"http://127.0.0.1:{port}",
            model="gpt-4o",
            session_id="http-agent-ctx-1",
            file_contents={"gateway/router/resolver.py": sample_file},
            command_outputs={"pytest": (1, build_log)},
        )
    finally:
        srv.shutdown()
        srv.server_close()

    assert out["http_turns"] == 3
    assert out["tool_calls_executed"] == 3
    assert out["deduplicated_file_reads"] == 1
    assert out["compression_tokens_saved"] > 0
    assert out["final_answer"] == "Diagnosed test_auth.py:42."
    assert any("ERROR: assertion failed in test_auth.py:42" in s for s in out["recovered_samples"])
    # Verify prefix immutability across all 3 real HTTP turns:
    assert received_requests[0]["messages"][0] == received_requests[1]["messages"][0] == received_requests[2]["messages"][0]
    assert received_requests[0]["messages"][1] == received_requests[1]["messages"][1] == received_requests[2]["messages"][1]


def test_r31_pres_01_02_due_time_preservation_revalidation_and_cancellation():
    """PRES-01, PRES-02 / R31-009, R31-010: due-time scheduling, resume cancellation, auth & budget revalidation."""
    from gateway.context.preservation import (
        CachePreservationController,
        CachePreservationPolicy,
        SessionPauseTracker,
    )
    from gateway.providers.types import ProviderCacheCapabilities

    now = [1000.0]
    dispatched: list[tuple[str, str]] = []
    auth_ok = {"valid": True}

    policy = CachePreservationPolicy(
        enabled=True,
        max_requests_per_session=1,
        max_daily_requests=2,
        max_daily_cost_usd=Decimal("0.05"),
        minimum_expected_reusable_tokens=500,
        minimum_residency_confidence=0.5,
        max_pause_preservation_seconds=300.0,
    )
    tracker = SessionPauseTracker(clock=lambda: now[0])
    # Prime empirical return probability with two short pauses.
    tracker.record_turn_completed("sess-p1")
    now[0] += 20.0
    tracker.record_turn_completed("sess-p1")
    now[0] += 20.0

    ctrl = CachePreservationController(
        policy=policy,
        pause_tracker=tracker,
        dispatch_refresh=lambda s, m: (dispatched.append((s, m)) or True),
        auth_validator=lambda s, av: auth_ok["valid"],
        clock=lambda: now[0],
    )
    caps = ProviderCacheCapabilities(native_cache_refresh=True)

    # Schedule intent due in 60s.
    dec = ctrl.schedule_if_eligible(
        session_digest="sess-p1",
        provider_caps=caps,
        client_opted_in=True,
        expected_reusable_tokens=2000,
        residency_confidence=0.9,
        avoided_rebuild_cost_usd=Decimal("0.10"),
        refresh_cost_usd=Decimal("0.01"),
        due_in_seconds=60.0,
        auth_version="av-1",
    )
    assert dec.eligible is True
    assert ctrl.pending_count() == 1

    # At t+10s (before due_at_monotonic): MUST NOT dispatch early!
    now[0] += 10.0
    assert ctrl.run_due_once() == 0
    assert ctrl.pending_count() == 1
    assert dispatched == []

    # Session resumes -> cancels pending intent immediately!
    assert ctrl.on_session_resumed("sess-p1") is True
    assert ctrl.pending_count() == 0
    now[0] += 60.0
    assert ctrl.run_due_once() == 0
    assert dispatched == []

    # Reschedule, then revoke auth before due time -> MUST NOT dispatch!
    dec2 = ctrl.schedule_if_eligible(
        session_digest="sess-p1",
        provider_caps=caps,
        client_opted_in=True,
        expected_reusable_tokens=2000,
        residency_confidence=0.9,
        avoided_rebuild_cost_usd=Decimal("0.10"),
        refresh_cost_usd=Decimal("0.01"),
        due_in_seconds=30.0,
        auth_version="av-1",
    )
    assert dec2.eligible is True
    auth_ok["valid"] = False
    now[0] += 35.0
    assert ctrl.run_due_once() == 0
    assert dispatched == []

    # Restore auth, reschedule, advance past due time -> dispatches ONCE and charges budget!
    auth_ok["valid"] = True
    dec3 = ctrl.schedule_if_eligible(
        session_digest="sess-p1",
        provider_caps=caps,
        client_opted_in=True,
        expected_reusable_tokens=2000,
        residency_confidence=0.9,
        avoided_rebuild_cost_usd=Decimal("0.10"),
        refresh_cost_usd=Decimal("0.01"),
        due_in_seconds=30.0,
        auth_version="av-2",
    )
    assert dec3.eligible is True
    now[0] += 35.0
    assert ctrl.run_due_once() == 1
    assert dispatched == [("sess-p1", "native_refresh")]
    assert ctrl.dispatched_count == 1

    # Second attempt on same session is now blocked by per-session budget (max_requests_per_session=1).
    dec4 = ctrl.schedule_if_eligible(
        session_digest="sess-p1",
        provider_caps=caps,
        client_opted_in=True,
        expected_reusable_tokens=2000,
        residency_confidence=0.9,
        avoided_rebuild_cost_usd=Decimal("0.10"),
        refresh_cost_usd=Decimal("0.01"),
        due_in_seconds=30.0,
    )
    assert dec4.eligible is False


def test_r31_015_vector_coordinator_propagation_and_fail_closed(tmp_path):
    """R31-015: coordinator _dispatch_one_attempt propagates vector backend, socket, UID, and typed context; fails closed when worker is down."""
    from http.server import BaseHTTPRequestHandler, HTTPServer
    import os
    from gateway.providers.base import (
        ProviderAdapter,
        ProviderRequest,
    )
    from gateway.providers.types import ProviderCapabilities
    from gateway.providers.execution import execute_attempt
    from gateway.providers.transport_send import ProviderSendMixin
    from gateway.providers.vector_ipc_worker import ManagedVectorIPCWorker
    from gateway.runtime.coordinator_attempt_execution import _dispatch_one_attempt
    from gateway.providers.transport_policy import TransportPolicy

    seen_headers: list[dict[str, str]] = []

    class _UpstreamHandler(BaseHTTPRequestHandler):
        def log_message(self, format, *args):
            return

        def do_POST(self):
            length = int(self.headers.get("Content-Length", "0") or 0)
            _ = self.rfile.read(length)
            seen_headers.append({k.lower(): v for k, v in self.headers.items()})
            raw = json.dumps({
                "id": "chatcmpl-vec-1",
                "choices": [{"message": {"role": "assistant", "content": "via-vector"}, "finish_reason": "stop"}],
                "usage": {"prompt_tokens": 5, "completion_tokens": 3},
            }).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

    srv = HTTPServer(("127.0.0.1", 0), _UpstreamHandler)
    port = srv.server_address[1]
    t_srv = threading.Thread(target=srv.serve_forever, daemon=True)
    t_srv.start()

    sock_path = str(tmp_path / "vector-coord.sock")
    worker = ManagedVectorIPCWorker(socket_path=sock_path)
    worker.start()

    class _VecAdapter(ProviderSendMixin):
        name = "test-vec-adapter"

        def __init__(self, url: str) -> None:
            self._url = url
            self._transport_policy = TransportPolicy(
                allow_http=True, follow_redirects=False, use_environment_proxies=False
            )

        def transport_policy(self) -> TransportPolicy:
            return self._transport_policy

        def capabilities(self):
            return SimpleNamespace(has_feature=lambda f: True)

        def build_request(self, request, target, credential) -> ProviderRequest:
            return ProviderRequest(
                method="POST",
                url=self._url,
                headers={"Content-Type": "application/json"},
                body=b'{"model":"m1","messages":[{"role":"user","content":"hi"}]}',
            )

        def parse_response(self, response, request, target):
            return None

        def parse_usage(self, *args, **kwargs):
            return None

        def classify_error(self, *args, **kwargs):
            return None

    adapter = _VecAdapter(f"http://127.0.0.1:{port}/v1/chat/completions")
    target = SimpleNamespace(provider="openai", account="acct-1", model_id="m1", environment="env-1")
    req_obj = SimpleNamespace(stream=False, path="/v1/chat/completions", method="POST")
    cred = SimpleNamespace(provider="openai", account="acct-1", version="v1", secret="test-cred")

    try:
        gen_ok = SimpleNamespace(
            generation=3,
            transport_backend="vector",
            vector_transport_socket=sock_path,
            vector_transport_expected_uid=os.getuid(),
            config=SimpleNamespace(transport_backend="vector", vector_socket=sock_path),
        )
        plan_ok = SimpleNamespace(logical_request_id="req-vec-1", generation=gen_ok, target_model="m1")
        disp = _dispatch_one_attempt(
            run_attempt=execute_attempt,
            eligibility=SimpleNamespace(route_generation=1),
            plan=plan_ok,
            physical=SimpleNamespace(number=1, attempt_id="att-vec-1"),
            adapter=adapter,
            target=target,
            request=req_obj,
            credential=cred,
            required_features=(),
            timeout=10.0,
            deadline_monotonic=None,
            max_body_bytes=1024 * 1024,
            max_stream_bytes=4 * 1024 * 1024,
            adapter_terminal_detection=False,
            adapter_name=adapter.name,
            reservation=None,
            budget_ownership=None,
            record_dispatch=lambda *a, **kw: None,
            attempt_id="att-vec-1",
            credential_version="v1",
        )
        assert disp.result.error is None
        assert disp.result.status == 200
        assert len(seen_headers) == 1
    finally:
        worker.stop()
        srv.shutdown()
        srv.server_close()

    # Fail-closed when Vector worker is stopped/down (MUST NOT fall back to Python!).
    gen_down = SimpleNamespace(
        generation=3,
        transport_backend="vector",
        vector_transport_socket=str(tmp_path / "missing-vector.sock"),
        vector_transport_expected_uid=os.getuid(),
        config=SimpleNamespace(transport_backend="vector", vector_socket=str(tmp_path / "missing-vector.sock")),
    )
    plan_down = SimpleNamespace(logical_request_id="req-vec-2", generation=gen_down, target_model="m1")
    disp_down = _dispatch_one_attempt(
        run_attempt=execute_attempt,
        eligibility=SimpleNamespace(route_generation=1),
        plan=plan_down,
        physical=SimpleNamespace(number=1, attempt_id="att-vec-2"),
        adapter=adapter,
        target=target,
        request=req_obj,
        credential=cred,
        required_features=(),
        timeout=5.0,
        deadline_monotonic=None,
        max_body_bytes=1024 * 1024,
        max_stream_bytes=4 * 1024 * 1024,
        adapter_terminal_detection=False,
        adapter_name=adapter.name,
        reservation=None,
        budget_ownership=None,
        record_dispatch=lambda *a, **kw: None,
        attempt_id="att-vec-2",
        credential_version="v1",
    )
    assert disp_down.result.error is not None
    assert len(seen_headers) == 1  # Zero requests reached upstream via fallback!


def test_r31_auth_01_key_issuance_guidance_and_migration_plan_cli(tmp_path, capsys):
    """AUTH-01 / R31-022: issue app key, generate client guidance, verify locus keys migration-plan CLI."""
    from gateway.config import GatewayConfig
    from gateway.credentials.client_api_keys import ClientAPIKeyStore
    from gateway.runtime.client_key_admin import (
        ClientKeyAdministrationService,
        CreateApplicationKey,
        build_client_config_guidance,
    )
    from gateway.runtime.operator_cli import run_operator_cli

    store_path = tmp_path / "client_keys.json"
    store = ClientAPIKeyStore(str(store_path))
    cfg = GatewayConfig(
        provider_id="openai",
        upstream="https://api.openai.com",
        bind="127.0.0.1",
        port=18769,
        client_key_store_path=str(store_path),
        client_identity_mode="cooperative",
        client_key_mode="hybrid",
        production_environments=("openai",),
        environment_providers={"openai": "openai"},
        client_permissions={"app-hermes": ("traffic:use", "model:gpt-4o", "provider:openai", "account:openai")},
        client_quotas={"app-hermes": {"max_requests_per_minute": 60}},
    )
    svc = ClientKeyAdministrationService(cfg, store)
    issued_key, issued_secret = svc.create(
        CreateApplicationKey(
            name="app-hermes",
            principal_id="app-hermes",
            environments=("openai",),
            models=("gpt-4o",),
        )
    )
    assert issued_secret.startswith("locus_")
    # Verify issued key authenticates with exact principal attribution.
    auth_rec = store.verify(issued_secret)
    assert auth_rec is not None
    assert auth_rec.principal_id == "app-hermes"

    # Generate client config guidance (never embeds raw secret).
    guidance = build_client_config_guidance(
        cfg,
        environments=issued_key.environments,
        models=issued_key.models,
    )
    assert issued_secret not in json.dumps(guidance)
    assert "http://127.0.0.1:18769" in json.dumps(guidance)

    # Run `locus keys migration-plan --json` via CLI against a temporary config file.
    cfg_toml = tmp_path / "gateway.toml"
    cfg_toml.write_text(
        '[gateway]\n'
        f'client_key_store_path = "{store_path}"\n'
        'client_identity_mode = "cooperative"\n'
        'client_key_mode = "hybrid"\n',
        encoding="utf-8",
    )
    rc = run_operator_cli(
        ["keys", "--config", str(cfg_toml), "migration-plan", "--json"],
        start_gateway=lambda *a: 0,
        start_dashboard=lambda *a: 0,
    )
    assert rc == 0
    out = capsys.readouterr().out
    assert issued_secret not in out
    parsed = json.loads(out)
    apps = {a["principal_id"]: a for a in parsed["applications"]}
    assert "app-hermes" in apps
    assert apps["app-hermes"]["active_key_count"] == 1


def test_r31_adapt_01_profile_registration_and_live_go_authority_publication(tmp_path_factory, monkeypatch):
    """ADAPT-01 / R31-018: planner auto-registers configured profiles and publishes approved transitions to live Go sidecar."""
    from gateway.admission_adaptive_profiles import (
        AdaptiveSignalSummary,
        AdaptiveTargetProfile,
        WorkloadPressure,
    )
    from gateway.admission_capacity_planner import CapacityPlanner
    from gateway.config import GatewayConfig
    from gateway.runtime.adaptive_capacity_mutator import GoCapacityPolicyMutator
    from gateway.runtime.composition_go import (
        build_intended_go_policy_snapshot,
        canonical_policy_snapshot_fingerprint,
    )
    from gateway.runtime.go_capacity_authority import GoCapacityAuthority
    from gateway.runtime.go_operator_client import GoOperatorAuthority
    from tests.integration.authority.test_go_authority_live import _LiveSidecar, _binary

    monkeypatch.setenv("LOCUS_OPERATOR_IDENTITY_MODE", "single_identity")

    target_key = "openai:acct-1:prod:gpt-4o"
    profile = AdaptiveTargetProfile(
        provider="openai",
        account="acct-1",
        model="gpt-4o",
        minimum_concurrency=1,
        maximum_concurrency=6,
        increase_step=1,
        decrease_factor=0.5,
        expected_ttft_ms=800.0,
    )
    cfg = GatewayConfig(max_concurrent_global=8)
    cfg.adaptive_target_profiles = {target_key: profile}

    planner = CapacityPlanner(cfg)
    assert target_key in planner._target_profiles

    # Feed workload pressure + clean signals -> planner approves step up from 2 -> 3.
    planner.record_workload_pressure(
        target_key,
        WorkloadPressure(
            active_requests=2,
            queued_requests=3,
            estimated_pending_cold_tokens=2000,
        ),
    )
    decision = planner.evaluate_profiled_target(
        target_key=target_key,
        current_limit=2,
        signals=AdaptiveSignalSummary(
            sample_count=12,
            admission_wait_p95_ms=400.0,
            provider_429_rate=0.0,
            local_429_rate=0.0,
            ttft_p95_ms=350.0,
            decode_tps_avg=60.0,
            cache_hit_rate=0.85,
        ),
    )
    assert decision is not None
    assert decision.proposed_limit == 3

    # Publish the approved transition through GoCapacityPolicyMutator to the real Go sidecar.
    sidecar = _LiveSidecar(
        _binary(tmp_path_factory),
        str(tmp_path_factory.mktemp("r31-adapt01") / "capacity.sock"),
        ["--gateway-capacity", "8"],
    )
    try:
        worker = GoCapacityAuthority(socket_path=sidecar.sock, timeout_s=2.0)
        operator = GoOperatorAuthority(socket_path=sidecar.sock, timeout_s=2.0)
        ctrl = object()
        runtime = SimpleNamespace(
            generation=SimpleNamespace(generation=1, config=cfg, controllers={"primary": ctrl}),
            go_capacity_client=worker,
            go_operator_client=operator,
            _publication_lock=threading.RLock(),
            _go_target_overrides={},
            _go_adaptive_target_caps={},
        )
        assert GoCapacityPolicyMutator(runtime).apply_target_limit(
            ctrl, target_key, decision.proposed_limit
        )
        cap_view = worker.capacity()
        assert cap_view["installed_target_caps"][target_key] == 3
        expected_fp = canonical_policy_snapshot_fingerprint(
            build_intended_go_policy_snapshot(cfg, adaptive_target_caps={target_key: 3})
        )
        assert runtime._go_policy_receipt["fingerprint"] == expected_fp
    finally:
        sidecar.stop()


def test_r31_batch_02_shared_cache_namespace_and_truthful_microbatch_status(monkeypatch):
    """BATCH-02 / R31-020, R31-021: interactive & batch share canonical affinity namespace; microbatch honestly reports not runtime_wired."""
    from gateway.runtime.feature_status import build_feature_status

    aff_store = CacheAffinityStore()
    monkeypatch.setenv("LOCUS_CACHE_AFFINITY_ENABLED", "1")
    monkeypatch.setattr(affinity_mod, "_default_store", aff_store)

    # Interactive path publishes warm target for (principal, model_key, session_id).
    target = CacheAffinityTarget(
        provider="openai",
        account="acct-1",
        model_id="gpt-4o",
        registry_model="gpt-4o",
    )
    affinity_mod.publish_successful_candidate(
        CacheAffinityCandidate(
            principal_name="app-batch-1",
            model_key="gpt-4o",
            client_session_id="shared-sess-1",
            target=target,
        )
    )
    # Batch execution context looks up the SAME canonical namespace (route-level).
    recalled = aff_store.recall_for_route(
        principal_name="app-batch-1",
        provider="",
        account="",
        model_key="gpt-4o",
        client_session_id="shared-sess-1",
    )
    assert recalled is not None
    assert recalled.provider == "openai"
    assert recalled.account == "acct-1"

    # Truthful microbatch status: runtime_wired=False, operational=False even if config enables it.
    status = build_feature_status(
        active_config=SimpleNamespace(microbatch_enabled=True),
        batch_policy={"enabled": True},
    )
    assert status["microbatch"]["runtime_wired"] is False
    assert status["microbatch"]["operational"] is False


def test_r31_025_watched_log_file_rotation_retention_concurrency_and_permission_resilience(tmp_path, monkeypatch):
    """R31-025: WatchedLogFile rotates on max_bytes, prunes expired archives, handles concurrent writes and permission errors."""
    import os
    import time
    from gateway.observability.logging import WatchedLogFile

    log_path = tmp_path / "gateway.jsonl"
    wlf = WatchedLogFile(str(log_path), max_bytes=256, retention_days=7)
    try:
        # Concurrent writes trigger size rotation cleanly without raising.
        errors: list[Exception] = []

        def _writer(tid: int) -> None:
            try:
                for i in range(15):
                    wlf.write(json.dumps({"tid": tid, "i": i, "pad": "x" * 30}) + "\n")
            except Exception as exc:
                errors.append(exc)

        threads = [threading.Thread(target=_writer, args=(t,)) for t in range(3)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=10.0)
        assert errors == []

        rotated = [p for p in tmp_path.iterdir() if p.name.startswith("gateway.jsonl.")]
        assert len(rotated) >= 1

        # Create an expired rotated archive (10 days old) and verify retention pruning removes ONLY expired files.
        old_archive = tmp_path / "gateway.jsonl.expired"
        old_archive.write_text('{"old":true}\n', encoding="utf-8")
        old_mtime = time.time() - (10 * 86400.0)
        os.utime(old_archive, (old_mtime, old_mtime))
        pruned = wlf.prune_rotated_logs()
        assert pruned >= 1
        assert not old_archive.exists()

        # Permission-error resilience during rotation must not crash writes.
        orig_replace = os.replace
        monkeypatch.setattr(os, "replace", lambda *a, **kw: (_ for _ in ()).throw(PermissionError("denied")))
        wlf.write('{"after_perm_error":"x"}\n' * 15)
        monkeypatch.setattr(os, "replace", orig_replace)
    finally:
        wlf.close()
