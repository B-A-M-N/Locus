from gateway.admission_controller import AdmissionController
from gateway.config import GatewayConfig
from gateway.runtime.coordinator_attempt_execution import make_target_dispatch_key


def _controller(clock):
    config = GatewayConfig(
        adaptive_capacity_mode="shadow", max_concurrent_global=8,
        max_concurrent_per_model=8, model_max_concurrent=8,
    )
    return AdmissionController(config, clock=clock)


def _target(provider, account, model="shared-model", endpoint="/v1/chat/completions"):
    return make_target_dispatch_key(
        provider=provider, account=account, environment="staging",
        model=model, endpoint=endpoint,
    )


def test_declared_account_429_isolated_by_provider_and_account():
    now = [100.0]
    ctl = _controller(lambda: now[0])
    a = _target("provider-a", "account-a")
    b = _target("provider-b", "account-b")
    ctl.reconcile_scope_targets({"shared-model": {a, b}})
    ctl.report_429(
        retry_after="30", model="shared-model", scope="account",
        scope_source="header", target_key=a,
    )
    ready_a = ctl.retry_readiness("a", 1, "shared-model", target_key=a)
    ready_b = ctl.retry_readiness("b", 1, "shared-model", target_key=b)
    assert ready_a["rejection_reason"] == "rate_limit_backoff"
    assert ready_a["rate_limit_scope"] == "account"
    assert ready_a["retry_after_seconds"] >= 29
    assert ready_b["rejection_reason"] == ""
    assert ready_b["retry_after_seconds"] == 0
    status = ctl.get_status()
    active = [row for row in status["scoped_account_rate_limits"].values()
              if row["active"]]
    assert len(active) == 1
    assert active[0]["provider"] == "provider-a"
    assert active[0]["account"] == "account-a"


def test_model_429_applies_across_endpoints_for_same_provider_model():
    now = [100.0]
    ctl = _controller(lambda: now[0])
    chat = _target("provider-a", "account-a", endpoint="/v1/chat/completions")
    responses = _target("provider-a", "account-a", endpoint="/v1/responses")
    other = _target("provider-b", "account-b", endpoint="/v1/responses")
    ctl.reconcile_scope_targets({"shared-model": {chat, responses, other}})
    ctl.report_429(
        retry_after="30", model="shared-model", scope="model",
        scope_source="body", target_key=chat,
    )
    same_quota = ctl.retry_readiness(
        "responses", 1, "shared-model", target_key=responses,
    )
    other_provider = ctl.retry_readiness(
        "other", 1, "shared-model", target_key=other,
    )
    assert same_quota["rejection_reason"] == "model_paused"
    assert same_quota["rate_limit_scope"] == "model"
    assert same_quota["rate_limit_scope_source"] == "body"
    assert same_quota["retry_after_seconds"] >= 29
    assert other_provider["rejection_reason"] == ""


def test_model_429_applies_across_environments_for_same_account():
    now = [100.0]
    ctl = _controller(lambda: now[0])
    first = make_target_dispatch_key("provider-a", "account-a", "staging", "shared-model", "/v1/chat")
    second = make_target_dispatch_key("provider-a", "account-a", "production", "shared-model", "/v1/responses")
    ctl.report_429(retry_after="30", model="shared-model", scope="model", target_key=first)
    assert ctl.retry_readiness("b", 1, "shared-model", target_key=second)["rejection_reason"] == "model_paused"


def test_late_success_never_clears_an_active_model_retry_after():
    for success_first in (False, True):
        now = [100.0]
        ctl = _controller(lambda: now[0])
        target = _target("provider-a", "account-a")
        ctl.reconcile_scope_targets({"shared-model": {target}})
        if success_first:
            ctl.report_success(model="shared-model", target_key=target)
        ctl.report_429(
            retry_after="30", model="shared-model", scope="model",
            target_key=target,
        )
        if not success_first:
            ctl.report_success(model="shared-model", target_key=target)
        blocked = ctl.retry_readiness(
            "client", 1, "shared-model", target_key=target,
        )
        assert blocked["rejection_reason"] == "model_paused"
        assert blocked["retry_after_seconds"] >= 29

        now[0] += 31
        recovered = ctl.retry_readiness(
            "client", 1, "shared-model", target_key=target,
        )
        assert recovered["rejection_reason"] == ""
        assert recovered["retry_after_seconds"] == 0


def test_unknown_scope_429_with_validated_identity_stays_on_that_account():
    now = [100.0]
    ctl = _controller(lambda: now[0])
    a = _target("provider-a", "account-a")
    b = _target("provider-b", "account-b")
    ctl.reconcile_scope_targets({"shared-model": {a, b}})
    ctl.report_429(retry_after="30", model="shared-model", target_key=a)
    blocked = ctl.retry_readiness("a", 1, "shared-model", target_key=a)
    other = ctl.retry_readiness("b", 1, "shared-model", target_key=b)
    assert blocked["rejection_reason"] == "rate_limit_backoff"
    assert blocked["rate_limit_scope"] == "unknown"
    assert blocked["retry_after_seconds"] >= 29
    assert other["rejection_reason"] == ""
    assert other["retry_after_seconds"] == 0
    status = ctl.get_status()
    active = [row for row in status["scoped_account_rate_limits"].values()
              if row["active"]]
    assert len(active) == 1
    assert active[0]["provider"] == "provider-a"
    assert active[0]["account"] == "account-a"

    now[0] += 31
    recovered = ctl.retry_readiness("a", 1, "shared-model", target_key=a)
    assert recovered["rejection_reason"] == ""


def test_queued_wakeup_respects_scoped_deadline_and_other_provider():
    now = [100.0]
    ctl = AdmissionController(GatewayConfig(
        adaptive_capacity_mode="shadow", max_concurrent_global=1,
        max_concurrent_per_model=8, model_max_concurrent=8,
    ), clock=lambda: now[0])
    a = _target("provider-a", "account-a")
    b = _target("provider-b", "account-b")
    ctl.reconcile_scope_targets({"shared-model": {a, b}})
    held = ctl.request_admission("holder", 1, 60, "shared-model", target_key=b)
    assert held is not None and held.is_set()
    queued_a = ctl.request_admission("a", 1, 60, "shared-model", target_key=a)
    queued_b = ctl.request_admission("b", 1, 60, "shared-model", target_key=b)
    assert queued_a is not None and not queued_a.is_set()
    assert queued_b is not None and not queued_b.is_set()
    ctl.report_429(retry_after="30", model="shared-model", target_key=a)
    ctl.release("holder", 1, "shared-model", ticket=held)
    assert queued_b.is_set()
    assert not queued_a.is_set()
    ctl.release("b", 1, "shared-model", ticket=queued_b)
    assert not queued_a.is_set()
    now[0] += 31
    with ctl._condition:
        ctl._try_admit_next()
    assert queued_a.is_set()
    ctl.release("a", 1, "shared-model", ticket=queued_a)
    ctl.close()


def test_unrelated_success_does_not_clear_scoped_account_deadline():
    now = [100.0]
    ctl = _controller(lambda: now[0])
    a = _target("provider-a", "account-a")
    b = _target("provider-b", "account-b")
    ctl.report_429(retry_after="30", model="shared-model", target_key=a)
    ctl.report_success(model="shared-model", target_key=b)
    blocked = ctl.request_admission("a", 1, 1, "shared-model", target_key=a)
    assert blocked is None
    ready = ctl.request_admission("b", 1, 1, "shared-model", target_key=b)
    assert ready is not None and ready.is_set()
    ctl.release("b", 1, "shared-model", ticket=ready)
    assert ctl.retry_readiness("a", 1, "shared-model", target_key=a)["retry_after_seconds"] == 30
    ctl.close()


def test_unknown_scope_429_without_validated_identity_fails_closed():
    now = [100.0]
    ctl = _controller(lambda: now[0])
    a = _target("provider-a", "account-a")
    b = _target("provider-b", "account-b")
    ctl.reconcile_scope_targets({"shared-model": {a, b}})
    ctl.report_429(retry_after="30", model="shared-model")
    assert ctl.retry_readiness("a", 1, "shared-model", target_key=a)["rejection_reason"] == "rate_limit_backoff"
    assert ctl.retry_readiness("b", 1, "shared-model", target_key=b)["rejection_reason"] == "rate_limit_backoff"


def test_unpinned_provider_fields_do_not_validate_identity():
    now = [100.0]
    ctl = _controller(lambda: now[0])
    a = _target("provider-a", "account-a")
    b = _target("provider-b", "account-b")
    ctl.reconcile_scope_targets({"shared-model": {a, b}})
    ctl.report_429(retry_after="30", model="shared-model",
                   provider="provider-a", account="account-a")
    assert ctl.retry_readiness("b", 1, "shared-model", target_key=b)["rejection_reason"] == "rate_limit_backoff"


def test_unpinned_model_scope_does_not_authorize_other_target():
    now = [100.0]
    ctl = _controller(lambda: now[0])
    b = _target("provider-b", "account-b", model="other-model")
    ctl.report_429(retry_after="30", model="shared-model", scope="model")
    assert ctl.retry_readiness("b", 1, "other-model", target_key=b)["rejection_reason"] == "rate_limit_backoff"


def test_incomplete_model_target_fails_closed():
    now = [100.0]
    ctl = _controller(lambda: now[0])
    b = _target("provider-b", "account-b", model="other-model")
    ctl.report_429(retry_after="30", model="shared-model", scope="model",
                   target_key=_target("", "", model="shared-model"))
    assert ctl.retry_readiness("b", 1, "other-model", target_key=b)["rejection_reason"] == "rate_limit_backoff"


def test_conflicting_explicit_identity_fails_closed():
    now = [100.0]
    ctl = _controller(lambda: now[0])
    a = _target("provider-a", "account-a")
    b = _target("provider-b", "account-b")
    ctl.reconcile_scope_targets({"shared-model": {a, b}})
    ctl.report_429(retry_after="30", model="shared-model", target_key=a,
                   provider="provider-b", account="account-b")
    assert ctl.retry_readiness("a", 1, "shared-model", target_key=a)["rejection_reason"] == "rate_limit_backoff"
    assert ctl.retry_readiness("b", 1, "shared-model", target_key=b)["rejection_reason"] == "rate_limit_backoff"


def test_model_scope_with_conflicting_identity_fails_closed():
    now = [100.0]
    ctl = _controller(lambda: now[0])
    a = _target("provider-a", "account-a")
    b = _target("provider-b", "account-b")
    ctl.reconcile_scope_targets({"shared-model": {a, b}})
    ctl.report_429(retry_after="30", model="shared-model", scope="model",
                   target_key=a, provider="provider-b", account="account-b")
    assert ctl.retry_readiness("b", 1, "shared-model", target_key=b)["rejection_reason"] == "rate_limit_backoff"


def test_scoped_rate_limit_table_saturation_has_explicit_controller_fallback():
    now = [100.0]
    ctl = _controller(lambda: now[0])
    a = _target("provider-a", "account-a")
    b = _target("provider-b", "account-b")
    ctl.reconcile_scope_targets({"shared-model": {a, b}})
    ctl._max_scoped_account_rate_states = 1
    ctl._scoped_account_rate_limits.clear()
    ctl.report_429(retry_after="30", model="shared-model", target_key=a)
    # The table is saturated by an active deadline. The next unknown-scope
    # identity must not evict it or silently widen only Provider A.
    ctl.report_429(retry_after="30", model="shared-model", target_key=b)
    assert ctl.retry_readiness("a", 1, "shared-model", target_key=a)["rejection_reason"] == "rate_limit_backoff"
    assert ctl.retry_readiness("b", 1, "shared-model", target_key=b)["rejection_reason"] == "rate_limit_backoff"
    assert len(ctl._scoped_account_rate_limits) == 1
    assert ctl._account_rate_limit.not_before > now[0]
    assert ctl._account_rate_limit.scope_source == "unknown"
    assert ctl.get_status()["account_rate_limit"]["reason"] == "scoped_account_rate_limit_table_exhausted"
    c = _target("provider-c", "account-c")
    assert ctl.retry_readiness("c", 1, "shared-model", target_key=c)["rate_limit_reason"] == "scoped_account_rate_limit_table_exhausted"
    now[0] += 31
    assert ctl.retry_readiness("c", 1, "shared-model", target_key=c)["rejection_reason"] == ""


def test_model_rate_limit_table_saturation_is_explicit():
    now = [100.0]
    ctl = _controller(lambda: now[0])
    a = _target("provider-a", "account-a")
    b = _target("provider-b", "account-b")
    c = _target("provider-c", "account-c")
    ctl.reconcile_scope_targets({"shared-model": {a, b, c}})
    ctl._max_model_rate_limit_states = 1
    ctl.report_429(retry_after="30", model="shared-model", scope="model", scope_source="header", target_key=a)
    ctl.report_429(retry_after="30", model="shared-model", scope="model", scope_source="header", target_key=b)
    status = ctl.get_status()["account_rate_limit"]
    assert status["reason"] == "model_rate_limit_table_exhausted"
    assert status["scope"] == "unknown"
    assert ctl.retry_readiness("c", 1, "shared-model", target_key=c)["rate_limit_reason"] == status["reason"]
    now[0] += 31
    assert ctl.retry_readiness("c", 1, "shared-model", target_key=c)["rejection_reason"] == ""
