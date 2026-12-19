from gateway.dashboard_batch_projection import project_batch_live_status


def test_batch_budget_uses_gateway_effective_settings_not_batch_list_payload():
    projection = project_batch_live_status(
        {"enabled": True, "jobs": [{"state": "queued"}, {"state": "running"}],
         "count": 2},
        {"settings": {"batch_budget_usd": 25.0}, "accounting": {
            "available": True, "accounting_mode": "sqlite",
            "budget_mode": "enforce", "price_version": "catalog-v3",
            "durable_ledger_health": {"state": "PASS"},
        }},
    )

    assert projection["budget"] == {
        "configured": True, "budget_usd": 25.0, "enforced": True,
        "degraded": False, "unverified": False,
    }
    assert projection["states"] == {"queued": 1, "running": 1}
    assert projection["reported_job_count"] == 2


def test_conflicting_dashboard_process_environment_cannot_claim_enforcement():
    # The pure projection consumes only the authenticated gateway status. A
    # dashboard configured for durable/enforce cannot upgrade an observe-mode
    # memory gateway into an enforced budget.
    projection = project_batch_live_status(
        {"jobs": [], "budget_usd": 1000.0},
        {"settings": {"batch_budget_usd": 25.0}, "accounting": {
            "available": True, "accounting_mode": "memory",
            "budget_mode": "observe", "price_version": "catalog-v3",
            "degraded": False,
            "durable_ledger_health": {"state": "NOT_CONFIGURED"},
        }, "accounting_degraded": True},
    )

    assert projection["budget"] == {
        "configured": True, "budget_usd": 25.0, "enforced": False,
        "degraded": True, "unverified": False,
    }


def test_malformed_or_missing_gateway_budget_fails_closed():
    projection = project_batch_live_status(
        {"jobs": "invalid", "count": True},
        {"settings": {"batch_budget_usd": float("nan")},
         "accounting": {"available": True, "budget_mode": "enforce",
                        "accounting_mode": "durable", "price_version": "v1",
                        "durable_ledger_health": {"state": "PASS"}}},
    )

    assert projection["budget"]["configured"] is False
    assert projection["budget"]["budget_usd"] == 0.0
    assert projection["budget"]["enforced"] is False
    assert projection["listed_jobs"] == 0
    assert projection["reported_job_count"] is None

    overflow = project_batch_live_status(
        {"jobs": []}, {"settings": {"batch_budget_usd": 10 ** 10000}})
    assert overflow["budget"]["budget_usd"] == 0.0
