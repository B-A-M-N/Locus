# Routing contract

## Ownership

`gateway/router/` owns destination resolution and fallback eligibility.
Provider adapters own provider-specific request and stream semantics;
admission and credential modules own their respective capacity and secret
state.

## Binding invariants

- Keep provider, account, route/environment, and model identities distinct.
- An explicit requested model is never silently replaced. A fallback is
  eligible only when the operator permitted that target or declared it in the
  same equivalence group.
- Resolve and validate the destination before admission and dispatch. Pin the
  selected target for the logical request and its retries; a retry must not
  drift to another provider/account/model.
- Capability checks must reject a request when an adapter cannot preserve a
  requested feature. Do not silently weaken streaming, tool, reasoning, or
  structured-output semantics.
- Context eligibility includes estimated prompt tokens plus any declared
  reserved output tokens. A missing model window is represented as unknown in
  the routing decision, not as a verified unlimited capacity.
- Route health, credential health, and provider selection are separate state
  owners. A health projection must not invent a routing decision.

## Verification

Use `test_gateway_models_router.py`, `test_gateway_runtime_routing.py`,
`test_locus_gateway_provider_routing.py`, and
`test_gateway_target_admission_scope.py`. Verify both an explicitly permitted
fallback and a denied/unconfigured fallback, plus target identity across a
retry when that path changes.
