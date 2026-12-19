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
- Model capability metadata distinguishes declared-supported,
  explicitly-unsupported, and unknown. Unknown claims defer to the
  candidate's own (provider, environment) adapter binding — never to
  another environment's feature declarations. Explicit gaps reject
  without dispatch.
- Alias and registry membership reads are fail-closed: an
  indeterminate lookup raises a typed routing error instead of
  misclassifying the request as an unregistered direct model.
  Production callers use `Router.is_alias()` and
  `Router.is_registered_model()`; they do not inspect router internals.
- The explicit-model routing mode is explicit configuration
  (`direct_model_mode`: `strict` registry-only, or `provider_passthrough`
  binding an undeclared non-alias id to its authorized inbound provider).
  It is never inferred from registry population. Aliases and declared
  targets always use strict registry resolution.
- The executable adapter is resolved once per request by
  `gateway/router/adapter_selection.py::select_adapter_for_target`.
  Routing validation and dispatch share it; neither reconstructs the
  provider/environment order on its own.
- Permanent requirement mismatches (capability, context, budget) map to
  422 `model_requirements_unsatisfied`, never to a retryable 503;
  temporary health failures keep 503.
- Context eligibility includes estimated prompt tokens plus any declared
  reserved output tokens. A missing model window is represented as unknown in
  the routing decision, not as a verified unlimited capacity. Estimate
  parameters such as `chars_per_token` come from the request's pinned
  generation config, with handler config reserved for legacy plans that lack
  a generation config.
- Route health, credential health, and provider selection are separate state
  owners. A health projection must not invent a routing decision.
- Candidate ordering for aliases incorporates secondary cost preference: among
  candidates not explicitly ordered by operator preferred_targets or eligible
  successful-session affinity, free capacity (freeinference / $0.00 pricing)
  is evaluated first, then lower-cost options, without violating explicit
  routing priority or budgets. Operator preferred_targets outrank affinity.
- Cache affinity is preference only and is learned after validated request
  success and downstream delivery. Binding carries an immutable candidate;
  rejected, failed, cancelled, incomplete, and uncertain requests do not
  establish a new successful-session preference.

## Verification

Use `test_gateway_models_router.py`, `test_gateway_runtime_routing.py`,
`test_locus_gateway_provider_routing.py`, and
`test_gateway_target_admission_scope.py`. Verify both an explicitly permitted
fallback and a denied/unconfigured fallback, plus target identity across a
retry when that path changes.
