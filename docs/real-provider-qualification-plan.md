# Bounded real-provider qualification plan

This plan is for an operator-approved canary after a source-qualified release
is staged and the deployed gateway passes its readiness and release-identity
gate. No live provider request is authorized by this document. Synthetic
fixtures and installed-wheel smoke tests do not establish provider behavior.

## Authorization and bounds

Before execution, record the selected provider, account, model IDs, gateway
release ID, caller identity, maximum request count, input/output token caps,
maximum spend, observation window, and operator approval. Use synthetic prompts
with no customer data. Stop at the first identity mismatch, duplicate
submission, unexpected retry, incomplete terminal, accounting anomaly, or
spend-bound violation. Keep all current concurrency ceilings unchanged.

The gateway must be deployed with authenticated caller credentials and
explicit provider/account/model bindings. Confirm the same model appears in
the authenticated `GET /v1/models` catalog before testing it.

## Request cases

For one selected model, run a small initial sample (five requests per case,
one at a time):

1. A nonstreaming OpenAI-compatible chat completion through the provider
   directly and through Locus, with equivalent payloads.
2. A streaming chat completion through both paths. Require the provider's
   terminal event (`[DONE]`, `message_stop`, or `response.completed`, as
   appropriate) before counting success.
3. An OpenAI Responses request and an Anthropic-compatible messages request
   through Locus only when those dialects are supported by the selected
   provider/account/model configuration. Otherwise record the path as
   unqualified.
4. One client cancellation after dispatch, with a unique request label. Verify
   that admission and credential reservations return to baseline and that an
   uncertain upstream outcome is not replayed.
5. A bounded provider failure case using a documented, non-billable provider
   failure mode if available. Verify retry count and that a single logical
   request does not create a retry storm.

Keep a client request ID and provider request ID when the provider returns
one. Compare logs and provider-side usage records where available to confirm
that successful calls were submitted once and that provider, account, and
model identities match dispatch and accounting evidence. Never record prompt
or response content in operational telemetry.

## Shared-capacity check

After the single-request cases pass, run a short two-client contention window
within the explicitly approved request and spend bounds. One client should
hold no more than its configured per-client ceiling while the second submits
one request. Confirm the second client obtains service within the configured
queue deadline, the global ceiling is respected, and all reservations return
to baseline. Do not raise ceilings based on this small sample.

## Measurements and stop conditions

Record one row per request with path (direct or gateway), provider/account/
model identity, wall duration, gateway admission wait, terminal outcome,
retry count, cancellation state, and provider-side failure category when
observable. Report p50 and p95 separately for direct duration, gateway total
duration, and gateway admission wait. Compare equivalent requests in
interleaved order; do not attribute one sequential direct-versus-gateway
difference to Locus without accounting for upstream variation.

Stop immediately if a successful call is submitted more than once, a stream
without valid terminal evidence is counted as successful, cancellation leaks
a reservation, failures trigger repeated attempts, a constrained client
monopolizes shared capacity, or dispatch/accounting identities differ. Keep
the evidence content-free and label this qualification as live-provider
evidence, separate from synthetic qualification and deployment readiness.
