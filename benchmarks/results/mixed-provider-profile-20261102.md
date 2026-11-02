# Mixed provider capacity profile — 2026-11-02

## Scope

This is an isolated synthetic qualification of the checkout at `21c6dce`.
The harness uses the composed gateway, local loopback mock upstreams, twelve
distinct fake authenticated caller credentials, and separate FreeInference
production, FreeInference staging, Meta, and OpenRouter routes. Meta receives
40% of offered traffic to model the Spark implementation priority. Each mock
streams a short response with a configured 35 ms delay. No real provider,
production credential, or production socket was used.

The profile corrects two gaps in the prior harness: it represented only four
clients and did not model FreeInference staging independently. Its result is
not a measurement of upstream provider capacity or real inference latency.

## Tested configuration

| Control | Value |
|---|---:|
| Global ceiling | 24 / 32 / 40 |
| Synthetic clients | 12 distinct authenticated identities |
| Per-client / per-credential ceiling | 4 / 12 |
| Per-model initial / adaptive ceiling | 8 / 12, then 8 / 16 at global 40 |
| Provider ceilings (FI prod / FI staging / Meta / OpenRouter) | 16 / 8 / 24 / 12 |
| Global / per-client queue | 96 / 16 |
| Maximum admission wait | 25 s |
| Worker pool | 128 |
| Offered concurrent requests | 48 / 64 / 80 |
| Runtime sampling interval | 50 ms |

Provider ceilings above are controlled mock-profile values, not recommended
production allocations. The harness assigns each client requests evenly and
uses authenticated credentials so per-client counters remain independent.

## Results

| Global | Model ceiling | Requests completed | Elapsed | Goodput | Peak active | Peak queue | Meta TTFT p95 | Meta admission p95 | Errors / rejects |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 24 current-like | 8 | 96 | 13.3 s | 7.2/s | 24 | 11 | 6.67 s | 2.22 s | 0 / 0 |
| 24 | 12 | 288 | 9.5 s | 30.3/s | 24 | 24 | 1.80 s | 0.91 s | 0 / 0 |
| 32 | 12 | 256 | 11.1 s | 23.2/s | 32 | 30 | 3.49 s | 2.98 s | 0 / 0 |
| 40 | 12 | 240 | 12.4 s | 19.4/s | 32 | 47 | 4.36 s | 3.47 s | 0 / 0 |
| 40 | 16 | 400 | 19.8 s | 20.2/s | 38 | 40 | 4.51 s | 3.52 s | 0 / 0 |

The 24, 32, and 40 runs reported a Jain completion-rate index of 1.0 across
the twelve test clients. Model limits adapted from 8 to 10 in the 12-ceiling
profiles; the longer ceiling-16 run reached 12. All runs drained to zero
active reservations and zero queued requests. A separate 40-limit cancellation
run requested and observed all 12 downstream cancellations; it also drained
cleanly with no remaining worker threads.

The `24 current-like` row used client 4, credential 64, model 8/8, queue
64/16, and the 25-second wait. It completed only two waves during the bounded
observation and is too short and noisy to compare as a throughput estimate.

The result series is not stable enough to select a production increase. An
earlier exploratory batch ranked 32/40 ahead of 24; the final lower-overhead
series ranked 24 ahead of 32 and 40. This reversal shows sensitivity to host
and run conditions. The later runs also show rising Meta queue time and TTFT
as offered concurrency increases, despite zero mock upstream errors. These
observations support retaining the current global-24 baseline and deferring
any increase until a repeatable qualification and separately authorized
provider-capacity canary exist. They do not prove real Meta or FI saturation.

## Deployment evidence and disposition

The authenticated status endpoint for the active process reported global 24,
per-client 4, per-credential 64, model initial/ceiling 8/8, 25-second maximum
queue wait, and provider ceilings FI production 96, FI staging 96, Meta 96,
OpenRouter 64, and Jev 64. It reported no permission-grant or client-quota
entries and three active client counters. No identity-mode override or
environment file appears in the active unit or its drop-ins. The immutable
release defaults `LOCUS_CLIENT_IDENTITY_MODE` to `cooperative`; the status
payload does not disclose a possible systemd-manager override, so production
fleet identity isolation remains unverified. A raw systemd environment query
was rejected by automatic review because it could expose credentials. The
active process is the `e41b70da` rollback; this checkout profile has not been
deployed.

- **FIXED — synthetic fleet harness coverage:** four mock routes, twelve
  authenticated test clients, per-client outcomes, fairness, and adaptive
  model-capacity observations are now represented. Regression tests and the
  controlled loopback runs verify the harness behavior.
- **DEFERRED — production capacity increase:** keep global 24. The synthetic
  profile does not support a reliable 32 or 40 recommendation, and no live
  provider capacity evidence was collected.
- **DEFERRED — deployed identity isolation:** the immutable release defaults
  to cooperative labels and the authenticated status payload does not report
  active identity mode or credential count. A raw service-environment query
  was rejected by automatic review for credential-disclosure risk. Obtain an
  operator-supplied sanitized runtime configuration view before certifying
  fleet isolation.

Raw request-free summaries:

- [`global 24`](mixed-provider-profile-20261102-global24.json)
- [`global 24, current-like limits`](mixed-provider-profile-20261102-global24-current-like.json)
- [`global 32`](mixed-provider-profile-20261102-global32.json)
- [`global 40`](mixed-provider-profile-20261102-global40.json)
- [`global 40, model ceiling 16`](mixed-provider-profile-20261102-global40-ceiling16.json)
- [`global 40 cancellation`](mixed-provider-profile-20261102-global40-cancel.json)

The benchmark records aggregate timings, status counts, per-client completion
and admission-wait summaries, and runtime capacity samples. It does not record
request or response bodies or credential values.
