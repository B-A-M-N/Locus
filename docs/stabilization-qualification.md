# Gateway stabilization qualification

## Qualified source and policy

Authoritative source is `/home/bamn/Locus`, branch `feat/security-principal`;
rollout base is `ed32485`. The qualified candidate is commit `ec473e6` on that
branch. The legacy monolith is retained under `ARCHIVE/`; executable handler
wiring is in `gateway/runtime/entrypoint.py`.

Retain shared admission and configured global 24, Meta client 16, shared client
16, and model ceiling 8. Other environments retain their local client limits.
No concurrency increase or adaptive-controller tuning is included. The
experimental predictive admission change was explicitly reverted before final
qualification.

## Proven causes and changes

- Existing live records show upstream HTTP 200 followed by a local
  `precommit_gate`/`precommit_stall_timeout`, then transport/no-progress errors
  and circuit-open/retry-admission failures. Local inspection failures now
  produce `GATEWAY_PRECOMMIT_FAILED` without provider-health penalties,
  fabricated successful completions, or automatic replay. Original upstream
  status and unknown completion are retained in the ledger.
- A deterministic gate regression reproduces a stale watchdog aborting a
  renewed prefix. Deadline renewal and byte publication now share the gate
  lock, and watchdog callbacks recheck the renewed deadline.
- Shared queueing was already delivered by `989fb5d`; it was not reimplemented.
  Additional fixes withdraw expired/disconnected tickets before reservation
  and rotate peer wakeups across shared policy views. Scope tests preserve
  global 24, Meta client 16, independent local client limits, and exact release.
- Unsupported methods now get bounded structured diagnostics and typed JSON
  501 responses, with origin-form checks and connection closure. No new
  upstream methods are enabled. The actual production method causing earlier
  501 reports remains unconfirmed.
- Bounded SSE prefix event counters, last-chunk age, and gate transitions are
  recorded without prompt/response content. Unknown event names collapse to
  a fixed label. Reasoning-only events do not establish assistant output;
  metadata/heartbeats do not establish completed inference. The 15-second
  inspection policy and fail-closed default remain enforced.

The watchdog race is proven by regression, but its contribution to any
particular historical live failure is unproven. A legitimate stream can still
fail inspection if it never supplies sufficient qualifying output; the new
shape diagnostics support further evidence-based protocol qualification.

## Verification evidence

- Broad combined regression before the final telemetry slice: 446 tests and
  44 subtests passed.
- Final stabilization regression after reverting predictive shedding and
  adding telemetry: 314 tests and 9 subtests passed.
- Production shared-guard checkout qualification: 43 tests passed with
  `RUNAWAY_GUARD_HOME=/home/bamn/runaway_guard` at `ee3969a`.
- Real slow-reader test: a 32 MiB scripted stream backpressures before the
  producer reaches 8 MiB; downstream disconnect releases the admission slot
  and credential lease, with one upstream dispatch. This measures producer
  progress, not an exact application-buffer allocation.

See `benchmarks/results/goodput-guard-pinned-ad79714-appendix.md` and its raw
JSON for the dependency-matched final load qualification. All requested
concurrency levels (1, 2, 4, 6, 8, 12, 20) were exercised through the real HTTP
handler using deterministic mock SSE providers. Candidate completed both
20-Muse plus 4-Hermes bursts, 24/24 each; baseline `02c3268` completed 8/24 and
immediately rejected 16. Candidate concurrency-20 completed 20/20 versus 8/20.
Sampled global/model/client peaks stayed within 24/8/16. Circuit openings,
reservation anomalies, and client failures were zero. Sampled process RSS was
60.3 MiB candidate versus 59.0 MiB baseline, including the harness.

Admission/completion/time-to-first-event p50/p95/p99 and per-client distributions
are in the report. Candidate concurrency-20 goodput was 32.056 completed SSE/s
versus 19.125 baseline in the pinned pass. Timings vary substantially across
runs; this supports corrected burst admission and completion counts, not a
promise of production latency or provider capacity.

## External boundary and rollout

Muse retries execute in the packaged binary
`/home/bamn/.local/bin/muse-bin-1.4.14-R7309.1`. Local settings expose
`endpoint_transport` auth/base_url/http_headers, with no discovered retry knob.
Bootstrap traces show `server_error` retries with `max_attempts=10`. Gateway
Retry-After/error semantics cannot enforce that client's retry schedule.

After the explicitly authorized integration, wait for an idle window where
possible, restart the existing systemd user service, and verify startup commit,
code identity, effective limits, liveness, a small authenticated Meta Responses
SSE canary, and correlated natural request outcomes. Do not enable best-effort
inspection or reset shared limits to four. Retain `ed32485` as rollback source;
rollback requires a clean source switch to that revision and a controlled
service restart, never a force reset of uncommitted work. No push is included.

Live qualification is separate from the mock results. A short low-traffic
window cannot establish sustained production goodput or circuit rates. Record
post-rollout evidence separately without changing qualified source identity.

## 2026-10-31 controlled-rollout addendum

This addendum records the later controlled rollout. It is distinct from the
historical candidate results above and from the installed-wheel smoke test.
The active unit launches the Locus checkout through
`/home/bamn/.fi-gateway/launch.py` and `ops/launch_locus.py`; it is not running
the installed wheel. The startup receipt reports commit
`ed4980d1dc9149de992b07b5a4eab0f2015cb23e`, source identity
`9bd89718aebe21b08cd77edf0d660d6ed61a57ce9269e927fb52c779e64363bd`, and
config fingerprint
`a8c7f52bdd97ee44d7c402cdb58b5aeaf7862d39482e0843ec8471d9ca667bec`.

The drop-in sets canonical `LOCUS_MAX_PER_CLIENT=4`; this is the local base
client cap. The Meta environment has its own cap of 16, and the cross-route
shared client cap is 16. The active runtime receipt confirms global 24, model
initial and ceiling 8, and those local/shared client limits. Configured
provider caps are freeinference 96, `meta_model_api` 96, and OpenRouter 64.
The service—not `/proc` environment inspection—provided this effective-config
evidence.

The Meta canary used `/meta/v1/responses`, model `muse-spark-1.3`, and the
managed Meta provider credential. A first 24-token attempt ended with
`UPSTREAM_RESPONSE_INCOMPLETE` after reasoning consumed the output budget; it
was one physical attempt, was not retried, and released admission. The bounded
follow-up set minimal reasoning and a 64-token ceiling and completed with HTTP
200 SSE, `response.completed`, and `LOCUS-CANARY-OK` (56 total tokens). Before
and after the successful request the gateway recorded no queueing or
accounting anomaly, and the canary client/model reservations returned to zero.

These are separate authentication and isolation claims:

- The successful Meta response proves the managed **Meta upstream** credential
  was accepted for that Meta request. The gateway's caller identity mode was
  **cooperative**, using a local client label; the canary does not prove an
  authenticated gateway caller.
- The Meta canary did **not** exercise Jev and is not evidence of Jev key
  isolation. Jev isolation is established separately: the launcher requires
  `LOCUS_JEV_API_KEY`; generation construction compares configured
  environment-key fingerprints and rejects aliases unless an explicit shared
  credential policy allows them; the active generation started with Jev and
  OpenRouter routes and no shared-key override configured. The focused Jev
  isolation/boundary/routing suites passed 55 tests. No live Jev request was
  made during this rollout.

The installed-wheel smoke remains packaging evidence only. The active service
receipt separately identifies the checkout source it loaded. Full pytest,
acceptance, and wheel-smoke results remain tied to the source state recorded
in `TASK-LEDGER.md`; no executable source changed during this rollout.

## 2026-10-31 passive traffic observation

Read-only observation of the active user service at PID 653821, started at
11:57:01 CDT. The request log `/home/bamn/.fi-gateway/gateway-requests.jsonl`
was aggregated from service start through 12:20:29 CDT; request content,
client identities, request IDs, and credentials were not printed. Two
canary-tagged records were excluded. The remaining 364 finalized records had
362 `success` outcomes and two `upstream_error` outcomes. The two failures were
staging-route HTTP 530 responses, each with one physical attempt, no retry,
and no gateway or provider error code; their underlying cause is not
established. The 361 naturally observed SSE records all completed successfully;
no incomplete SSE outcome recurred in this window.

An authenticated shared-budget poll from 12:21:21 to 12:21:31 CDT observed
logical active reservations change 4 → 3 → 1 → 3 → 3 → 2 while the logical
request total increased 405 → 409. Queue depth and accounting anomalies
remained zero at every sample. This demonstrates normal admission turnover
under continuing traffic, but aggregate counters do not identify the release
of each individual request reservation.

At approximately 12:19 CDT, liveness returned HTTP 200 `healthy`; readiness
returned HTTP 503 with `status: unknown` because the optional HealthService was
not configured. Runtime publication was ready at generation 1. Credential
health persistence reported `configured: false`, `degraded: false`; this is no
evidence of a persistence failure, but credential-health telemetry itself is
not configured and cannot be certified from this observation. The authenticated
status payload had no operational views or provider-readiness inventory.
Therefore the controller's `healthy` / closed-circuit snapshot and successful
traffic on active routes do not establish live availability for idle routes.

The provider-availability dashboard/code changes recorded in ledger row 87
were made after this process started and are not loaded by the active service.
The operational views and HealthService remain opt-in with
`LOCUS_OPERATIONAL_VIEWS=1`; no service environment change or restart was
performed as part of this observation. This evidence does not certify
credential health, idle-provider reachability, or the active dashboard change.
