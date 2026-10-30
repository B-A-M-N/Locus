# Gateway stabilization qualification

## Qualified source and policy

Authoritative source remains `/home/bamn/FI-gateway-release`, branch
`feat/security-principal`; rollout base is `ed32485`. The candidate is the
existing `fix/streaming-backpressure` branch. The legacy monolith is retained
under `ARCHIVE/`; executable handler wiring is in `gateway/runtime/entrypoint.py`.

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
