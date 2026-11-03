# Locus agent guide

## Purpose

Locus is the local inference gateway and control plane. It owns request
admission, provider routing, credential selection, stream delivery, usage and
failure accounting, and operational status. Providers own inference. Do not
turn Locus into a model selector or autonomous orchestration agent.

## Start every task here

1. Read this contract and every `AGENTS.md` from the repository root through
   the target directory. Read the relevant `README.md` sections, then inspect
   `git status --short` and the existing diff. Preserve unrelated changes.
2. Trace the actual entry point and state owner for the path being changed.
   Read the focused implementation, its tests, and the applicable test-impact
   group before changing interfaces. Surface the binding contract in the task
   notes or change summary.
3. Make the smallest root-cause change. Add a regression case for the failure
   or behavior being changed. Do not create a second state owner or duplicate
   a provider, admission, retry, or stream policy.
4. Run focused tests first. Run the full suite when shared runtime, routing,
   admission, credentials, streaming, or packaging behavior changes.
5. Report observed behavior and test evidence separately. Mark live-provider
   behavior unqualified unless it was actually exercised.
6. At closeout, update only the owning contract and affected parent contract
   when code changes alter an invariant or workflow. Reconcile README claims
   against the current code path; tests alone do not prove live integration.

## Audit disposition and verification

- Every audit must assign each material finding exactly one disposition:
  `FIXED`, `VERIFIED NON-ISSUE`, `ACCEPTED RISK`, `DEFERRED`, or `BLOCKED`.
- A finding marked `FIXED` is not complete until its change is independently
  verified. Verification must be performed through a separate review or
  evidence path from the implementation step; report that evidence separately
  from the observed behavior.
- Advance to a dependent audit only when no unresolved finding invalidates
  that next audit. Keep unresolved findings visible with their disposition and
  reason; do not imply that the audit passed as a whole when material findings
  remain open.

## Source map

- `locus_gateway.py`, `gateway/runtime/entrypoint.py`: canonical startup and
  request server entry points. `fi_gateway.py` remains a compatibility shim.
- `gateway/runtime/`: request lifecycle, generation pinning, routing,
  admission integration, response delivery, operator controls, and startup.
- `gateway/admission*.py`: bounded admission, reservations, queueing, and
  release accounting.
- `gateway/providers/` and `gateway/router/`: provider adapters, transport,
  routing, and provider-specific stream semantics.
- `gateway/credentials/` and `gateway/security/`: managed credentials,
  caller identity, authorization, and secret handling.
- `gateway/streaming*.py` and `gateway/runtime/http_precommit*.py`: SSE
  framing, stream evidence, precommit protection, and terminal outcomes.
- `gateway/observability/`, `gateway/runtime/http_attempt_record.py`, and
  `gateway/dashboard*.py`: request evidence and dashboard projections.
- `ops/launch_locus.py`: installed launcher and managed key loading.
- `ops/test_impact.py`: risk-based test groups.
- `benchmarks/`: synthetic transport and throughput qualifications. These do
  not prove real provider latency.
- Top-level `test_*.py`: unit and integration tests, including loopback
  upstream fixtures.

## Contract hierarchy

- This file owns product-wide engineering rules and change workflow.
- `gateway/AGENTS.md` owns the request path, lifecycle, admission, generation,
  and operational-evidence boundaries.
- `gateway/security/AGENTS.md` owns identity, authorization, and credential
  trust boundaries.
- `gateway/router/AGENTS.md` owns destination selection and fallback rules.
- A child file is binding within its subtree. If contracts appear to conflict,
  stop and reconcile them against the owning implementation and tests before
  changing behavior.

## Engineering rules

- Add new configuration under the canonical `LOCUS_*` prefix. Keep existing
  `FI_GW_*` and `FI_GATEWAY_*` aliases only for compatibility; do not add new
  legacy-prefixed settings. Some older feature flags are read directly rather
  than through the alias resolver, so verify the actual lookup before
  documenting or renaming a setting.
- Never print, log, commit, or place credentials in test output. Use managed
  credential loading and opaque fingerprints. Do not copy provider keys into
  client-auth settings.
- Preserve provider/account credential isolation, fail-closed authorization,
  bounded retries, and cancellation propagation. A `200`, process exit, or
  model self-report alone is not proof of a complete valid stream.
- Keep admission acquisition time separate from actual queue exposure;
  historical records without queue-entry evidence remain unknown.
- Keep prompt and response contents out of operational telemetry. Record
  bounded timings, counts, typed outcomes, and approved provider identifiers.
- Treat interrupted or ambiguous upstream work as uncertain. Do not retry an
  operation whose side effects or completion status are unknown.
- Keep interactive streams immediate. Do not add batching delays or a
  microbatch scheduler without a measured workload and explicit provider
  support.
- Connection reuse is opt-in. Qualify clean EOF reuse, cancellation/truncation
  discard, credential isolation, stale sockets, and bounded pool behavior
  before changing deployed settings.
- Do not edit OCO or other repositories as part of Locus work.

## Workflows

### Code change

1. Identify the owning module and current contract.
2. Reproduce the defect with a focused test or content-free production trace.
3. Change the owner of the behavior rather than patching multiple callers.
4. Run focused tests, then the affected regression group. Use the full suite
   for shared boundaries.
5. Confirm the test-impact manifest group exists with `--check` and run that
   group for shared boundaries.
6. Inspect the final diff and confirm unrelated work remains intact.

### Latency or throughput investigation

1. Separate proxy-entry-to-provider-send setup, admission wait, post-admission
   preparation, outbound connect setup, request write, response header wait,
   first upstream byte, first semantic output, precommit hold, gateway
   parsing, downstream write blocking, and total duration.
2. Use `python3 benchmarks/benchmark_connection_reuse.py` for the local
   FreeInference-adapter transport fixture. Label its results synthetic.
3. `python3 benchmarks/compare_fi_latency.py` sends one direct provider request
   and one through the local gateway. It contacts a live provider, consumes
   inference quota, and prints timings only; run it only for an explicitly
   authorized, bounded canary.
4. Do not attribute a sequential direct-versus-gateway difference to Locus
   without accounting for upstream variation. Prefer per-request gateway
   phase evidence and repeated comparable samples.

### Test and release checks

- Focused tests: `python3 -m pytest -q -p no:cacheprovider <test files>`.
- Full suite: `PYTHONDONTWRITEBYTECODE=1 python3 -m pytest -q -p no:cacheprovider`.
- Impact groups: `python3 ops/test_impact.py --list`, then
  `python3 ops/test_impact.py <group> --check` before running a group.
- Packaging changes must preserve the standard-library-only core and explicit
  package list in `pyproject.toml`.
- Synthetic benchmarks, mocked providers, staging, and production are
  different evidence classes; label each one accurately.

### Live operations

- `locus status`, `locus pause`, `locus resume`, `locus stop`, and
  `locus route pause|resume` use the authenticated local control socket.
- Do not restart a shared gateway, edit its systemd configuration, or send
  live provider traffic unless the user explicitly authorizes that exact
  operation. Check the target unit, active PID, and bound port before an
  authorized restart.
- A restarted process must be checked through its startup receipt and
  content-free route evidence. Do not assume a checkout edit is deployed.

## Documentation scope

Keep this file operational and concise. Update it when source ownership,
commands, safety boundaries, or test workflows materially change. Do not add
generated project inventories or extra workflow documents unless requested.
