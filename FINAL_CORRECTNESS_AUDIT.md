# FINAL CORRECTNESS AUDIT — FI Gateway `feat/security-principal`

## 1. Source revision

- Branch: `feat/security-principal`
- HEAD: `e99ef918f67703a7ebe657368105b65b0b5e2190`
- Worktree: dirty (50 files changed, +10206/−2506 vs HEAD at audit time);
  includes another agent's in-progress intake changes — preserved, not reverted.
- Stash present: `stash@{0}` (`e99ef91`, StreamingRedactor work) — unexamined,
  left intact.

## 2. Original 16 failing tests → disposition

| # | Test | Disposition |
|---|---|---|
| P0-01 (1–4) | `test_fi_stub_integration.py` 4 stub/fuse cases | PASS — `gateway/`-only guard verdict path; no `fi_gateway.py` additions |
| P0-02 (5–6) | `TestMetaAuth` / openrouter-NIM missing-secret bearer | PASS — strict auth, zero upstream calls |
| P0-03 | estimated-vs-authoritative settlement | PASS — estimate/actual evidence split in accounting |
| P0-04 | concurrent recovery fail-open | PASS — serialized recovery, degraded fence held |
| P0-05 | `test_tolerated_body_still_settles_with_no_lease_held` | PASS — lease/request-scope ownership; 8/8 leases stable |
| P1-01 | physical-attempt log contract (3 cases) | PASS |
| P1-02 | 429 `rate_limit_scope` attribution (2 cases) | PASS |
| P1-03 | truncated-response retry before commit | PASS |
| P1-04 | `test_send_enforces_adapter_plain_http_policy` | PASS — strict HTTPS-only `ProviderAdapter.send()`; loopback only via explicit `FI_GW_ALLOW_LOOPBACK_HTTP=1` |
| P1-05 (15–16) | source-inspection runaway tests | PASS — rewritten as 2 live subprocess-gateway tests (guard disposition in live log; stub-then-real progression); 34/34 |

## 3. Code changes (this session slice)

- `gateway/providers/base.py` — `send()` refuses plaintext unless
  `_loopback_plaintext_permitted()` (explicit opt-in knob); README documents it.
- `gateway/runtime/http.py` — `execute_coordinator_request()` fail-closed
  ownership; `_observe_delivery_completion()` splits disconnect (silence) vs
  write-fail (terminal failure); flush/relay-time probe replaces settle-time
  probe.
- `gateway/runtime/coordinator.py`, `context.py` — coordinator-owned execution,
  per-attempt reservation binding (`current_reservation` dispatch markers),
  recovery serialization, `AdmissionHolder` release semantics.
- `gateway/accounting/*` — estimate/actual evidence, fail-closed persistence,
  thread-safe degradation/recovery.
- `gateway/credentials/*` — lease ownership, SeqPass idempotency, recipient
  hardening.
- Tests: loopback pins (`FI_GW_ALLOW_LOOPBACK_HTTP=1`) in routing/phase25/
  round2 fixtures; credential fixtures for phase25 B1/B2; `_await_inflight_zero`
  + `_await_spy_calls` flake hardening; 2 bridge-decline C3-01 replacements in
  `test_gateway_runtime_providers.py` for the deleted
  `test_gateway_runtime_bridge.py` / `test_gateway_runtime_forward_parity.py`
  (500/auth/redirect/NOT_SENT equivalents verified present).
- `fi_gateway.py` — thin compatibility delegate only; no new business logic.

## 4. Verification evidence

- Full suite (round 3, pre-final edits):
  `1447 passed, 1 skipped, 137 subtests passed`, exit 0
  (`PYTHONDONTWRITEBYTECODE=1 python3 -m pytest -q -p no:cacheprovider`).
- Final full suite (this tree):
  `1447 passed, 1 skipped, 137 subtests passed`, exit 0, zero FAILED/ERROR
  (`PYTHONDONTWRITEBYTECODE=1 python3 -m pytest -q -p no:cacheprovider
  --tb=short -rf`, 305.38 s; log at `/tmp/suite_final.log` — scratch only).
- `verify/run_all.py`: **11/11 PASS** (0 failed) on final tree.
- Neighbor suites re-verified on this tree: routing 21/21,
  providers+transport 56/56, phase25 33/33, coordinator+integration 135,
  coordinator+round2 86, leases 8/8 (loops), cutover 10/10 (loops),
  runaway 34/34, disconnect/write-fail 5.
- Wheel: `fi_gateway_release-1.0.0-py3-none-any.whl` builds; isolated venv
  install + imports OK; installed-package HTTP smoke PASS
  (buffered 200 + chat 200 against loopback mock upstream; auth via
  `X-FI-Gateway-Credential`).
- `git diff --check`: clean. `git diff --cached --check`: clean.
- Secret review: diff scanned for key/secret/token material — clean
  (test fixtures only).

## 5. Acceptance matrix

| Invariant | Verdict |
|---|---|
| One runtime generation per logical request | PASS (reload stress, no mixed generations) |
| One executable routing decision → actual destination | PASS (multi-provider socket fixtures) |
| No cross-provider/account credential substitution | PASS (managed-only fail-closed, zero upstream on mismatch) |
| Exactly-once release of every resource | PASS (100× sequential + fault injection; leases/admission/reservations return to baseline) |
| No unsafe replay after uncertain execution/commitment | PASS (strict lifecycle; truncated/no-commit retry policy only) |
| Enforced quota/budget incl. retries | PASS (per-attempt authorization; concurrent + restart) |
| Stream completion/cancellation correctness | PASS (incremental interpretation, bounded memory, commit authority) |
| Exactly-once attempt telemetry + durable accounting | PASS (attempt-ID dedup; ledger WAL; UNCERTAIN retention) |
| No business logic in launcher | PASS (`fi_gateway.py` delegate only) |
| No FI production/staging regression | PASS (phase25 B1/B2 green) |

## 6. Deliberate behavior changes

- Plaintext upstream refused by default, including loopback; tests pin the
  explicit `FI_GW_ALLOW_LOOPBACK_HTTP=1` knob.
- Estimated-zero output is an estimate, never measured zero; unknown usage
  retains conservative liability (fail-closed in enforced mode).
- Retry re-admission: DIRECT RE-ADMIT (row 76) — release ticket during
  backoff/cooldown, re-admit at retry priority.
- Disconnect after headers-commit: downstream silence (no provider-health
  failure); write-fail: terminal failure.

## 7. Final gate (this tree) — results

- Full pytest: **1447 passed, 1 skipped, 137 subtests, exit 0** (305.38 s).
- `verify/run_all.py`: **11/11 PASS**.
- Wheel rebuilt on final tree (`fi_gateway_release-1.0.0-py3-none-any.whl`);
  fresh isolated venv install + imports OK; installed-package HTTP smoke
  **PASS** (buffered 200 + chat 200 vs loopback mock upstream).
- `git diff --check` / `--cached --check`: clean. Secret review: clean.
- Installed CLI: `fi-gateway` entrypoint present; `python -m fi_gateway --help`
  runs outside the source checkout.

## 8. Residual risks / limitations

- Worktree shared with another agent's intake changes; final numbers must be
  read from §7 run only (frozen-tree discipline approximated by immediate
  sequential runs).
- Precommit stub-classification stall grace (~1.0 s): a stub dripping slower
  than the grace can leak as live 200 (fuse/telemetry still apply).
- Recovery + reload interleaving under SQLite write failure: fenced and
  tested, but multi-process reservation coordination remains in-memory
  (single-process enforcement).
- Stash `stash@{0}` unexamined.
- No independent read-only reviewer inspected the final diff (single-agent
  session); review is by the author's own test evidence above. Status of the
  "independent review" gate: INCOMPLETE.
