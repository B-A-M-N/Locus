# Convergence ledger — production qualification campaign

Integration authority: lead (this session). Integration branch:
`feat/security-principal` in `/home/bamn/Locus`. Base commit for all
work packages: `9f2dfde` (clean tree).

## Baseline (verified by lead, 2026-11-02)

- Source: `9f2dfde`, working tree clean.
- Live service: `fi-gateway.service`, PID 19770, listener `127.0.0.1:18769`,
  running immutable release `e41b70da298f7098768b413f24343fe386ec65e8`
  (87 commits behind HEAD). Liveness 200 healthy. Readiness 503 with
  `admission_state_unavailable` and numeric routes `"0".."6"`.
- Readiness root cause (`MappingProxyType` mis-read as a non-`dict` in
  `gateway/observability/health.py`) is FIXED at HEAD; the live service still
  runs the pre-fix build. Live activation requires operator authorization.
- `ops/qualify.py --profile fast` on HEAD: PASS, 159 targeted tests,
  security-invariants PASS, `MISSING_GATES: none`.
- Prior qualification record (ledger `### 2026-11-02 final qualification`):
  2470 collected / 2469 passed / 1 optional skip, 12 gates PASS, endurance
  PASS at base `4ffd20d`; `480f342` reconciled the remaining tree.

## Work packages and exclusive worktree ownership

| ID | Scope | Worktree | Branch | Base | Status |
|---|---|---|---|---|---|
| WP-A | Identity, credentials, configuration | `/home/bamn/locus-wt/conv-A-identity` | `conv/A-identity` | `9f2dfde` | integrated (`67620f2`) |
| WP-B | Admission, execution, accounting | `/home/bamn/locus-wt/conv-B-admission` | `conv/B-admission` | `9f2dfde` | integrated (`a65fddf`) |
| WP-C | Streaming, transport, provider adapters | `/home/bamn/locus-wt/conv-C-streaming` | `conv/C-streaming` | `9f2dfde` | integrated (`9e2c926`) |
| WP-D | Operational readiness and release | lead-owned (integration checkout) | `feat/security-principal` | `9f2dfde` | integrated (`cb79a90`, `bf71e65`, `16aa44f`, `01889e2`) |

WP-D was executed by the lead in the integration checkout because it owns
`ops/**` and the deployment contracts, which are the artifacts the release
procedure itself depends on. No two agents were given the same path.

The delegation harness additionally created its own per-agent git worktrees
under `.worktrees/` (gitignored). Worker A and Worker B moved into the
registered `conv-*` worktrees; Worker C was steered there after it initially
used the harness worktree. Every worker verified its own absolute git root
and branch before mutating, and the lead confirmed each commit's provenance
from the worktree before integrating.

## Exclusive file scope per package

### WP-A — identity / credentials / configuration

Writable (exclusive to WP-A):

- `gateway/security/**`
- `gateway/credentials/**`
- `gateway/config.py`, `gateway/config_clients.py`, `gateway/config_env.py`,
  `gateway/config_file.py`, `gateway/config_generation.py`,
  `gateway/config_routes.py`, `gateway/config_validation.py`
- `gateway/environment.py`
- `gateway/dashboard_auth.py`
- new tests: `test_conv_a_*.py` only

Read-only (may inspect, must not edit): everything else.

### WP-B — admission / execution / accounting

Writable (exclusive to WP-B):

- `gateway/admission*.py`
- `gateway/accounting/**`
- `gateway/lifecycle*.py`, `gateway/retries.py`, `gateway/usage.py`
- `gateway/runtime/coordinator*.py`
- `gateway/runtime/http_budget.py`, `gateway/runtime/http_accounting.py`
- new tests: `test_conv_b_*.py` only

### WP-C — streaming / transport / provider adapters

Writable (exclusive to WP-C):

- `gateway/providers/**`
- `gateway/router/**`
- `gateway/streaming*.py`, `gateway/transport*.py`
- `gateway/runtime/http.py`, `gateway/runtime/http_*.py` EXCEPT
  `gateway/runtime/http_budget.py` and `gateway/runtime/http_accounting.py`
  (those belong to WP-B)
- new tests: `test_conv_c_*.py` only

### WP-D — operational readiness and release (lead-owned for now)

- `gateway/observability/**`, `gateway/dashboard*.py`,
  `gateway/runtime/handler_control.py`, `gateway/runtime/publication.py`,
  `gateway/runtime/reload.py`, `gateway/runtime/server.py`,
  `gateway/runtime/operator_*.py`, `gateway/runtime/startup.py`,
  `gateway/runtime/entrypoint.py`, `gateway/runtime/composition*.py`,
  `gateway/runtime/generation_*.py`, `gateway/runtime/cli.py`,
  `gateway/runtime/serve.py`, `gateway/runtime/deployment_identity.py`,
  `gateway/runtime/handler_*.py`, `gateway/runtime/proxy_*.py`,
  `gateway/runtime/schema.py`, `gateway/runtime/application.py`,
  `gateway/runtime/context.py`, `gateway/runtime/deployment_identity.py`,
  `ops/**`, `fi_gateway.py`, `pyproject.toml`, `verify/**`

## Rules

1. One agent per worktree. A worker that detects it is not in its assigned
   worktree MUST stop and report.
2. A worker never edits a path outside its exclusive scope. A needed change
   elsewhere is reported as an integration requirement, not applied.
3. Workers commit locally on their own branch. They never merge to
   `feat/security-principal` and never touch `/home/bamn/Locus` directly.
4. No live provider traffic, no service restart, no production credential
   access, no push, no reset/delete of existing worktrees, branches or
   stashes.
5. Test load is limited to focused groups and declared impact groups. The
   lead runs the single full suite and endurance profile once, at the end,
   against a frozen source identity.
