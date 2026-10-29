# FI Gateway — Handoff

**Repository:** `/home/bamn/FI-gateway-release`
**Branch:** `feat/security-principal`
**Base commit:** `e16cef7` ("fix: enforce gateway environment boundaries")
**Date:** 2026-10-28
**Objective:** complete the decomposition of `fi_gateway.py` into the `gateway/`
package and recompose the modules into a fully functional, independently
maintainable gateway.

---

## 1. Where things stand

The `gateway/` package owns the gateway's behaviour; `fi_gateway.py` is the
compatibility launcher that wires it together and re-exports the legacy
public surface.

**Extraction progress:** `fi_gateway.py` has gone **4616 → 3241 lines**
(-1375). The full suite is **896 passed, 98 subtests, 0 failed**.

### 1.1 What has been extracted (each step kept the suite green)

| # | Extracted | Now owned by | Size |
|---|-----------|--------------|------|
| S1 | `RequestLogEntry`, log-field bounding, body byte counter | `gateway/observability/logentry.py` | 203 |
| S2 | Accounted upstream reader (buffered bytes visible to the readiness poll) | `gateway/transport.py` | +301 |
| S3 | Streaming response writer + terminal classification + route-adapter resolution | `gateway/streaming.py` | +570 |
| S4 | Admission queue/log/withdraw coordination | `gateway/admission.py` | +125 |
| S5 | Logical-request lifecycle coordination | `gateway/lifecycle.py` | +121 |
| S6 | Credential resolution (env path + managed path) | `gateway/credentials/resolution.py` | 90 |
| S7 | Identity resolution + scope authorization | `gateway/security/identity.py` | +180 |
| S8 | Provider-adapter binding, readiness seeding, provider-health reporting | `gateway/providers/binding.py`, `gateway/observability/health.py` | +120 |

### 1.2 The extraction pattern

Each owner module exposes a **mixin class** that the handler inherits. The
mixin declares the host surface it needs (e.g. `config`, `headers`,
`_ctl()`, `principal_resolver`); the handler supplies it. This keeps the
extracted code free of any dependency on the HTTP handler, and it makes the
move byte-for-byte verifiable.

The handler's class declaration now reads:

```python
class GatewayHandler(AdmissionCoordinator, LifecycleCoordinator,
                     StreamResponseWriter, RequestIdentity,
                     ProviderHealthReporter, BaseHTTPRequestHandler):
```

### 1.3 Defects corrected AT THEIR OWNERS (not in the monolith)

These were previously attempted inside `fi_gateway.py` and were reverted when
the architectural correction arrived. They are now implemented in the module
that owns the behaviour:

| Defect | Owner | Status |
|---|---|---|
| P1-10 — a successful attempt counted twice in provider metrics | `gateway/observability/views.py` | **DONE** — `record_provider_result(..., attempt_id=..., phase=...)` is idempotent per attempt; `phase="headers"` counts an accepted-but-not-completed attempt separately from a success; `provider_health_view()` now exposes `requests` / `errors` / `accepted` |
| P1-04 — router disagreed with the gateway's scope semantics | `gateway/security/authorization.py` + `gateway/router/resolver.py` | **DONE** — one shared policy (`authorize_scope`, `allows_*_scope`, `scope_family_present`); a scope family with no grants is unrestricted, an explicit grant is always enforced |
| P0-02 — credential lease could leak on early returns | `gateway/credentials/manager.py` | **PARTIAL** — `CredentialLease` exists and is self-acquiring with an idempotent release, and `CredentialManager`'s public API is unchanged. **Not yet wired into the request path**: the handler still calls `acquire()`/`release()` directly, so the leak on early returns is still live |
| Test defect — self-contradictory provider-isolation assertions | `test_fi_gateway_provider_routing.py` | **DONE** — each destination is now checked against the *opposite* provider's key |
| Test defect — `provider_health_view()` omitted the counters it recorded | `gateway/observability/views.py` + the test | **DONE** |

### 1.4 Two integration errors found and fixed during extraction

1. **`RouteProviderConfigError` ownership.** It derived from `PrincipalError`
   (a security type) but was raised by `gateway/config.py`, which must not
   import `gateway.security`. It now exists in BOTH layers with distinct
   roles: `gateway.config.RouteProviderConfigError` (a `ValueError`, raised by
   config) and `gateway.security.auth.RouteProviderUnconfigured` (a
   `PrincipalError`, the translation at the request boundary). The request
   path catches both. The error code stays `gateway_configuration_error`.
2. **Missing globals after a move.** Moving `_send_stream_response` into
   `gateway/streaming.py` silently broke 44 tests because `time` and
   `_classify_terminal` were not resolvable in the new module. Both were
   moved with it. **Lesson for the next extraction: check the moved code's
   global names resolve in the destination module.** `build/architecture/extract.py`
   was written to make slices decorator-safe after this bit twice.

---

## 2. What still lives in the monolith

`fi_gateway.py` is 3241 lines. `GatewayHandler` is 2467 of them.

### 2.1 Remaining monolithic responsibilities

| Responsibility | Intended owner | Lines |
|---|---|---|
| `_proxy` — the whole logical-request orchestration | `gateway/runtime/` (does not exist yet) | 1431 |
| `_forward` — upstream transport execution | `gateway/transport.py` | 127 |
| `_read_body` | `gateway/transport.py` | 61 |
| `_outbound_auth_scheme`, `_route_adapter` | `gateway/providers/` | 56 |
| `_handle_reload` | `gateway/config.py` + `gateway/runtime/` | 105 |
| `_handle_status`, `_handle_liveness`, `_handle_readiness` | `gateway/observability/` + `gateway/runtime/` | 86 |
| `_select_route`, `_send_route_error`, `_is_proxy_path` | `gateway/config.py` + `gateway/runtime/` | 69 |
| `handle_one_request` (request-line + header deadline) | `gateway/runtime/http.py` | 77 |
| `main()`, `build_controllers()`, `_reload_config_from_env` | `gateway/runtime/composition.py` | 200 |
| `BoundedThreadingHTTPServer`, `WatchedLogFile` | `gateway/runtime/server.py`, `gateway/observability/` | 51 |
| `sanitize_unsupported_schema_patterns` | `gateway/usage.py` or a `gateway/transform.py` | 39 |
| `_guard_budget`, `_make_guard_bridge` | `gateway/guard.py` | 49 |
| `_validate_client_label`, `ClientIdentityError` | `gateway/security/` | 25 |

### 2.2 The `gateway/runtime/` package does not exist yet

This is the biggest remaining gap. It needs:

```
gateway/runtime/
  context.py       RequestContext — pinned generation + route + principal + lease
  http.py          the HTTP verbs and the error responses
  server.py        BoundedThreadingHTTPServer
  composition.py   build_runtime() -> Runtime, the composition root
```

The `RequestContext` is the "one authoritative request context" the earlier
review asked for. It is what makes P0-01 (runtime-generation consistency),
P0-02 (lease ownership) and P1-01 (executable routing) fixable *inside their
owners* rather than in the handler.

### 2.3 Subsystems implemented but never executed by the live path

| Subsystem | Evidence | Consequence |
|---|---|---|
| `gateway/accounting/` (budgets, ledger, pricing) | `grep -c "gateway.accounting" fi_gateway.py` → **0** | P1-08: spending quotas are not period-based, because the accounting subsystem is not on the request path |
| `ProviderAdapter.send()` / `build_isolated_opener()` | referenced only inside `gateway/providers/base.py` | P1-02: adapters do not own live execution; the handler builds a bare `urllib.request.Request` |
| `Router.resolve()`'s `RoutingDecision` | resolved, then **discarded** | P1-01: the router can approve a target that never becomes the execution destination |
| `gateway/credentials/rotation.py` | not referenced from the live path | rotation exists as a package but is not driven by a request |

---

## 3. Module dependency rules (must not be broken)

* `gateway/config.py` **must not** import `gateway.security`. It duplicates
  the permission/quota vocabularies instead, by design.
* `gateway/security/authorization.py` is a LEAF (stdlib only). The router may
  import it; nothing may make it depend on a higher layer.
* `gateway/transport.py` must not import `gateway/lifecycle.py` (the
  lifecycle now imports the transport — the direction is one-way).
* `gateway/providers/base.py` must stay stdlib + `gateway.security.headers` +
  `gateway.usage` only.
* The shipped package must have **zero module-level third-party imports**.

---

## 4. Verification rules for every further step

1. The existing suite is the regression baseline: **896 passed, 98 subtests**.
2. Each extraction must keep the suite green *and* add an integration test
   that exercises the **new** modular path, not the old monolithic one.
3. `python3 verify/run_all.py` must stay 11/11.
4. `git diff --check` must stay clean.
5. Moves must be byte-for-byte: verify the moved block is identical to the
   original (the `difflib` check used for S3).
6. Check the moved code's **global names resolve in the destination module**
   (the S3 lesson).
7. Keep the legacy name as an alias when an existing test imports it from
   `fi_gateway` (`_route_provider`, `_seed_health_providers`,
   `_bound_provider_adapter_from_env`, `_bounded_log_field`, …).

---

## 5. Verification command notes

The sandbox blocks socket creation, so every test that starts a mock upstream
needs the escalation:

```bash
cd /home/bamn/FI-gateway-release
python3 -m pytest -q                                    # 896 passed, 98 subtests
python3 verify/run_all.py                               # 11/11 acceptance checks
git diff --check                                        # clean
```

---

## 6. Working-tree state and what is NOT committed

* Branch `feat/security-principal`, base `e16cef7`.
* The 768 MB `fi-gateway-log.jsonl`, `build/`, `__pycache__` and `.env` are
  gitignored and were **not** staged.
* `build/architecture/RECOVERY-INVENTORY.md` holds the full ownership
  inventory, the extraction/recomposition graph, and the classification of
  every finding from the previous review (genuine defect vs integration gap).
  It is inside the gitignored `build/` tree, so it is a working document, not
  a committed artefact.
* **No commit, push, merge or deployment has been performed.**

---

## 7. Recommended next steps, in order

1. **S9** — create `gateway/runtime/` (`context.py`, `http.py`, `server.py`,
   `composition.py`) and move the HTTP verbs, the server, and `main()` into
   it. `fi_gateway.py` becomes a launcher that calls `build_runtime()`.
2. **S10** — move `_proxy` into `gateway/runtime/` as the request
   orchestrator, driven by a `RequestContext`.
3. **S11** — wire `CredentialLease` into the request context so the lease
   covers every return path (finishes P0-02).
4. **S12** — make the router's `RoutingDecision` the executable destination
   (finishes P1-01).
5. **S13** — introduce `ProviderAdapter.execute_attempt()` and route live
   execution through it (finishes P1-02, P1-03).
6. **S14** — put `gateway/accounting/` on the live path (finishes P1-08).
7. **S15** — the `RuntimeGeneration` object and the pinned security policy
   (finishes P0-01).
8. **S16** — the remaining P2s: durable ledger, buffered-byte ceiling,
   bounded admin body reader, one final serialization boundary.
9. **S17** — reduce `fi_gateway.py` to startup delegation + the compat
   exports, and add the acceptance tests that prove the **recomposed** runtime
   satisfies multi-provider routing, credential isolation, admission/release
   accounting, retries, streaming, cancellation, config reload and telemetry
   with no hidden dependency on the former monolith.
