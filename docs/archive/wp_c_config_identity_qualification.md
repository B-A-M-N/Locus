# Work-package C — configuration, identity & operational-qualification

> **Historical work-package report.** Its branch-specific status and live
> observations describe the original `wt/C-config-readiness` checkout. The
> empty-query compatibility fix is now present at the canonical Locus HEAD
> (`a4f1477` is an ancestor), so that item is not a current integration
> blocker. The historical live observations do not establish current runtime
> state.

**Scope:** `gateway/config*.py`, `ops/launch_locus.py`,
`gateway/observability/{health,views}.py`, `gateway/runtime/handler_control.py`,
`gateway/dashboard.js`, `gateway/security/source_attribution.py`, the
`test_wp_c_*.py` regressions, and this document.
**Branch:** `wt/C-config-readiness` (base 73c41eb).
**Evidence class:** unit/integration against the repo; the live gateway was
inspected read-only (env **names**/limits and public `/__fi_gateway_*` probes);
it was **not** restarted, reconfigured, or sent live provider traffic. **No
secrets were read or printed.** No new production values are applied — the
matrix below is **proposed** only.

---

## 1) The live "readiness HTTP 503 with seven numerically-named routes" defect (ITEM 5 / ITEM 6)

### Reproduction (live signatures match the defect's output exactly)

`GET http://127.0.0.1:18769/__fi_gateway_readiness` returns 503:

```
"admission": { "state":"unavailable",
  "unavailable_routes":["0","1","2","3","4","5","6"], ... }
"degraded_reasons":["admission_state_unavailable"]
```

### Determination: **genuine product defect in the readiness projection.**

- The runtime publishes `handler.admission_controllers = generation.controllers`
  (`gateway/runtime/publication.py:30`), and
  `RuntimeGeneration.__post_init__` wraps every binding map in
  `MappingProxyType` (`gateway/runtime/context.py:84`). So the running handler's
  `admission_controllers` is a **Mapping** but **not** a `dict`.
- `gateway/observability/health.py` branched on `isinstance(admission_controllers, dict)`
  (`health.py:103`). For a `MappingProxyType` that is **False**, so the seven
  environment-name **keys** (freeinference, staging, openrouter, jev, meta,
  nvidia-nim, freetheai) were fed through `enumerate(...)`, each string had
  `.get_status()` called on it → `AttributeError` → every route recorded
  unavailable under its integer index (`"0".."6"`).
- This bug is present in **both** the deployed release (e41b70d) that the live
  gateway runs **and** the current checkout. It is not a deployment wiring
  defect (the `MappingProxyType` publication is intentional — immutable
  generation bindings) and not an artifact.
- Additionally, the checkout `health.py:113-115` marked a route unavailable
  when a status snapshot merely lacked the optional `"draining"` key. The
  correct `AdmissionController.get_status()` (`gateway/admission_lifecycle.py:89`)
  always returns it, so this only false-positives non-schema snapshots — but it
  is exactly the "unavailable merely because a snapshot lacks a key" case the
  task forbids, and it is absent from the release (which marks unavailable only
  on `Exception`).

### Fix (`gateway/observability/health.py`, owning layer)

- Treat **any** `Mapping` (plain dict or `MappingProxyType`) as a name-keyed
  map (`isinstance(admission_controllers, Mapping)`), so route names are the
  configured environment identities — never integer indices.
- A route is marked **unavailable** only on a genuine dispatch gate: `get_status()`
  raising, or a status that is not a `Mapping` (unassessable). A `Mapping` snapshot
  that merely lacks `"draining"` defaults to not-draining and is **not** unavailable.
- Empty/absent controller set still fails readiness closed (`"*"`) — nothing can
  dispatch. Liveness is unchanged.

### Result

The live deployment is now projected as **dispatchable**: admission state
`ready`, `unavailable_routes: []`; with the OPT-IN provider views unconfigured,
`_handle_readiness` (`handler_control.py`) reports not-configured/unknown with
**HTTP 200**, reserving 503 for genuine gates (draining/shutdown, incomplete
publication, credential-health block, configured-but-unusable core provider).
Genuine drain/shutdown still withdraws readiness (guard test).

**Regression:** `test_wp_c_readiness_projection.py`
(`test_mappingproxy_controllers_are_dispatchable`,
`test_readiness_handler_mappingproxy_serving_is_not_an_outage`,
`test_mapping_status_without_draining_key_is_not_unavailable`, plus guards for
the bare-list shape, empty/no-health fail-closed, and drain-withdrawal).

---

## 2) Fleet callers and independent per-client enforcement (ITEM 1)

- Default identity mode is `cooperative` (`gateway/config.py:91`,
  `gateway/config_env.py:49`), and the live deployment sets no
  `LOCUS_CLIENT_IDENTITY_MODE` → it runs **cooperative**.
- In cooperative mode the caller label (`X-FI-Local-Client`) is caller-supplied
  (`gateway/security/identity.py:117-129`); a client can mint a fresh label per
  request, so per-client **limits, quotas, priority, and scope grants are NOT
  independently enforced** for fleets in this mode.
- Per-client grants are enforced **only for authenticated principals**, and
  validation fails closed if a per-client grant requires a non-authenticated
  route (`gateway/config_validation.py:166-183`). `authenticated` mode resolves
  identity from a managed client credential, never falls back to cooperative,
  and keys priority only for authenticated+allowlisted clients
  (`identity.py:90-129`, `identity.py:231-245`).
- **Requirement for independent per-client enforcement:** set
  `LOCUS_CLIENT_IDENTITY_MODE=authenticated` and define `LOCUS_CLIENT_CREDENTIALS`
  (then `LOCUS_CLIENT_PERMISSIONS/QUOTAS/PRIORITY_CLIENTS` are honored). This is
  **proposed only**; the operator's running configuration is unchanged.

## 3) Inbound-principal vs outbound-provider credential isolation (ITEM 2)

**Verified: the product honors the isolation invariant** (no product defect
found). Evidence:

- Inbound identity resolves only from `config.client_credentials`
  (`gateway/security/identity.py:61-129`); its only artifacts are a truncated
  secret fingerprint (credential id) and a `Principal` — never an upstream key.
- Outbound keys resolve by **exact provider+account** — `resolve_managed_credential`
  / `resolve_upstream_credential` (`gateway/credentials/resolution.py`,
  `.../credential_environment.py`) with opaque identity `managed:<provider>/<account>`.
- Upstream requests are sanitized: gateway control headers (`X-FI-*`), cookies,
  hop-by-hop, and client-credential headers never cross the adapter boundary;
  outbound auth is built from the provider/account-managed key
  (`gateway/providers/headers.py:45-79`).
- Startup/reload isolation rejects the same secret resolving to two identities
  unless the exact pair is allowed by `LOCUS_SHARED_CREDENTIAL_POLICY`
  (`gateway/credentials/credential_isolation.py:30-50`) — so an inbound client
  secret cannot double as an upstream account key (and vice versa).

## 4) Concurrency limits: configured vs enforced (ITEM 3)

- **Enforcement matches configuration** (verified; no hard-coded divergence).
  The admission controller enforces `max_concurrent_global`,
  `max_concurrent_per_client`, `max_concurrent_per_model`/`model_max_concurrent`
  (`gateway/admission_state.py:207,275-280`, `admission_reservation.py:54`),
  and the status surface reports the same configured values
  (`admission_lifecycle.py:115,236`). `LOCUS_SHARED_ADMISSION=1` on the live
  deployment makes the gateway-wide budget the effective global ceiling.
- **Live configured values (read-only, current):** `max_concurrent_global=24`,
  `max_concurrent_per_model=8`, `model_max_concurrent=8`, `max_concurrent_per_client=4`
  (`LOCUS_MAX_PER_CLIENT`), `staging max_concurrent=24`, `meta max_per_client=16`.
  These are considerably tighter than the code defaults; the proposed matrix
  below keeps them as the safe baseline.

## 5) Dangerous oversized defaults (ITEM 4 — report only, not applied)

| setting (default) | risk |
|---|---|
| `model_max_concurrent=128` | per-model ceiling; with several providers × models this multiplies active upstream work far beyond the operator's 8. Fat-finger risk on a fresh deployment. |
| `max_concurrent_global=256` | gateway-wide cap until `LOCUS_SHARED_ADMISSION`/`FI_GW_MAX_CONCURRENT` override; a bare install allows 256 concurrent attempts. |
| `max_concurrent_per_client=64`, `max_concurrent_per_credential=64` | per-identity concurrency; large for a reduced fleet, allows one caller to dominate upstream. |

Proposed reductions are in the matrix (§8). Not applied.

## 6) Readiness reflects genuine dispatchability (ITEM 6) — see §1 (same fix).

---

## 7) Supported-Python determination (ITEM 7)

### Determination: 3.9/3.10/3.11 are supported; 3.10 is a supported interpreter with one genuine compatibility defect now fixed and one dashboard merge dependency.

- `pyproject.toml` declares `requires-python = ">=3.9"`; the **live gateway runs
  `/usr/bin/python3.10`**. README/AGENTS reference 3.13 in places but the product
  contract is `>=3.9`. **3.10 is a supported interpreter**, not "unsupported".
- **`source_attribution` IPv4-mapped canonical form — genuine product defect,
  FIXED in the owning layer.** `ipaddress...compressed` renders an IPv4-mapped
  address as `::ffff:7f00:1` on 3.10 and `::ffff:127.0.0.1` on 3.11+, so the
  stored `source_ip`/`peer_address` were interpreter-unstable and the dashboard's
  `json_extract(payload,'$.source_ip')` filter would return zero rows for the
  same address on 3.10. `gateway/security/source_attribution.py` now canonicalizes
  IPv4-mapped addresses to `::ffff:<dotted-v4>` on **every** interpreter. The
  orchestrator-flagged test assertion (`source_ip == peer`, `test_source_attribution.py:14`)
  was an **echo of a version-dependent canonical form**; with the product fixed it
  now passes on both 3.10 and 3.11 without weakening. Cross-version regression:
  `test_wp_c_source_attribution.py`.
- **Residual 3.10 dashboard failures (2 tests, pre-existing, NOT caused by C).**
  `test_gateway_dashboard.py::{test_overview_keeps_old_gateway_log_provenance_unknown,
  test_versioned_telemetry_api_and_static_assets_are_bounded_and_read_only}` fail on
  3.10 and pass on 3.11. Root cause is the stdlib empty-query behavior
  (`urllib.parse.parse_qs('')` raises `ValueError("bad query field: ''")` on 3.9/3.10
  but returns `{}` on 3.11+) hitting `gateway/dashboard.py:_query`. This is the
  defect that commit **a4f1477 / branch `wt/M-py310-query-parsing`** fixes.
  **However, a4f1477 is NOT an ancestor of branch `wt/C-config-readiness`** base
  (verified: `git merge-base --is-ancestor a4f1477 HEAD` = no; the empty-query
  guard is absent from this branch's `dashboard.py` `_query`), contradicting the
  task premise that "73c41eb already includes a4f1477". `gateway/dashboard.py` is
  **not owned by C**, so this is an **integration/merge dependency**: the dashboard
  owner/the coordinator must merge the WP-M dashboard empty-query fix into C's base
  for `pytest-full`/`browser-smoke` to go green on 3.10. **Disposition:
  COMPATIBILITY DEFECT** in the dashboard layer with an established fix awaiting
  integration — not a test/environment discrepancy, not "3.10 unsupported".
- **Pre-existing readiness assertion to update (integration dependency).**
  `test_gateway_observability.py::test_incomplete_admission_controller_snapshot_fails_readiness`
  asserts the old over-strict contract (`get_status() == {}` → route unavailable).
  The task-mandated corrected contract (§1) makes a Mapping snapshot that lacks the
  optional `draining` key **not** a dispatch failure, so this test now fails. It is
  **not owned by C** (may not be edited here); its owner must update it to the
  corrected dispatchability contract. Disposition: this is the intended behavior
  change; the test is the stale assertion.

---

## 8) Proposed reduced-workload configuration matrix (NOT applied)

Current "live" = values read from the running gateway's environment (read-only).
Proposed = safe baseline for the reduced fleet. **No production value is changed
by this work.**

| setting (env) | current (default) | live | proposed | risk/benefit |
|---|---|---|---|---|
| `max_concurrent_global` (`FI_GW_MAX_CONCURRENT`/`LOCUS_MAX_CONCURRENT`) | 256 | 24 | 12 | gate-wide ceiling; lower = less upstream fan-out, safer burst. |
| `max_concurrent_per_client` (`LOCUS_MAX_PER_CLIENT`) | 64 | 4 | 2–4 | per-caller bound; prevents one client dominating. |
| `max_concurrent_per_credential` | 64 | — | 2–4 | same-safe bound per authenticated identity (only enforced in `authenticated` mode). |
| `max_concurrent_per_model` (`FI_GW_MAX_PER_MODEL`) | 32 | 8 | 4 | start value per model; low start is safer. |
| `model_max_concurrent` (`FI_GW_MODEL_CEILING`) | 128 | 8 | 8 | per-model hard ceiling; 128 is the dangerous default; 8 is the observed safe live value. |
| `max_queue_size` / `max_queued_per_client` | 64 / 16 | — | 32 / 8 | bounded queue; lower = tighter need-to-backpressure. |
| `max_queue_wait_seconds` | `MAX_GATEWAY_QUEUE_WAIT_SECONDS` | — | ≤ configured max | keeps admission latency bounded. |
| `client_identity_mode` (`LOCUS_CLIENT_IDENTITY_MODE`) | cooperative | cooperative | `authenticated` | **enables** independent per-client enforcement (quotas/priority/scopes). Requires `LOCUS_CLIENT_CREDENTIALS`. |
| `security_profile` | compatibility | compatibility | (as operator chooses) | `hardened` requires authenticated clients + explicit grants; not required to fix a defect. |
| provider_limits / environment overrides | — | staging 24, meta/per-client 16 | tighten to proposed ceilings | per-provider fair share under the shared budget. |

Benefits: bounded upstream fan-out and per-caller isolation for the reduced fleet;
risks of raising any limit: unbounded concurrency/queue growth, per-client starvation,
upstream oversubscription.

---

## Files changed

- `gateway/observability/health.py` — readiness projection (Mapping-aware; key-absence
  not fatal; genuine-gate unavailable).
- `gateway/security/source_attribution.py` — stable cross-version IPv4-mapped canonical form.
- `test_wp_c_readiness_projection.py`, `test_wp_c_source_attribution.py` — failing-first regressions.
- This document.

**Not changed (owned elsewhere / integration dependencies surfaced):**
`gateway/dashboard.py` (needs WP-M empty-query merge a4f1477/520e465),
`test_gateway_observability.py:test_incomplete_...` (owner must update to corrected contract).
