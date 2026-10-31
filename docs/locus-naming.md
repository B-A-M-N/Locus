# Locus — product naming decision and compatibility plan

Decision (2026-10-30): the gateway product is named **Locus**.
"FI gateway" / "FI-gateway" remain as legacy identifiers until a
separately qualified migration. Nothing below renames code, paths,
environment variables, headers, or service units.

## What "Locus" names

- The product: the local multi-client, multi-provider inference
  gateway in this repository.
- Future artifacts: release tags, receipts, status output, and user
  documentation may carry "Locus" as the product name.

## What stays unchanged (compatibility freeze)

Until a qualified migration is planned, executed, and deployed by
the operator, ALL of the following keep their exact current values:

- Runtime state: `~/.fi-gateway/`; source checkout: `/home/bamn/Locus`;
  service unit: `fi-gateway.service`; port 18769.
- Environment prefix: `FI_GW_*` (including `FI_GW_JEV_ENABLED` and
  any future control flags).
- Wire headers: `X-FI-Local-Client`, `X-FI-Gateway-Credential`.
- Python package: `gateway/`, request log and receipt field names.
- Deployment lock, rollback, and qualification procedure.

Rationale: clients (Muse, Hermes, HarvardCodex, Jeverb, OpenCode),
launchers, and the live service all key on these strings. Renaming
any of them is a flag-day cutover, not a cleanup, and must not ride
along with correctness fixes.

## Migration requirements (separate workstream, not started)

1. Dual-accept window: the gateway accepts old and new env/header
   names; receipts record which form each client used.
2. Client-by-client cutover with per-client verification.
3. Removal of legacy names only after zero legacy-form traffic for a
   full operator-defined observation window.
4. Frozen release + isolated qualification, same as any deploy.

No migration work begins without explicit operator authorization.
