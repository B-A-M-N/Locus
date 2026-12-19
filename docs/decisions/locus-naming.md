# Locus naming and compatibility

Decision (2026-10-30): **Locus** is the gateway product and canonical name
for new package installs, CLI use, documentation, environment variables, and
new state directories.

## Compatibility kept during migration

- `locus_gateway.py`, the `locus` CLI, and `deploy/systemd/locus.service.d/`
  are the canonical product names.
- `fi_gateway.py`, `fi-gateway`, and the installed `fi-gateway.service` are
  compatibility names for existing imports, clients, and deployments.
- `FI_GW_*` and `FI_GATEWAY_*` variables remain accepted. `LOCUS_*` takes
  precedence when both forms are present.
- Existing `~/.fi-gateway` and `~/.local/state/fi-gateway` state stays in
  place and is reused as a fallback. New state uses `~/.local/state/locus`.
- New keyring writes use `locus-credentials`; reads fall back to the former
  `fi-gateway-credentials` service.
- New public gateway headers and control paths use the `Locus` name. Existing
  `X-FI-*` headers and `/__fi_gateway_*` paths remain accepted as
  compatibility aliases; the gateway emits only `X-Locus-*` headers.
- SeqPass application identifiers remain compatibility inputs until the
  external SeqPass integration is migrated. This repository does not change
  the separate SeqPass application or CLI contract.

## Rollout boundary

The repository implementation and tests can use Locus names now. A live
service cutover still requires a frozen release, isolated qualification, and
the deployment lock procedure. No live process is restarted by this change.
