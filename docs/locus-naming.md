# Locus naming and compatibility

Decision (2026-10-30): **Locus** is the gateway product and canonical name
for new package installs, CLI use, documentation, environment variables, and
new state directories.

## Compatibility kept during migration

- The Python `gateway/` package and `fi_gateway.py` import remain supported.
- `fi-gateway` remains a CLI alias for `locus`.
- `FI_GW_*` and `FI_GATEWAY_*` variables remain accepted. `LOCUS_*` takes
  precedence when both forms are present.
- Existing `~/.fi-gateway` and `~/.local/state/fi-gateway` state stays in
  place and is reused when present. New state uses `~/.local/state/locus`.
- The service unit, health/status route names, wire headers, keyring IDs,
  client labels, and third-party SeqPass application identifiers remain
  unchanged until a separate client-by-client wire migration is qualified.

## Rollout boundary

The repository implementation and tests can use Locus names now. A live
service cutover still requires a frozen release, isolated qualification, and
the deployment lock procedure. No live process is restarted by this change.
