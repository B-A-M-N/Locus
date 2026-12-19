# Configuration

Canonical reference: the configuration table in
[README](../README.md#configuration). This page explains how to use it;
it does not copy the table, so there is one source of truth.
`python3 ops/verify_documentation.py` fails the documentation-drift
check if the code reads a gateway setting the README does not mention.

## Precedence and naming

- Canonical prefix: `LOCUS_*`. Legacy `FI_GW_*` and `FI_GATEWAY_*` are
  accepted as deprecated aliases; `LOCUS_*` wins when both are set.
- New settings must use `LOCUS_*`. Verify the actual lookup before
  documenting or renaming a setting — some older flags are read
  directly rather than through the alias resolver (`AGENTS.md`).
- `.env.example` is the safe template: credential values are empty
  there and must stay empty. Real values go in a local `.env`
  (gitignored) or the managed credential store.

## Files

- Environment variables: see the README table and `.env.example`.
- TOML config files: supported on Python 3.11+ via stdlib `tomllib`,
  otherwise via the `toml` extra. Generation candidates are validated
  before install; a rejected candidate never alters the active
  generation (`gateway/AGENTS.md`).
- Hot reload: see [README, Configuration file and hot reload](../README.md#configuration-file-and-hot-reload).

## Verifying a value

```bash
python3 ops/verify_documentation.py     # code vs. documented settings
locus status                            # effective readiness and route state
```

## Security-sensitive groups

Identity and permissions, quotas, outbound header policy, and upstream
secret redaction are documented in the README under
[Client identity, permissions and quotas](../README.md#client-identity-permissions-and-quotas).
Credential storage options are under
[Credential manager](../README.md#credential-manager). Keep
`LOCUS_ALLOW_LEGACY_CREDENTIAL_PASSTHROUGH` off unless you understand
the ownership-verification tradeoff it makes (README, Limitations).
