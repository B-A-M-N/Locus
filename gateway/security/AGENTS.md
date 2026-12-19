# Identity and credential contract

## Ownership

`gateway/security/` owns principal resolution, permission checks, caller
authentication, secret redaction, and outbound header filtering. The credential
manager owns provider credential versions and their lifecycle; this package
must not duplicate that state.

## Binding invariants

- `authenticated` identity comes from a configured credential check, never a
  caller-supplied client label. Cooperative labels are self-declared and can
  be changed by the caller; do not claim identity-bound quota or privilege
  protection for them.
- Production request preparation passes the pinned generation's principal
  resolver directly into identity resolution; authentication and subsequent
  authorization must use that same resolver. The handler resolver remains a
  compatibility fallback only for direct legacy requests.
- The launcher may create and export a local client credential while the
  effective identity mode still defaults to `cooperative`. Credential-file
  presence alone does not enable authenticated identity; verify the effective
  per-route configuration and reject missing/invalid credentials when
  `authenticated` mode is selected. Do not change the default implicitly as
  part of unrelated work.
- Authorization and model/provider/account scope checks occur before provider
  dispatch. Mutating operator actions require their own authenticated control
  credential; reviewer names and actor strings are not authority.
- Go operator publication may use the serving process's direct operator role
  only when `LOCUS_OPERATOR_IDENTITY_MODE=single_identity` is explicit and
  neither a broker nor a separate operator socket is configured.
  `split_identity` requires the broker; missing or invalid deployment identity
  mode is misconfiguration, never permission to fall back to direct access.
- Managed credentials remain scoped to the exact provider and account. An
  in-flight request retains the selected credential ID/version through
  rotation or revocation.
- Promotion is monotonic within one credential lineage. A delayed validation
  of an older staged candidate must not reactivate it after a newer version
  has already become active.
- Caller-provided upstream authorization is disabled by default whether or
  not the credential manager is configured. An exact route environment key
  or exact managed provider/account key may authorize dispatch. The explicit
  `LOCUS_ALLOW_LEGACY_CREDENTIAL_PASSTHROUGH=1` compatibility setting permits
  caller-key forwarding and cannot prove provider/account ownership.
- Outbound headers are deny-by-default. Gateway auth/control headers,
  hop-by-hop headers, cookies, and managed-auth replacements must not leak to
  providers. Normalize upstream error responses to typed status/category
  evidence and never retain free-text upstream diagnostics in logs; either
  can echo short credentials that value-based redaction cannot recognize.
  Never expose secret values in logs, exceptions, telemetry, or tests.
- Normalize endpoint credential policy before adapter dispatch. Unknown
  policy values fail closed; `NONE` strips caller and managed credentials, and
  a caller credential cannot satisfy provider authentication on a managed
  route.
- Endpoint policy consumes the router's validated `RouteContext` and
  `forwarded_path`; do not parse environment names or maintain prefixed copies
  of canonical endpoint definitions here. A registered path with the wrong
  method is a distinct 405 from an unknown endpoint.
- Quotas keyed by an authenticated principal are stable across requests.
  Cooperative labels cannot enforce a security boundary because callers can
  rotate labels.
- The `max_input_tokens_per_request` quota is a pre-dispatch ceiling. Resolve
  it from the authenticated principal after executable target binding; never
  infer it from a caller-supplied label in authenticated mode.
- The effective `security_profile`, client identity mode, and legacy
  credential passthrough setting are credential-free status evidence.
  `locus doctor` and the dashboard overview must show them so compatibility
  mode cannot be mistaken for the hardened production profile.
- A Locus application key is a caller credential for one existing configured
  client identity. Its operator-facing key `name` is a credential label;
  `principal_id` owns authorization and quota state. Legacy records without a
  principal ID default to the prior `name`. Rotation preserves the principal,
  so replacement credentials share the same configured grants and quota
  bucket. Verify the key through the verifier-only client-key store, then
  apply the principal's current permissions and quotas on every request. One
  typed effective-access policy intersects current principal grants, key
  restrictions, and the executable route candidate. Ordinary-principal
  `rotation_id` identifies the operation that introduced each successor;
  legacy lineage receives a deterministic ID, while malformed explicit IDs
  fail closed. Compatibility semantics for absent grant families must not make an
  application key unrestricted: application keys require explicit grants and
  deny missing families. `LOCUS_CLIENT_KEY_MODE` selects `unified`,
  `provider_isolated`, or `hybrid` issuance policy; it never selects a second
  authentication path. Provider-isolated issuance persists the one resolved
  provider and assigned account restrictions on each key, even when the named
  principal has broader grants. Assigned environments are validated against
  the configured production inventory before body processing; an explicitly
  environment-prefixed request, including a prefix naming the primary, also
  checks membership before body processing. Only the unprefixed primary `/v1`
  ingress is neutral in unified routing mode; authenticate
  before reading the body, then intersect key environments, provider/account/
  model restrictions, current principal grants, and the bound executable
  target before admission. Staging is excluded. Revalidate grants at issuance, authentication,
  rotation, and against the bound destination. Application-key failures must
  not become cooperative identity, and a store outage must remain
  distinguishable from an invalid key. Operational records may carry the
  validated fixed-width `key_id` of an authenticated application credential
  to distinguish key versions; clear that reference for every request and
  never record the key secret or verifier. `LOCUS_CLIENT_KEY_STORE` paths ending
  in `.sqlite`, `.sqlite3`, or
  `.db` select the transactional verifier-only SQLite backend; other paths
  retain the JSON backend. SQLite key and revocation rows are transactional
  within the database; revocation and generation events also use the separate
  append-only `<store>.revocations` journal. A crash can leave the journal and
  database at different generations, so cross-store rotation recovery remains
  unresolved. Because writes fsync the journal before committing SQLite, a
  database generation ahead of the journal fails closed; journal-ahead remains
  a recoverable interrupted-write state. This skew check does not make the two
  stores atomic. New rotation journal tombstones bind the expected successor ID;
  startup may truncate and fsync only an incomplete EOF suffix after validating
  the complete prefix under the store lock, and only when the database
  generation is not ahead of that prefix. Malformed complete records remain
  fail-closed and DB-ahead tails are preserved for diagnosis.
  SQLite reads fail closed when the database lacks that reciprocal lineage,
  including after a stale database-only restore. Legacy tombstones without a
  successor ID are accepted only when the database still proves the lineage.
  This guard does not make the two stores atomic. Do not claim cross-store
  rotation recovery complete or restore a stale database without its journal.
  Migration copies verifier metadata only and must not print or reconstruct
  plaintext client keys.
  Optional maximum-age policy stores `expires_at` and `rotation_due_at` with
  the verifier record. Due keys remain valid until expiry; expiry denies
  authentication. Every key has a stable `key_family_id`; rotation records
  reciprocal predecessor/successor links, with at most one live staged
  rotation per family. Reject duplicate staged successors and malformed or
  cross-family lineage fail-closed. Revoking an unretired staged candidate
  cancels that attempt while preserving its active predecessor and allowing a
  later stage. Replacement plaintext is never retained or generated
  automatically: an operator must stage or rotate through the one-time
  delivery flow before revoking the older key. A staged predecessor may be
  retired only after the operator proves possession of its active successor;
  persist the candidate before journaling predecessor revocation so a crash
  cannot revoke the only usable key. These lineage fields do not resolve the
  separate SQLite journal/database generation-reconciliation limitation.
  `gateway.credentials.client_key_rotation_projection` is the shared
  read-only projection for operator rotation state and action eligibility.
  The verifier store remains authoritative for lineage and mutations; usage
  telemetry is never proof that a key is unused or safe to retire.
- Scope-limited `GET /v1/models` and `GET /anthropic/v1/models` responses use
  the request-pinned effective policy to project only configured executable
  targets. The Muse catalog uses the same policy; do not authorize catalog
  entries with principal grants alone.
- Gateway authentication headers and `Authorization: Bearer locus_...` belong
  to Locus. Ordinary provider Bearer credentials belong to upstream auth and
  must not participate in Locus identity conflict checks. Conflicting explicit
  Locus credentials or a Locus bearer that disagrees with an explicit Locus
  credential fail before dispatch. Strip Locus keys from every outbound path,
  including legacy provider-key passthrough. The operator status credential
  remains separate from all inference client keys.
- The application-key verifier file is process-locked for mutations and
  refreshed by inode, size, and mtime before cached verification. A revoke is
  effective for verifications that start after the store replacement; an
  already-open verification may finish against the prior complete file. Never
  restore a pre-revocation backup at the active path: recover to a fresh empty
  store and reissue keys, preserving the prior snapshot offline. The open
  parent directory must be owned by the service user and not writable by
  group or others; reject a symlink used as that final directory component.
  Once the store lock is held at startup, remove only orphaned, private,
  singly-linked temporary replacements matching this store's exact temp-name
  format. Corrupt or truncated active data remains fail-closed and is not
  repaired in place.

## Verification

- Endpoint policy consumes the router's validated `RouteContext` and its
  normalized `forwarded_path`; it does not duplicate configured environment
  names. A registered endpoint with an unsupported method is a distinct 405
  from an unknown endpoint and includes the supported methods in `Allow`.

Use `test_security_integration.py`, `test_security_principal.py`,
`test_gateway_transport_security.py`, and the credential isolation/rotation
tests for the changed boundary. Include a negative case for missing or
unauthorized identity, cross-provider/account access, and secret leakage where
applicable. Test the real request path for changes to when authentication or
authorization occurs.
