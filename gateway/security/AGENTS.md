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
- The launcher may create and export a local client credential while the
  effective identity mode still defaults to `cooperative`. Credential-file
  presence alone does not enable authenticated identity; verify the effective
  per-route configuration and reject missing/invalid credentials when
  `authenticated` mode is selected. Do not change the default implicitly as
  part of unrelated work.
- Authorization and model/provider/account scope checks occur before provider
  dispatch. Mutating operator actions require their own authenticated control
  credential; reviewer names and actor strings are not authority.
- Managed credentials remain scoped to the exact provider and account. An
  in-flight request retains the selected credential ID/version through
  rotation or revocation.
- Promotion is monotonic within one credential lineage. A delayed validation
  of an older staged candidate must not reactivate it after a newer version
  has already become active.
- Current compatibility behavior: when the credential manager has no active
  record for the selected provider/account, the request path may fall back to
  caller-provided upstream authorization. This is not fail-closed credential
  ownership. Do not describe it as such or silently change it while making an
  unrelated edit.
- Outbound headers are deny-by-default. Gateway auth/control headers,
  hop-by-hop headers, cookies, and managed-auth replacements must not leak to
  providers. Never expose secret values in logs, exceptions, telemetry, or
  tests.
- Quotas keyed by an authenticated principal are stable across requests.
  Cooperative labels cannot enforce a security boundary because callers can
  rotate labels.
- The `max_input_tokens_per_request` quota is a pre-dispatch ceiling. Resolve
  it from the authenticated principal after executable target binding; never
  infer it from a caller-supplied label in authenticated mode.

## Verification

Use `test_security_integration.py`, `test_security_principal.py`,
`test_gateway_transport_security.py`, and the credential isolation/rotation
tests for the changed boundary. Include a negative case for missing or
unauthorized identity, cross-provider/account access, and secret leakage where
applicable. Test the real request path for changes to when authentication or
authorization occurs.
