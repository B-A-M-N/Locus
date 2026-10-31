# FI Gateway deployment lock

## Owner

Single authorized deployment owner: the operator holding this checkout.
No agent working in a separate worktree restarts `fi-gateway.service`
to test its changes.

## Rules

- One authoritative runtime: exactly one `fi-gateway.service` instance
  serves production traffic.
- No overlapping restarts: drain or explicitly terminate in-flight work
  with correct uncertainty accounting before restart; verify readiness
  before returning traffic.
- Candidate qualification runs on an isolated port and isolated state
  directory, never against production sockets/state.
- Every deployment records a startup receipt first: source commit,
  release/artifact ID, config fingerprint, dependency revision, PID.
  The running commit must match the qualified release before traffic.

## Current qualification state

- Frozen source: `/home/bamn/Locus`, branch `feat/security-principal`,
  commit `ec473e60f946956616200c0afe5073468fd415aa`.
- Full source regression: 1,778 passed, 1 skipped, 167 subtests passed.
- Installed wheel `fi_gateway_release-1.0.0-py3-none-any.whl`, SHA-256
  `315ef2b544e2e0b6de89f5c3fac66acd4d07b473de6fd09fca4aa40971526a6a`:
  9/9 isolated loopback smoke checks passed.
- Isolated runtime startup on port 18770 recorded the frozen commit,
  code identity `83fa2065f066e5c3d0a9e048c8203eee82904a7acbcb1ae100d32a031d5b8b8c`,
  and the production shared limits (global 24, model 8, Meta client 16).
  Liveness and the basic health probe returned 200. Distinct readiness is
  opt-in and remains disabled in the current service configuration.
- The installed launcher now targets `/home/bamn/Locus` and explicitly
  allows the intended Jev/OpenRouter shared credential identity pair.

Do not restart production from an uncommitted tree. Freeze, commit, qualify,
then perform one controlled deployment.
