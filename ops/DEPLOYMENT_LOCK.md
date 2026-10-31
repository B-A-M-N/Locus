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

- Candidate P0 fixes in this checkout (uncommitted): watchdog
  single-schedule (`gateway/runtime/http.py`), physical-attempt
  accounting (`gateway/admission.py`), plus regression fixtures
  `test_precommit_watchdog_storm.py` and
  `test_precommit_muse_framing.py` (38 passed with
  `test_gateway_admission_hierarchy.py`).
- Do NOT deploy by restarting production from this working tree.
  Freeze, commit, qualify, then perform one controlled deployment.
