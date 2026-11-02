# Locus controlled deployment plan

Status: prepared for operator review; no deployment or service change has been
performed.

## Current state and release inputs

- Service: user unit `fi-gateway.service`, listener `127.0.0.1:18769`.
- Active rollback: immutable release
  `/home/bamn/.local/share/locus/releases/e41b70da298f7098768b413f24343fe386ec65e8`,
  with receipt `deployment_receipt.json`.
- The rollback currently answers health with 200 but readiness with 503 due
  unavailable admission snapshots. Treat it as the service restoration point,
  not as a readiness-qualified release.
- Deploy only a committed candidate whose source identity, gateway wheel,
  pinned `runaway_guard` wheel, and full qualification report match. Record the
  candidate release ID and artifact digests from that report before cutover.
- Preserve the active unit and drop-ins. Review a sanitized effective runtime
  configuration with the operator, including identity mode, client
  credential count, route/account bindings, and limits. Do not copy credential
  values into the release record.

## Pre-cutover backup

1. Obtain explicit operator authorization for the candidate and maintenance
   window. Confirm the service PID, bound port, active release path, and
   current startup receipt.
2. Record copies or content fingerprints of the unit, all drop-ins, the
   launcher target, active release receipt, and operator-managed configuration
   sources. Keep secrets in their existing protected stores; record only
   paths, ownership/mode, and non-secret fingerprints.
3. Confirm that the immutable `e41b70da...` release directory and its pinned
   dependency environment remain intact and startable. Do not overwrite it.
4. Stage the candidate in a new immutable release directory. Verify source,
   wheel, dependency, and configuration fingerprints against qualification
   evidence before changing the unit target.

## Cutover and readiness gate

1. Pause new admissions through the authenticated local control socket, then
   wait for active and queued counts to reach zero. If the drain deadline
   expires, stop and resolve the remaining in-flight requests with their
   recorded terminal/uncertain outcomes before continuing.
2. Point the service launcher at the staged immutable release while preserving
   the existing port and operator-managed environment sources. Start exactly
   one `fi-gateway.service` instance.
3. Before resuming traffic, require a startup receipt containing the expected
   source identity, release ID, config fingerprint, dependency revision, and
   PID. Confirm the PID is the sole listener on `127.0.0.1:18769`.
4. Require health 200, liveness healthy, and readiness 200 with actual named
   dispatchable routes and available admission snapshots. Check authenticated
   status for expected limits and route state. Run only request-free status
   probes until this gate passes.
5. Resume admissions. Observe content-free route evidence and terminal
   outcomes for the first operator-approved bounded workload. Confirm no
   unexpected route, credential, or readiness failures before closing the
   window.

## Success criteria

- One service PID owns the listener and reports the qualified release identity.
- Health and liveness are healthy; readiness is 200 and lists expected
  dispatchable routes by name.
- Effective sanitized runtime configuration matches the reviewed identity,
  routing, credential/account isolation, and capacity profile.
- Admission drains cleanly; control-socket pause/resume works; request evidence
  contains no prompt, response, or credential values.
- The bounded observation shows no new startup, route-publication, settlement,
  or secret-redaction failures.

## Restoration

If startup receipt identity, health, readiness, route publication, or bounded
observation fails, pause admissions and stop the candidate. Restore the backed
up unit target and operator-managed configuration exactly, then start the
preserved `e41b70da...` release and verify its PID, port, startup receipt,
health 200, and content-free status. Its known readiness result is 503, so keep
traffic paused unless the operator accepts that existing limitation or a
separately qualified recovery release is available. Record the candidate
failure evidence and do not overwrite either immutable release. Resume only
after the operator chooses the service state and confirms the appropriate
readiness gate.
