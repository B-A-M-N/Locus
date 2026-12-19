# Locus controlled deployment plan

Status: the active release, PID, route inventory, and configuration must be
captured live at cutover time (see Current state below). Any release ID
recorded in this document is historical evidence only and must never be
used as a cutover gate without re-capturing it. No new provider canary was
sent as part of qualification.

## Current state and release inputs

- Service: user unit `fi-gateway.service`, listener `127.0.0.1:18769`.
- Active release: capture live before cutover with
  `systemctl --user show fi-gateway.service -p ExecStart,ExecMainPID`
  and the authenticated startup receipt. Record the release path, release
  ID, source commit, code identity, PID, exact route inventory, and
  sanitized effective configuration in the transaction checkpoint.
  Reject the cutover if the checkpoint route inventory does not match
  the authenticated status route inventory.
- The preserved `e41b70da...` rollback is historical and has a known
  admission-readiness defect. It is not the active release, not a
  readiness-qualified restoration target, and must never be selected
  automatically. Validate any rollback artifact independently on an
  isolated port/state before cutover; an operator must explicitly
  choose a separately qualified recovery release, or explicitly accept
  the degraded rollback with traffic paused.
- Deploy only a committed candidate whose source identity, gateway wheel,
  pinned `runaway_guard` wheel, and full qualification report match. Record
  the candidate release ID and artifact digests from that report before cutover.
- Preserve the active unit and drop-ins. Review a sanitized effective runtime
  configuration with the operator, including identity mode, client
  credential count, route/account bindings, and limits. Do not copy credential
  values into the release record.

## Release staging (required before cutover)

An immutable release directory has no Git metadata, so the gateway cannot
resolve its own commit from Git and would otherwise report
`deployed_commit="unknown"` and `release_id="unknown"`. That fails the
readiness gate below, which requires a receipt carrying the expected source
identity and release ID. Stage the candidate with the tool that records that
identity:

```
python3 ops/stage_release.py \
    --commit <qualified-commit> \
    --out /home/bamn/.local/share/locus/releases/<release-id> \
    --wheel <gateway-wheel> \
    --guard-wheel <runaway-guard-wheel> \
    --source-identity <qualification-source-identity>
```

The tool writes `release_manifest.json` into the release directory, pinning
the source commit, release ID, code identity and the qualified artifact
digests. `ops/launch_locus.py` reads that manifest at startup and publishes
the identity, so the running receipt reports the qualified artifact rather
than `unknown`. An explicit `LOCUS_BUILD_COMMIT` / `LOCUS_RELEASE_ID` in the
unit environment still overrides the manifest.

Staging is a local filesystem operation. It does not touch the running
service, the operator's credentials, or the live listener. The staged release
is inert until an operator points a systemd unit at it.

## Pre-cutover isolated verification (required, no live traffic)

Verify the staged candidate on its own port, with its own state directory
and synthetic credentials, before it is allowed near production. This
exercises a REAL gateway process, not a mocked status object:

```
python3 ops/probe_isolated_readiness.py
```

The probe asserts, against the running isolated instance: liveness 200;
readiness 200 (serving); `admission.state == "ready"` with route names
reported as environment identities rather than integer indices; no
credential value in the readiness payload; and the authenticated status
endpoint still gated (401/403) without the status credential.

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
   PID. Confirm the PID is the sole listener on `127.0.0.1:18769`. The
   receipt's `deployed_commit` and `release_id` MUST match the staged
   `release_manifest.json`; a receipt reporting `unknown` for either means
   the release was staged incorrectly and the gate has failed.
4. With admissions paused, verify liveness, the authenticated receipt against
   the manifest, complete runtime publication, expected named routes and limits,
   and confirmed admission drain. Run only request-free status probes. Serving
   readiness is not expected while admissions are paused.
5. Resume admissions only after the paused-start gate passes. Require the
   production-state probe to report `verdict=HEALTHY` (exit 0)
   in strict mode, with `--status-key-file` and
   `--expected-manifest <release>/release_manifest.json`. Strict mode requires
   authenticated release identity matching the approved manifest. The probe
   is read-only and sends no inference traffic. Any other verdict fails the
   gate. The compatibility mode without `--strict` is for observation only;
   it cannot qualify a deployment identity. If the post-resume gate fails,
   immediately pause admissions and follow the restoration procedure.
6. Observe content-free route evidence and terminal
   outcomes for the first operator-approved bounded workload. Confirm no
   unexpected route, credential, or readiness failures before closing the
   window.

## Success criteria

- One service PID owns the listener and reports the qualified release identity.
- Health and liveness are healthy; readiness is 200 and lists expected
  dispatchable routes by name.
- The strict production-state probe reports `HEALTHY` with identity matching
  the staged manifest and readiness `ready == true`.
- Effective sanitized runtime configuration matches the reviewed identity,
  routing, credential/account isolation, and capacity profile.
- Admission drains cleanly; control-socket pause/resume works; request evidence
  contains no prompt, response, or credential values.
- The bounded observation shows no new startup, route-publication, settlement,
  or secret-redaction failures.

## Restoration

If startup receipt identity, health, readiness, route publication, or bounded
observation fails, pause admissions and stop the candidate. Restore the backed
up unit target and operator-managed configuration exactly. Do not fall back
automatically to the preserved `e41b70da...` release: its known readiness
result is 503. The operator must either (a) restore a separately qualified
recovery release that passes the readiness gate, or (b) explicitly accept
the degraded rollback, keep traffic paused, and record that acceptance.
Verify PID, port, startup receipt, health 200, and content-free status for
whichever release is chosen. Record the candidate failure evidence and do
not overwrite any immutable release. Resume only after the operator chooses
the service state and confirms the appropriate readiness gate.
