# Locus production activation — operator runbook

Status: historical activation record (2026-11-03). The active release,
PID, and route inventory captured below are historical and must be
re-captured live before any future activation; never use them as a gate
without re-capture. Live provider canary traffic was not sent. Any future
activation still requires explicit authorization for the target release
and operation.

This runbook is the concrete command sequence for activating the qualified
release candidate and rolling back to the preserved rollback release. It
completes `ops/DEPLOYMENT_PLAN.md`; that document is the contract and this
runbook is its executable form.

## 0. Facts you need

| Item | Value |
|---|---|
| Live unit | `fi-gateway.service` (user unit) |
| Live listener | `127.0.0.1:18769` |
| Live PID | verify with `systemctl --user show fi-gateway.service -p MainPID` immediately before acting; the value changes when the host reboots or the unit restarts |
| Active release | capture live: `systemctl --user show fi-gateway.service -p ExecStart,ExecMainPID` plus the authenticated startup receipt (release path/ID, source commit, code identity, PID, exact route inventory, sanitized config). Historical releases named in this document are not authoritative. |
| Active release state | record live liveness/readiness, admission state, and runtime publication; reject the cutover on any mismatch with the checkpoint route inventory |
| Candidate | `/home/bamn/.local/share/locus/releases/locus-rc-664880990b8a` (`locus-rc-664880990b8a`, source `f30ac82…`) |
| Rollback target (known-good) | `/home/bamn/.local/share/locus/releases/locus-rc-58265f1d7deb` — the currently healthy release; isolated readiness PASS at preflight. Never roll back to `e41b70da…` (historically defective, readiness 503, no release manifest). |
| Dashboard unit | `locus-dashboard.service`, `127.0.0.1:18800`, ExecStart must name the same candidate release venv as the gateway after cutover |
| Candidate source | the commit recorded in the qualification report for the candidate you are activating |
| Candidate release directory | the path you pass to `ops/stage_release.py --out` |
| Operator credential sources | systemd `LoadCredential=` files; unchanged by this runbook |

The rollback target is the currently healthy release (`locus-rc-58265f1d7deb`),
which passed isolated readiness at preflight and is readiness-qualified. The
historically defective `e41b70da…` release (readiness 503, no release
manifest) is NOT a restoration target and must never be selected automatically.

## 1. Pre-cutover verification (no live traffic, safe to run)

Run from the candidate checkout. These are local filesystem and local-loopback
operations only.

```
cd /home/bamn/Locus
git log --oneline -1
git status --porcelain            # must be empty
```

Stage the candidate into a NEW immutable release directory. Do not overwrite
the rollback release.

```
python3 ops/stage_release.py \
  --commit <candidate-commit> \
  --out /home/bamn/.local/share/locus/releases/<release-id> \
  --wheel <gateway-wheel> \
  --guard-wheel <runaway-guard-wheel> \
  --qualification-pair /home/bamn/Locus/.qualification/reports/latest-qualification.json
```

The staging command rejects a missing or mixed pair, stale source commit,
failed or missing required gate, required skip, dependency mismatch, or wheel
hash mismatch before it creates the destination release. Candidate reports
are not authoritative until a matching endurance run promotes the pair.

Verify the staged release on an isolated port with separate state and
synthetic credentials. This starts a real gateway process:

```
python3 ops/probe_isolated_readiness.py \
  --release-root /home/bamn/.local/share/locus/releases/<release-id>
```

Expected: liveness 200, readiness 200, `admission.state == "ready"`, no
numeric route names, no credential in the payload, status endpoint 401.
The probe launches the staged release's own venv and additionally verifies
the authenticated startup receipt's commit, release ID, and code identity
against its manifest.

Record the staged identity for the cutover comparison:

```
cat /home/bamn/.local/share/locus/releases/<release-id>/release_manifest.json
```

## 2. Pre-cutover backup

Record the current state so restoration is exact:

```
systemctl --user status fi-gateway.service --no-pager
cp -a /home/bamn/.config/systemd/user/fi-gateway.service \
      /home/bamn/.config/systemd/user/fi-gateway.service.backup
cp -a /home/bamn/.config/systemd/user/fi-gateway.service.d \
      /home/bamn/.config/systemd/user/fi-gateway.service.d.backup
cp -a /home/bamn/.config/systemd/user/locus-dashboard.service \
      /home/bamn/.config/systemd/user/locus-dashboard.service.backup
cp -a /home/bamn/.local/share/locus/releases/e41b70da298f7098768b413f24343fe386ec65e8/deployment_receipt.json \
      /home/bamn/.local/share/locus/releases/e41b70da298f7098768b413f24343fe386ec65e8/deployment_receipt.json.backup
```

Do NOT delete or modify the rollback release directory. Do not copy
credential values into the backup; record paths, ownership and mode only.

Confirm the rollback is intact and startable before changing the unit target:

```
ls -la /home/bamn/.local/share/locus/releases/e41b70da298f7098768b413f24343fe386ec65e8/venv/bin/python
```

## 3. Drain

Before draining, derive the route inventory once from authenticated live
status — the controller names reported by the active release's operator CLI
(`<active-release-venv>/bin/locus status`) or by an authenticated
`probe_production_state.py` status read. Record that exact list, in that
order, in a private transaction checkpoint. Every later checkpoint in the
transaction must repeat the identical list: `deployment_recovery.py
checkpoint` now rejects a mismatched route set or changed previous/candidate
identity and leaves the previous checkpoint untouched. Advance the checkpoint
to `drained` after authenticated status confirms every route is draining and
idle. The checkpoint contains no credentials:

```
python3 ops/deployment_recovery.py checkpoint \
  --path ~/.local/state/locus/deployment-transaction.json \
  --stage prepared --previous-pid <pid> \
  --previous-executable <absolute-python-path> \
  --previous-release-id <release-id> \
  --candidate-release-id <candidate-release-id> \
  --expected-route <route-from-authenticated-status> \
  --expected-route <route-from-authenticated-status>
```

The prepared and drained checkpoints must use the identical route list,
derived from the authenticated status route inventory. Reject the cutover
on any mismatch between the two checkpoints or the live inventory.

Pause new admissions and wait for in-flight work to settle. The operator CLI
authenticates with the local status credential and talks to the control
socket; it resolves the credential from the local status secret file (or
`LOCUS_STATUS_API_KEY` when set), so no credential is passed on the command
line:

```
<active-release-venv>/bin/locus pause   # venv discovered from the live ExecStart above
```

Once authenticated status confirms every expected route is draining with zero
active and queued work, persist the `drained` checkpoint with the same
identity and route arguments shown above:

```
python3 ops/deployment_recovery.py checkpoint \
  --path ~/.local/state/locus/deployment-transaction.json \
  --stage drained --previous-pid <pid> \
  --previous-executable <absolute-python-path> \
  --previous-release-id <release-id> \
  --candidate-release-id <candidate-release-id> \
  --expected-route <route-from-authenticated-status> \
  --expected-route <route-from-authenticated-status>
```

Use the exact same route list as the prepared checkpoint.

If the CLI reports that operator access is not configured, the control
socket path or the status credential is not what the running service is
using. Confirm the running service's `LOCUS_CONTROL_SOCKET` and status
credential source before continuing; do not work around the failure by
disabling the control-plane check.

Wait until the authenticated status shows zero active and zero queued. If the
drain deadline expires, resolve the remaining requests with their recorded
terminal or uncertain outcomes before continuing. Do not force-kill with
unsettled work: an interrupted attempt has unknown side effects and must not
be silently replayed.

## 4. Cutover

Point the unit at the staged release. Keep the existing port and every
existing drop-in; change only the ExecStart target.

Record the `drained` checkpoint, then atomically replace the complete
candidate drop-in. This resets `ExecStart` and `LOCUS_START_PAUSED` together,
so later candidates do not inherit stale values:

```
python3 ops/deployment_recovery.py write-candidate-dropin \
  --path ~/.config/systemd/user/fi-gateway.service.d/30-candidate.conf \
  --release-root /home/bamn/.local/share/locus/releases/<release-id>
python3 ops/deployment_recovery.py checkpoint \
  --path ~/.local/state/locus/deployment-transaction.json \
  --stage candidate_override_written \
  --previous-pid <pid> --previous-executable <absolute-python-path> \
  --previous-release-id <release-id> \
  --candidate-release-id <candidate-release-id> \
  --expected-route <route-from-authenticated-status> \
  --expected-route <route-from-authenticated-status>
```
Use the exact same route list as the prepared/drained checkpoints; the
checkpoint command rejects any mismatch.
```

Then reload and restart:

```
systemctl --user daemon-reload
systemctl --user restart fi-gateway.service
```

`LOCUS_START_PAUSED=1` seeds the existing admission authority before the
new process opens the listener. The restarted gateway rejects inference
requests until the operator verifies its receipt and explicitly resumes it.
The old process's `locus pause` state remains process-local and does not
survive; the candidate's startup setting owns the new process's initial drain.

After daemon reload and before restart, inspect `systemctl --user show` and
confirm the effective `ExecStart` names this candidate and `NeedDaemonReload`
is false. Confirm every `LoadCredential` source is readable by the service
user. If any check is uncertain, do not restart. Advance the checkpoint to
`candidate_started` immediately before restart, then record the actual PID and
receipt after startup.

### Interrupted cutover recovery

Collect fresh systemd observations and authenticated status from the selected
live control socket. Put only content-free fields in a JSON observation file:
`main_pid`, `executable` (the running interpreter path), `deployment_receipt`
(the authenticated receipt object), `controllers` (the complete per-route
status map), and `shutdown_complete` (`false` only when systemd and control
status both establish the process is not shutting down). The route map must
contain `draining`, `shutting_down`, `active_upstream`, and `queued` for each
route. Missing fields block recovery.

```
python3 ops/deployment_recovery.py decide \
  --transaction ~/.local/state/locus/deployment-transaction.json \
  --observation /path/to/content-free-observation.json
```

For actual recovery, use the fresh-state command. It reads the active unit,
process arguments, and authenticated control status immediately before the
decision. `--apply` is required to resume, and the authenticated socket peer
PID must match the recorded process:

```
python3 ops/deployment_recovery.py recover-previous \
  --transaction ~/.local/state/locus/deployment-transaction.json --apply
```

Only `action: resume_previous` permits resuming the previous process. The
decision requires exact PID, executable and receipt identity; the exact
recorded route set must all be draining with zero active and queued work, and
shutdown must be false. Unknown identity, a missing route snapshot, changed
process, candidate startup, or unsettled work blocks recovery. Without
`--apply`, the helper only reports the decision. It never edits systemd state,
restarts a process, or sends provider traffic. After an applied resume it
checks the same PID-bound control socket again; if post-resume evidence fails,
it attempts to re-pause and reports the failure.
Reconcile the candidate override separately, then record a new checkpoint
before the next cutover.

## 5. Verify the paused startup (request-free probes only)

```
systemctl --user status fi-gateway.service --no-pager
curl -s -w "\n" http://127.0.0.1:18769/__locus_gateway_liveness
curl -s -w "\n" http://127.0.0.1:18769/__locus_gateway_readiness
```

`ops/probe_production_state.py` is a read-only observation probe: it GETs
only the liveness, readiness, and status endpoints (the status endpoint is
probed twice — unauthenticated to confirm the gate, and authenticated when
a status credential is supplied to read the deployment receipt), compares
the running release identity against the current source, and classifies the
result. It sends no inference traffic and mutates nothing. Add
`--status-key` (or export `LOCUS_STATUS_API_KEY`) so the running release
identity is available; without it the probe reports the identity as
unavailable rather than guessing, and staleness cannot be assessed.

The paused-start check passes only when all of these hold:

- exactly one PID owns `127.0.0.1:18769`
- liveness returns `healthy`
- readiness returns HTTP 503 with `admission.state == "draining"`, empty
  `unavailable_routes`, and route names that are environment identities
  (never `"0"`, `"1"`, ...)
- the startup log reports `deployed_commit` equal to the staged manifest's
  `source_commit` and `release_id` equal to the manifest's `release_id`.
  A receipt reporting `unknown` for either FAILS the gate.
- `runtime_publication.ready` is true with no `failed_effects`

Do not resume or send an inference request until this check passes.

## 6. Resume and serving readiness

```
/home/bamn/.local/share/locus/releases/<release-id>/venv/bin/locus resume
python3 ops/probe_production_state.py --status-key-file <protected-status-key-file>
```

The read-only production probe sends no inference traffic and reports
`HEALTHY` only when liveness, readiness, admission, publication, and available
release identity agree. Read the status key from a protected file so its value
does not enter shell history or process arguments. After resume, readiness
must return HTTP 200 with `admission.state == "ready"`, no unavailable routes,
and environment names. If the probe is not `HEALTHY`, pause and follow rollback.

Only after serving readiness passes, observe content-free route evidence and terminal outcomes for the first
operator-approved bounded workload. Confirm no startup, route-publication,
settlement, or secret-redaction failure before closing the window.

## 6a. Coordinated dashboard cutover (same release, same transaction)

The unified dashboard (`locus-dashboard.service`, `127.0.0.1:18800`) must
run the same qualified release as the gateway. Do not leave it on the
previous release after the gateway cutover.

1. After gateway serving readiness passes (section 6), update only the
   dashboard ExecStart target to the candidate release venv, keeping the
   gateway URL, bind address, and port unchanged:

```
ExecStart=/home/bamn/.local/share/locus/releases/locus-rc-664880990b8a/venv/bin/locus-dashboard --gateway http://127.0.0.1:18769 --bind 127.0.0.1 --port 18800
```

2. Reload and restart the dashboard unit, then verify all of the following
   before declaring success:

```
systemctl --user daemon-reload
systemctl --user restart locus-dashboard.service
systemctl --user show locus-dashboard.service -p ExecStart,ActiveState,ExecMainPID
curl -s -o /dev/null -w "%{http_code}\n" http://127.0.0.1:18800/
curl -s http://127.0.0.1:18800/api/auth
curl -s http://127.0.0.1:18800/api/live
```

   - dashboard PID is the only listener on `127.0.0.1:18800`, ExecStart names
     the candidate release, unit active
   - `/` returns 200; unauthenticated `/api/live` returns 401
     `dashboard_auth_required` (authentication gate intact)
   - after operator sign-in, SSE reports `Live stream connected` with real
     metrics and provenance, telemetry freshness reads current against the
     live log size, and configuration controls (policies, credentials)
     render with unsaved-edit preservation
   - if any dashboard check fails, roll back both units (section 7)

## 6b. Canary plan (minimal, individually authorized)

Admission pressure is tested synthetically, never with a live FI burst:
use the loopback acceptance/benchmark fixtures and the isolated-release
probe, which exercise queueing, ceilings, and `Retry-After` without
metered traffic.

Real-provider canaries are minimal and each requires individual explicit
authorization before it is sent:

1. One Meta chat completion with a small `max_tokens` cap; assert HTTP 200,
   a recorded terminal outcome, and no credential material in telemetry.
2. One FI request; assert routing, terminal outcome, and admission
   accounting. No concurrency burst — pressure evidence comes from the
   synthetic tests above.
3. One controlled failure (invalid model); assert a typed error and no
   retry storm, then confirm readiness returns to 200.

Do not send any canary without that explicit authorization.

## 7. Rollback

If any gate in step 5 or 6 fails, or the bounded observation in step 6 shows a
new failure:

The rollback target is the known-good healthy release
`locus-rc-58265f1d7deb` (isolated readiness PASS at preflight). It supports
`LOCUS_START_PAUSED` and the current control-path CLI. Never roll back to
the historically defective `e41b70da…` release.

```
rm -f /home/bamn/.config/systemd/user/fi-gateway.service.d/30-candidate.conf
cp -a /home/bamn/.config/systemd/user/fi-gateway.service.backup \
      /home/bamn/.config/systemd/user/fi-gateway.service
cp -a /home/bamn/.config/systemd/user/fi-gateway.service.d.backup \
      /home/bamn/.config/systemd/user/fi-gateway.service.d
cp -a /home/bamn/.config/systemd/user/locus-dashboard.service.backup \
      /home/bamn/.config/systemd/user/locus-dashboard.service
systemctl --user daemon-reload
systemctl --user restart fi-gateway.service
systemctl --user restart locus-dashboard.service
/home/bamn/.local/share/locus/releases/locus-rc-58265f1d7deb/venv/bin/locus pause
```

Verify the restored state:

The restored release is readiness-qualified, so the current
`/__locus_gateway_*` paths apply:

```
systemctl --user status fi-gateway.service --no-pager
systemctl --user show locus-dashboard.service -p ExecStart,ActiveState
curl -s -w "\n" http://127.0.0.1:18769/__locus_gateway_liveness
curl -s -w "\n" http://127.0.0.1:18769/__locus_gateway_readiness
curl -s -o /dev/null -w "%{http_code}\n" http://127.0.0.1:18800/
```

The restored release answers liveness healthy and readiness 200 with
`admission.state == "ready"` after an explicit resume, and the dashboard
returns 200 on the restored release. Keep traffic paused until the operator
confirms resume. If readiness is not 200, do not accept the rollback as
known-good — pause and escalate.

Do not delete either immutable release directory. Record the candidate
failure evidence (startup log, readiness body, status body) before
reactivating traffic.

## 8. Post-activation evidence to record

- candidate release ID, source commit, code identity, config fingerprint,
  dependency revision, PID
- gateway wheel and `runaway_guard` wheel SHA-256 digests
- readiness and liveness response bodies (content-free)
- the `ops/probe_production_state.py` verdict and JSON observation document
- the bounded observation's request count, terminal outcome categories and
  accounting-anomaly count
- the rollback release's receipt, unchanged

## Periodic readiness observation

After confirming the status secret is at
`/home/bamn/.fi-gateway/status_secret`, the operator can install the provided
read-only user timer:

```
install -m 0644 ops/systemd/locus-readiness-probe.service ~/.config/systemd/user/
install -m 0644 ops/systemd/locus-readiness-probe.timer ~/.config/systemd/user/
systemctl --user daemon-reload
systemctl --user enable --now locus-readiness-probe.timer
```

Each run records readiness and release identity in the user journal. A
non-healthy result exits nonzero and is visible as a failed oneshot; repeated
failures show sustained degradation. The timer never restarts the gateway or
sends inference traffic. Inspect it with
`systemctl --user list-timers locus-readiness-probe.timer` and
`journalctl --user -u locus-readiness-probe.service`.

## Operator-only actions this runbook cannot perform

- restarting or stopping the live service
- changing live service configuration or credentials
- switching the production release target
- sending live provider inference traffic or an unapproved canary
- pushing code

All of the above were performed by an automated process during
qualification and remain unexecuted against production.
