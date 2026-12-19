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
| Candidate | Derive from the current qualification report and newly staged release manifest. |
| Rollback target | Derive from the authenticated live deployment receipt and active unit `ExecStart`; qualify its manifest and isolated readiness before recording it. |
| Dashboard unit | `locus-dashboard.service`, `127.0.0.1:18800`, ExecStart must name the same candidate release venv as the gateway after cutover |
| Candidate source | the commit recorded in the qualification report for the candidate you are activating |
| Candidate release directory | the path you pass to `ops/stage_release.py --out` |
| Operator credential sources | systemd `LoadCredential=` files; unchanged by this runbook |

Do not select a rollback release by a historical name or path. The release
currently running is only a rollback candidate after its authenticated
receipt, unit command, manifest, and isolated readiness have been checked.
If any identity is missing or disagrees, stop before changing either unit.

## 0a. Go-authoritative sidecar (only when `LOCUS_CAPACITY_MODE=go`)

Go-authoritative serving adds a durable sidecar (`concurrencyd`) that
owns the physical concurrency ceiling. The sidecar is NOT optional
infrastructure: without it the gateway's Go-mode readiness is 503.

| Item | Value |
|---|---|
| Sidecar unit | `locus-concurrencyd.service` (system unit) |
| Broker unit | `locus-operator-broker.service` (system unit) |
| Release location | `/usr/local/share/locus/current` — a versioned release, NOT a private user's home directory |
| Broker runtime directory | `/run/locus-operator-broker` — owned by the broker, never shared with the sidecar |
| Durable state directory | `/var/lib/locus-concurrency` (mode 0700) — holds the WAL, the initialization marker, and the writer lock |
| Socket | `/run/locus-concurrency/concurrency.sock` |
| Operator socket | `/run/locus-concurrency/operator.sock` |
| Broker socket | `/run/locus-operator-broker/broker.sock` (mode 0660, access group) |
| Gateway operator identity mode | `LOCUS_OPERATOR_IDENTITY_MODE=split_identity` |
| Startup mode | `--durable --state-dir ... --ledger-path ...` |

The release location is NOT optional. The sidecar and the broker run
under their own service accounts, and a service account cannot TRAVERSE
a private user's home directory (typically 0750, owned by that user).
A unit that runs out of one fails to reach its own code, so the
deployment looks configured while nothing is running. Install the
release first:

```
ops/install_locus_release.sh --unit
```

The installer stages a complete release, verifies it against a manifest
of its own digests (including the sidecar binary), publishes it under a
content-addressed release id, and activates it through an atomic
symlink swap. The active release is never modified in place, and every
previous release is preserved for rollback.

The sidecar binary is part of the release, always: it is built from the
source tree or supplied with `--binary`, and its digest is part of the
release id. There is no source-only activation mode, so a release can
never be activated without its executable. The release id is the
STAGED BUNDLE's digest, so it covers the actual binary bytes: two
builds of identical source that produce different executables are two
different releases.

Migrating from a LEGACY fixed-binary installation (a real executable
at `/usr/local/bin/concurrencyd` and no `current` release yet) is a
distinct case: the legacy executable is captured and preserved, the
new release is activated first, and the link is installed last, so an
interruption never leaves a dangling link.

The broker's peer authorization is stated explicitly in
`LOCUS_OPERATOR_BROKER_ALLOWED_UIDS`. The broker's socket is
group-accessible, so the allow-list is what states WHO may invoke the
broker's operator mutations; the shipped entrypoint refuses to start
without it.

The gateway itself must also declare `LOCUS_OPERATOR_IDENTITY_MODE=split_identity`
in its effective environment. Without that setting, the gateway refuses to
assume single-identity direct publication even if no socket paths are
visible. Verify the effective gateway environment through its unit or
environment file before activation; `locus doctor` reports the resolved mode.

The broker's ACCESS GROUP is `LOCUS_OPERATOR_BROKER_GROUP`. It ships
EMPTY in the unit, and the entrypoint resolves the named access group
(`locus-gateway`) itself. The unit deliberately does not hard-code the
name: a value the entrypoint cannot parse would make the shipped
configuration refuse to start, and two places naming the same group is
two places to disagree.

A drop-in MAY override it with a numeric GID or a group NAME:

```
systemctl edit locus-operator-broker
```

```
[Service]
Environment=LOCUS_OPERATOR_BROKER_GROUP=<numeric gid or group name>
```

Either form resolves through the host's group database. A group that
does not exist on the host is FATAL: the broker refuses to start rather
than binding a socket under an access policy it could not resolve.

### The four required identity settings

The authority plane's identities are NUMERIC and are NOT discoverable from
the shipped units, so they must be supplied per host. Four settings are
required, and a deployment that omits any one of them fails closed:

| Setting | Unit | Value | Consequence when unset |
|---|---|---|---|
| `LOCUS_SOCKET_GID` | `locus-concurrencyd.service` | the `locus-gateway` gid | the socket stays owner-only and the gateway cannot reach it |
| `LOCUS_WORKER_UIDS` | `locus-concurrencyd.service` | the `locus-gateway` uid | no worker identity is authorized |
| `LOCUS_OPERATOR_UIDS` | `locus-concurrencyd.service` | the `locus-operator` uid | no operator identity is authorized |
| `LOCUS_OPERATOR_BROKER_ALLOWED_UIDS` | `locus-operator-broker.service` | the `locus-gateway` uid | the broker refuses to start |

The broker's setting is the FOURTH: it states which peers may invoke the
broker's operator mutations, and it is required because the broker's socket
is group-accessible. Without it, "can connect" would silently mean "may
drain the sidecar and replace the capacity policy".

Supply them through a drop-in on each unit, keeping the shipped units
unchanged:

```
systemctl edit locus-concurrencyd
```

```
[Service]
Environment=LOCUS_SOCKET_GID=<locus-gateway gid>
Environment=LOCUS_WORKER_UIDS=<locus-gateway uid>
Environment=LOCUS_OPERATOR_UIDS=<locus-operator uid>
```

```
systemctl edit locus-operator-broker
```

```
[Service]
Environment=LOCUS_OPERATOR_BROKER_ALLOWED_UIDS=<locus-gateway uid>
```

Read the deployed ids from the provisioned accounts rather than assuming
them:

```
id -u locus-gateway
id -g locus-gateway
id -u locus-operator
```

The broker's startup also REQUIRES its cross-process startup lock: an
unavailable lock -- a lock file that cannot be opened, or a bounded-wait
acquisition timeout -- refuses the startup before the broker's socket is
bound. That lock is what serializes two cooperating brokers onto one socket
path, so a broker that cannot take it must not start.

The access group is configured once for the whole authority plane:
`LOCUS_OPERATOR_BROKER_GROUP` names the group that may REACH the
broker's socket (the same group the sidecar's sockets use), and the
broker refuses to start when it cannot resolve one.

Each service manages its OWN runtime directory. `/run/locus-concurrency`
belongs to `locus-concurrencyd`, and `/run/locus-operator-broker`
belongs to `locus-operator`. systemd recursively chowns a runtime
directory to its unit's `User=`/`Group=`, so two units managing one
directory under different users would fight over its ownership and
could leave the sidecar's sockets unreachable. The broker still
reaches the sidecar's sockets: they live in the sidecar's directory,
which the broker's group can traverse.

The durable startup contract (fail-closed, enforced by the daemon):

| Scenario | Required behavior |
|---|---|
| First installation | Initialize durable state intentionally (the daemon writes and fsyncs the initialization marker) |
| Normal restart | Replay the existing WAL; outstanding reservations are retained and the recovery gate blocks new grants until an authenticated worker reconciles |
| SIGKILL during active work | Retain outstanding reservations (the WAL is fsync'd per commit) |
| Expected ledger missing | Refuse production startup — the daemon must not mint a fresh authority over lost history |
| Expected ledger empty | Refuse production startup, for the same reason |
| Corrupt committed ledger | Refuse startup (the existing hard failure on corruption is preserved) |
| Second daemon on the same ledger | Refuse — the exclusive writer lock is held for the first process's lifetime |
| Unprivileged state directory | Refuse — the state directory must be private (0700) and owned by the daemon's UID |
| Symlinked state or ledger path | Refuse — a substituted path could redirect durable state |
| Sidecar unavailable | Gateway Go-mode readiness 503 (`go_authority_unavailable`) |

Startup establishes that the sidecar is listening AND that its recovered
policy/state is valid. A running process is NOT readiness: the gateway
verifies the sidecar's installed policy revision/fingerprint, its
recovery gate, and its drain state.

Worker and operator identities are SEPARATE and both explicit
(`--worker-uids`, `--operator-uids`): a worker may hold reservations and
read state; only an operator may mutate policy or reconcile. A worker
without the operator role has no policy-mutation or recovery
administrative authority.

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

Staging runs both venv entry points with `--help`, confirms that `gateway`
imports from the candidate venv, and records `console_scripts_verified` in the
manifest. A source-only `--skip-venv` stage is not eligible for global CLI
promotion.

After gateway and dashboard cutover, collect fresh authenticated gateway
status, dashboard response identity, and both active unit `ExecStart` values.
Only then promote the global `locus` link. Supply a sanitized evidence JSON:

```json
{
  "gateway": {"release_id": "<candidate-id>", "readiness_status": 200,
               "publication_complete": true},
  "dashboard": {"release_id": "<candidate-id>"},
  "units": {"gateway_exec_start": "<candidate release command>",
            "dashboard_exec_start": "<candidate release command>"}
}
```

The gateway release ID must come from authenticated status and the dashboard
ID from the live dashboard response headers. Do not construct evidence from
the manifest alone. Promotion writes a private transaction record and uses an
atomic symlink replacement; if promotion fails it restores the previous link.

```
python3 ops/deployment_recovery.py promote-cli-link \
  --release-root /home/bamn/.local/share/locus/releases/<release-id> \
  --evidence /path/to/fresh-release-evidence.json \
  --link /home/bamn/.local/bin/locus \
  --transaction /home/bamn/.local/state/locus/cli-promotion.json
```

To roll back the CLI link, the transaction command restores the exact old link
only if the global link still points at the promoted candidate:

```
python3 ops/deployment_recovery.py restore-cli-link \
  --transaction /home/bamn/.local/state/locus/cli-promotion.json
```

After promotion, run `locus status` and confirm the CLI, gateway, and dashboard
release IDs agree. Status warns when any identity is unknown or skewed.

## 2. Pre-cutover backup

Record the authenticated gateway receipt and the exact active unit commands
before choosing the rollback root. The receipt's `release_id`, `deployed_commit`,
`code_identity`, and PID must agree with the active gateway `ExecStart` root.
The dashboard `ExecStart` root and its response identity must agree as well.
Only after that comparison, set `ROLLBACK_RELEASE` to the verified root and
derive it from the observations; do not copy values from a previous runbook
execution.

Back up the live unit configuration and save fresh authenticated evidence:

```
systemctl --user status fi-gateway.service --no-pager
cp -a /home/bamn/.config/systemd/user/fi-gateway.service \
      /home/bamn/.config/systemd/user/fi-gateway.service.backup
cp -a /home/bamn/.config/systemd/user/fi-gateway.service.d \
      /home/bamn/.config/systemd/user/fi-gateway.service.d.backup
cp -a /home/bamn/.config/systemd/user/locus-dashboard.service \
      /home/bamn/.config/systemd/user/locus-dashboard.service.backup
mkdir -p ~/.local/state/locus/deployment-evidence
<active-release-venv>/bin/locus status --json \
  > ~/.local/state/locus/deployment-evidence/pre-cutover-status.json
systemctl --user show fi-gateway.service -p ExecStart,ExecMainPID \
  > ~/.local/state/locus/deployment-evidence/pre-cutover-gateway-unit.txt
systemctl --user show locus-dashboard.service -p ExecStart,ExecMainPID \
  > ~/.local/state/locus/deployment-evidence/pre-cutover-dashboard-unit.txt
```

Do NOT delete or modify the rollback release directory. Do not copy
credential values into the backup; record paths, ownership and mode only.

Confirm the recorded rollback candidate is intact and startable before changing
the unit target:

```
test -x "$ROLLBACK_RELEASE/venv/bin/python"
test -x "$ROLLBACK_RELEASE/venv/bin/locus"
test -x "$ROLLBACK_RELEASE/venv/bin/locus-dashboard"
test -f "$ROLLBACK_RELEASE/release_manifest.json"
python3 - "$ROLLBACK_RELEASE/release_manifest.json" <<'PY'
import json, pathlib, sys
manifest = json.loads(pathlib.Path(sys.argv[1]).read_text())
assert manifest.get("release_id")
assert manifest.get("console_scripts_verified") is True
assert {"locus", "locus-dashboard"}.issubset(set(manifest.get("console_scripts", [])))
PY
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

When it passes, record the verified paused start in the transaction with the
candidate's ACTUAL PID and runtime generation (identical route list as
before):

```
python3 ops/deployment_recovery.py checkpoint \
  --path ~/.local/state/locus/deployment-transaction.json \
  --stage paused_verified --previous-pid <pid> \
  --previous-executable <absolute-python-path> \
  --previous-release-id <release-id> \
  --candidate-release-id <candidate-release-id> \
  --candidate-pid <candidate-pid> --runtime-generation <generation> \
  --expected-route <route-from-authenticated-status> \
  --expected-route <route-from-authenticated-status>
```

## 5a. Authorize activation

Resume only after the candidate is confirmed against its APPROVED release
manifest. The `activation_authorized` checkpoint fails closed unless the
manifest's `release_id` matches the candidate; it records the approval state
and manifest path in the transaction:

```
python3 ops/deployment_recovery.py checkpoint \
  --path ~/.local/state/locus/deployment-transaction.json \
  --stage activation_authorized \
  --approved-manifest <release-root>/release_manifest.json \
  --previous-pid <pid> --previous-executable <absolute-python-path> \
  --previous-release-id <release-id> \
  --candidate-release-id <candidate-release-id> \
  --expected-route <route-from-authenticated-status> ...
```

Stages never move backwards, and the transaction cannot record `complete`
until serving has been verified against fresh live evidence. If activation
is interrupted, the transaction records a persistent `recovery_action` and
drives the readiness probe's `deployment_activation_pending` attribution
(durable alerts land in `~/.local/state/locus/readiness-alerts.jsonl` once
the pending activation exceeds its window); recover with `recover-previous`
or complete the activation deliberately — never silently abandon it.

## 6. Resume and serving verification

```
/home/bamn/.local/share/locus/releases/<release-id>/venv/bin/locus resume
python3 ops/deployment_recovery.py verify-activation \
  --transaction ~/.local/state/locus/deployment-transaction.json --apply
python3 ops/probe_production_state.py --status-key-file <protected-status-key-file>
```

`verify-activation --apply` reads fresh systemd and authenticated-control
evidence and advances the transaction to `serving_verified` ONLY when the
exact candidate process is running, every expected route accepts admission,
and global admission is open. It never resumes traffic itself; a blocked
verification keeps traffic paused and records the recovery action. After
serving is verified, close the transaction:

```
python3 ops/deployment_recovery.py checkpoint \
  --path ~/.local/state/locus/deployment-transaction.json \
  --stage complete \
  --previous-pid <pid> --previous-executable <absolute-python-path> \
  --previous-release-id <release-id> \
  --candidate-release-id <candidate-release-id> \
  --candidate-pid <candidate-pid> --runtime-generation <generation> \
  --expected-route <route-from-authenticated-status> ...
```

The read-only production probe sends no inference traffic and reports
`HEALTHY` only when liveness, readiness, admission, and publication agree
(and any available release identity matches the source). Read the status key from a protected file so its value
does not enter shell history or process arguments. For deployment qualification,
also require an authenticated receipt matching the staged release manifest:

```
python3 ops/probe_production_state.py --strict \
  --status-key-file <protected-status-key-file> \
  --expected-manifest <release-root>/release_manifest.json
```

Strict mode requires a nonempty release ID, commit, and code identity matching
that manifest. Readiness must be HTTP 200 with `ready == true`,
`admission.state == "ready"`, no unavailable routes, and environment names.
If the strict probe is not `HEALTHY`, pause and follow rollback. Compatibility
mode without `--strict` remains available for observation but is not a
deployment qualification result.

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
ExecStart=<candidate-release-root>/venv/bin/locus-dashboard --gateway http://127.0.0.1:18769 --bind 127.0.0.1 --port 18800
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
the previously verified `$ROLLBACK_RELEASE` (isolated readiness PASS at
preflight). It supports
`LOCUS_START_PAUSED` and the current control-path CLI. Never roll back to
any release whose identity or isolated readiness is unverified.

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
"$ROLLBACK_RELEASE/venv/bin/locus" pause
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

The launcher stores the status secret at
`/home/bamn/.local/state/locus/status_secret`. The operator can install the
provided read-only user timer:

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
