# Go Concurrency Authority — go mode (execution permits)

Status: **implemented and live-tested**. In `go` capacity mode the Go
sidecar (`concurrency/`, binary `concurrencyd`) is the physical
capacity authority: it issues execution permits. Python retains
orchestration — auth, routing, provider adapters, streaming, retries
execution, usage/spend accounting, logical quotas — and calls the
authority for reservation decisions.

Client: `gateway/runtime/go_capacity_authority.py`
(`GoCapacityAuthority`, shared per socket domain). Interface and modes:
`gateway/runtime/capacity_authority.py`.

## 1. Ownership boundary

| Go authority (`concurrency/`) | Python gateway |
|---|---|
| Atomic multi-scope slot checks; admit / queue / reject | Caller auth, identity, client API keys |
| Foreground reserve, retry-attempt budgets, bounded per-provider queues, per-client limits, deadline/cancel removal | Routing, provider/target selection, fallback |
| Exactly-once release (ID + epoch fencing), lease expiry ⇒ UNCERTAIN | Provider adapters, transport, streaming, retry execution |
| Generation fencing, drain, restart classification, recovery gate | Request lifecycle, cancellation propagation, response delivery |
| Worker-ownership index (who may mutate a reservation) | Usage/spend accounting, ledger, observability content |
| | Config, reload, operator CLI |

Modes (`LOCUS_CAPACITY_MODE`, default `python`):
`python` (local, unchanged), `shadow` (executes locally; sidecar votes
via `PreviewAcquire` in `gateway/runtime/concurrency_mirror.py`,
diagnostics only), `go` (sidecar permits are authoritative).
Mode pins per logical request id for the request lifetime — a reload or
generation swap mid-request can never switch authority underneath it;
`reacquire()` refuses on divergence (`authority_mode_changed`).

`PreviewAcquire` replies include the decision, authority epoch, and current
published policy revision. The shadow mirror counts a structurally valid
preview response separately from a decision that is comparable under
equivalent policy and occupancy. The authenticated status projection exposes
sanitized cumulative counters and a mirror-process-bound snapshot; a
qualification compares explicit before/after snapshots, so normal diagnostic
ring eviction does not discard counted observations.

## 2. Running the sidecar

```
concurrencyd --socket <path> [--operator-socket <path>] \
  [--snapshot-path <file>] [capacity flags] \
  (--operator-uids <uid,...> | --allow-inferred-operators)
```

### Deployment (separate identities)

The sidecar can run under three distinct, non-root service identities:

```
ops/provision_concurrencyd_accounts.sh   # create the accounts/groups
ops/install_concurrencyd.sh --unit       # install the binary and the unit
```

`locus-concurrencyd` owns the sidecar and its durable state;
`locus-gateway` is the gateway (a WORKER identity); `locus-operator` is
the operator control plane (an OPERATOR identity). The GROUPS carry the
ACCESS policy (the socket's group owns the runtime directory, and both
sockets live in it, so a peer must be able to TRAVERSE the directory to
reach either socket); the numeric `--worker-uids` / `--operator-uids`
authorization carries the AUTHORITY policy and keeps the roles
separate.

The unit's identities are UNSET by default and the daemon fails closed
until they are supplied through a drop-in:

```
[Service]
Environment=LOCUS_SOCKET_GID=<locus-gateway gid>
Environment=LOCUS_WORKER_UIDS=<locus-gateway uid>
Environment=LOCUS_OPERATOR_UIDS=<locus-operator uid>
```

The gateway's Python client reaches the operator plane through
`LOCUS_CAPACITY_OPERATOR_SOCKET=<operator socket path>`.

- Socket: Unix domain, dir `0700`, file `0600`; refuses to hijack a live
  socket (dial-probe first, only stale files unlinked).
- Auth: `SO_PEERCRED` per connection; default allow = server euid.
  Control-plane ops additionally require the operator role
  (`PEER_DENIED` otherwise). The operator policy is explicit: the
  daemon refuses to bind unless `--operator-uids` names the operator
  service identities or `--allow-inferred-operators` acknowledges
  single-identity operation. `SO_PEERCRED` uid checks cannot separate
  same-user processes, so in the single-identity layout the real
  operator boundary is the gateway-brokered control socket plus the
  private socket directory — never direct sidecar access from anywhere
  else. Prefer distinct service identities wherever the platform
  allows it.
- Framing: `u32 BE length || JSON`, max 64 KiB/frame, max 4096 req/conn
  (then server closes; client redials). Envelope
  `{"v":1,"op":"...","id":"...","body":{...}}`; `v != 1` ⇒
  `UNSUPPORTED_VERSION`. Unknown fields rejected; per-field byte caps;
  no credential/token fields on the wire by construction.
- Env: `LOCUS_CAPACITY_SOCKET` (socket path),
  `LOCUS_CAPACITY_TIMEOUT_S` (per-RPC timeout, default 0.25),
  `LOCUS_CAPACITY_OPERATOR_SOCKET` (OPTIONAL operator socket path).

### The operator socket

The sidecar can serve a SECOND socket (`--operator-socket`) that
carries ONLY the operator role's operations: `SetDrain`,
`PreparePolicy`, `ActivatePolicy`, `PublishPolicy`,
`UpdateGeneration`, `RecoverAuthority` and `Reconcile`.

With an operator socket configured:

* the WORKER socket REFUSES those operations;
* the OPERATOR socket serves them, and REFUSES worker operations
  (`Acquire`, `Release`, `ObserveAttempt`, ...);
* a peer without the operator role cannot connect to the operator
  socket at all.

This lets the deployment separate the gateway's SERVING identity from
the OPERATOR control plane, and never holds operator authority on the
socket used for admission.

Both sockets live in the same runtime directory, so they share that
directory's group and mode. The access group must therefore contain
BOTH the gateway account and the operator account. Group membership
grants REACHABILITY only: the numeric `--worker-uids` /
`--operator-uids` authorization decides what each peer may DO.

Without `--operator-socket`, the single-socket deployment is
unchanged: one identity holds both roles.

`LOCUS_CAPACITY_OPERATOR_SOCKET` makes the Python client route the
operator operations to the operator socket. It is unset by default, so
the single-identity deployment is unaffected.

### The operator broker

**Reaching the operator socket does not change the caller's identity.**
The socket authorizes the peer's NUMERIC UID (`SO_PEERCRED`), so a
serving gateway running as the WORKER account is refused at the
operator socket even though it connected to the operator socket's
path. That refusal is correct: the serving process must not be able to
become the operator.

So under the declared service identities the publication is
BROKERED. A separate process -- the operator broker -- runs as the
OPERATOR account and is the only thing that calls `PreparePolicy` and
`ActivatePolicy`. The serving gateway submits a CONSTRAINED,
AUDITABLE request to the broker and never performs the operator
operations itself.

```
locus-gateway (worker)  --constrained request-->  operator broker  --operator socket-->  concurrencyd
                                                             (locus-operator identity)
```

The broker serves only a fixed operation set (`publish_policy`,
`prepare_policy`, `activate_policy`, `set_drain`,
`authority_snapshot`). It never relays an arbitrary operation, never
accepts a socket path or a credential from its peer, and never returns
prompt or response content -- only the receipt and the authority
identity it published under. Its audit trail is content-free.

The gateway must explicitly set `LOCUS_OPERATOR_IDENTITY_MODE` to
`single_identity` or `split_identity`. In `single_identity` mode, the
operator broker and separate operator socket must both be unset for direct
operator publication to be allowed. In `split_identity` mode,
`LOCUS_OPERATOR_BROKER_SOCKET` must name the broker socket; an unset or
unavailable broker fails closed. An unset or unknown identity mode is a
configuration error, even when no socket paths are present. `locus doctor`
reports this mode with the broker authorization evidence, without exposing
socket paths.

Run it as the operator account:

```
ops/run_operator_broker.py --socket /run/locus-operator-broker/broker.sock
```

The broker's socket lives in the BROKER'S OWN runtime directory
(`/run/locus-operator-broker`), never in the sidecar's. systemd
recursively chowns a runtime directory to its unit's `User=`/`Group=`,
so two units that manage the same directory under different users
would fight over its ownership: starting the broker could change the
ownership of the sidecar's socket directory and its socket files, and
leave the sidecar unreachable for the peers it exists to serve. Each
service therefore owns its own directory, and the broker reaches the
sidecar's sockets through the access group instead.

### The broker's socket access policy

The broker is reached by the serving gateway, which runs as a
DIFFERENT service identity. The socket's mode and group ARE the
reachability mechanism, so:

* the socket is created **0660** with the deployment's access GROUP
  (the same group the sidecar's sockets use). An owner-only socket
  would be unreachable by the very peer the broker exists to serve,
  and the broker would look healthy while every publication failed;
* applying that access policy is **FATAL**. A `chmod` or `chown` that
  fails stops the broker from starting rather than leaving an
  unreachable socket behind a healthy-looking process. This matches
  the Go daemon, which also fails closed on a socket-mode or
  socket-group failure;
* the group is named by `LOCUS_OPERATOR_BROKER_GROUP`. It accepts a
  numeric GID or a group NAME, and the shipped unit leaves it EMPTY so
  the entrypoint resolves the named access group `locus-gateway`
  itself -- a unit that hard-coded a value the entrypoint could not
  parse would make the shipped configuration refuse to start. An
  unresolvable group is fatal: the broker refuses to start rather
  than serve an owner-only socket;
* the group carries **REACHABILITY only**. What a peer may DO is
  decided by the broker's operation allow-list and by the sidecar's
  numeric peer authorization.

The broker's startup never removes anything it has not PROVEN is a
dead socket. A path that is not a socket is refused outright, and a
socket is replaced only when the connect is REFUSED: only
`ECONNREFUSED` proves that nothing is listening. A permission error,
a timeout, or any other ambiguous failure refuses the replacement,
because a socket the broker may not connect to may be serving a peer
that is allowed to.

The probe and the unlink are two operations, so the entry at the path
can CHANGE between them. The identity the probe recorded (device and
inode) is therefore RE-VERIFIED immediately before the cleanup, and a
changed path is an error rather than something to remove. Cooperating
brokers also SERIALIZE their startup with an exclusive lock derived
from the socket path, so two brokers cannot race onto the same path.

That startup lock is MANDATORY, not best-effort. An unavailable lock --
no `fcntl`, a lock file that cannot be opened, or a bounded-wait
acquisition timeout -- REFUSES the startup with a dedicated error
BEFORE the socket is bound or the path is touched. The lock is what
makes the mutual exclusion real, so a broker that cannot take it must
not start: an unguarded bind is exactly how two cooperating brokers
would enter their startup paths together.

The recheck narrows the window; it does not eliminate it. The safety
argument is the dedicated runtime directory's OWNERSHIP together with
the recheck and the startup lock -- not the recheck alone.

### The broker's peer authorization

The broker's socket is group-accessible, so whoever is in the access
group can CONNECT. Connection is not authorization: the UIDs
permitted to invoke the broker's operator mutations are stated
explicitly in `LOCUS_OPERATOR_BROKER_ALLOWED_UIDS`, and a peer
outside that list is refused with `unauthorized_peer`. The identity
comes from the kernel's `SO_PEERCRED` -- the credentials of the
connecting PROCESS -- so a peer cannot claim an identity it does not
hold, and an unidentified peer is never authorized.

This is PEER authorization, not APPLICATION authorization. It
establishes WHO may ask. It does NOT establish that the request is
itself an authorized operator ACTION: a permitted peer can submit any
request in the broker's allow-list. The application-level
authorization stays with the gateway's authenticated operator-control
path, which verifies an operator credential before it dispatches. The
two are separate boundaries and neither substitutes for the other.

The shipped entrypoint REQUIRES the allow-list and fails closed
without one, exactly as the sidecar's unit ships its peer identities
unset and refuses to start until they are supplied. The broker
process exists only for the separated identities; the
single-identity layout never runs it, because the serving process
publishes directly instead.

### The activation contract

The installer activates a release through TWO paths: the `current`
symlink, which selects the active release, and the fixed binary link,
which is what the sidecar is started through.

A MANAGED installation has ONE path to change: the binary link already
resolves through `current`, so the single swap activates it. A FRESH or
LEGACY installation has TWO, and two renames cannot be made jointly
atomic -- so the second path's failure is handled EXPLICITLY. The
prior state of the first path is recorded before either changes, and a
failed cutover RESTORES it. The restoration is VERIFIED, not assumed.

Every operation that creates, replaces, or verifies an activation
artifact is CHECKED. The activation function is invoked inside a
command condition, where `set -e` is SUSPENDED, so an unchecked
failure would otherwise be reported as a successful activation. The
installer reports three outcomes: success, a clean failure with the
previous state intact (exit 1), and a PARTIAL activation whose prior
state could not be restored (exit 3), which names the affected paths.

No previous release and no preserved legacy executable is deleted as
part of error handling: they are the rollback material.

### The release location

The sidecar and the broker run under their own service accounts. A
unit that runs out of a **private user's home directory** cannot
reach its own code: a home directory is typically mode 0750 and
owned by one user, so a service account that is not in that user's
group cannot TRAVERSE it. The deployment would look configured while
the service never started.

Each service manages its OWN runtime directory:
`/run/locus-concurrency` belongs to `locus-concurrencyd`, and
`/run/locus-operator-broker` belongs to `locus-operator`. systemd
recursively chowns a runtime directory to its unit's `User=`/`Group=`,
so two units managing one directory under different users would fight
over its ownership: starting the broker could change the ownership of
the sidecar's socket directory and its socket files, and leave the
sidecar unreachable for the peers it exists to serve.

So the code is installed under `/usr/local/share/locus`, which is
world-readable and world-traversable, and owned by root so no service
identity can change the code it runs:

```
ops/install_locus_release.sh                    # install the release
ops/install_locus_release.sh --unit             # also install the units
ops/install_locus_release.sh --binary PATH      # use a prebuilt binary
```

The sidecar binary is part of the release, ALWAYS, and its bytes are
part of the release identity.

The sidecar binary is part of the release, ALWAYS. It is either built
from the source tree or supplied with `--binary`, and either way it is
covered by the release manifest and its digest is part of the release
id. There is deliberately no source-only activation mode: a release
without its executable would let the deployed daemon diverge from the
release it belongs to, and the same source-derived id would describe
two different bundles.

The units run with `ProtectHome=true`, so the home directories are
hidden from them entirely: the release is outside them, and hiding
them keeps the services away from private files.

### The versioned release

The active release is never modified IN PLACE. The installer STAGES a
complete release, VERIFIES it against a manifest of its own digests
(including the sidecar binary, so the installed executable is proven
to be the one the manifest names), PUBLISHES it under a
content-addressed release id, and ACTIVATES it through an atomic
symlink swap:

```
/usr/local/share/locus/releases/<id>/             a verified release
/usr/local/share/locus/current -> releases/<id>   the active release
/usr/local/bin/concurrencyd -> current/bin/concurrencyd
```

Removing the installed code before its replacement was complete would
leave the deployment broken if the copy failed, and it let a running
or restarting service observe missing or mixed-version code. The swap
is a `rename(2)`, so a service starting during an install sees either
the whole old release or the whole new one. Every previous release is
preserved, so a rollback does not require reinstalling.

THE RELEASE IDENTITY IS THE STAGED BUNDLE'S DIGEST, not the source
tree's. The bundle is staged FIRST -- including the executable -- and
the identity is then computed over it. That covers the actual binary
BYTES, whether they were built here or supplied, so two builds of
identical source that produce different executables are two different
releases. The source digest is kept separately as PROVENANCE.

The binary link is PERMANENT: `/usr/local/bin/concurrencyd` resolves
through the `current` symlink, so there is exactly ONE thing to swap
and the executable can never drift from the code it serves.

MIGRATION FROM A LEGACY FIXED-BINARY INSTALLATION is a distinct case.
When a real executable already occupies the fixed path and there is no
`current` release yet, replacing it with a symlink BEFORE the new
release is active would leave a DANGLING link if the install were
interrupted. So the legacy executable is CAPTURED and preserved under
the release prefix, the new release is activated FIRST, and only then
is the link installed. An interruption before the activation leaves
the legacy executable exactly as it was.

## 3. Operation set

| Op | Effect |
|---|---|
| `Acquire` | Atomic admit / queue / reject. Idempotent on `(logical_request_id, idempotency_key, attempt_id)`. Carries the client's composition-carried `policy_generation` (last snapshot-seen revision). |
| `PreviewAcquire` | Advisory vote only, never a permit (shadow path). |
| `WaitGrant` | Exact-ticket grant wait carrying the true admission deadline. One hold ≤ server cap; client re-issues within the overall timeout. Verdicts: `granted` / `cancelled` / `expired` / `authority_unavailable` (ticket stays queued, retry later). |
| `CancelPending` | Remove a queued entry by queue token (ownership-checked). A promotion race reconciles: a won race reports `granted` and must then be released. |
| `Release` | Settle by `(reservation_id, epoch, outcome)`. Exactly-once: duplicate ⇒ `ALREADY_RELEASED` (client verifies via follow-up `ObserveAttempt` before reporting settled). Stale epoch ⇒ `STALE_EPOCH`. |
| `RenewLease` | Extend a live reservation's lease. Allowed past deadline (marks lease-expired/uncertain, keeps the slot). Expiry never implies NOT_SENT and never auto-settles. |
| `ObserveAttempt` | Reservation state + scope counters; flags `lease_expired`, `uncertain`. Used by the client to reconcile lost replies. Cannot resolve queue tokens — use `ObserveTicket` for queued entries. The body is the authority's `Observation` struct, so the wire carries Go's own field names (`Found`, `Released`, `LeaseExpired`, `Uncertain`); the client reads that spelling AND the documented lowercase one (`found`, `released`, `lease_expired`, `uncertain`). A client that cannot read the answer cannot tell a settled permit from a live one, so it would keep every settled permit outstanding forever. |
| `ObserveTicket` | Exact-ticket state by queue token (owner only): `queued` (with position) / `granted` (with reservation id + epoch, settled grants included) / `cancelled` / `expired` / `unknown`. Read-only. Promotion-race reconciliation after an ambiguous `CancelPending`. |
| `ResolveReservation` | Look up a live reservation id + epoch by logical request id (owner only). |
| `GetCapacity` | The caps the authority has INSTALLED (target, provider, account, model, credential, client), the configured defaults, the gateway capacity, live actives, retry holdings, queue totals, counters, and the authority's epoch/revision/fingerprint. The installed cap tables are what the capacity inspector reads to report the QUALIFIED and EFFECTIVE limits per provider target. |
| `GetQueueState` | Per-provider partitioned queues with positions. |
| `GetHealth` | Liveness: epoch, policy revision, drain, active, queued, `recovery_pending`, uptime. No content. |
| `SetDrain` | **Operator.** Fail-closed drain switch; rejects new acquisitions, blocks promotion. |
| `UpdateGeneration` | **Operator.** Legacy epoch bump; invalidates old reservations + stale queued entries. Engine splits (authoritative): `RecoverAuthority` fences the authority epoch, `PublishPolicy` advances the policy revision — see §6. |
| `PublishPolicy` | **Operator.** Legacy revision bump (must increase); drops queued entries stamped with an older `policy_generation`. Live reservations are unaffected. Superseded by `PreparePolicy` / `ActivatePolicy` for real limit changes. |
| `PreparePolicy` | **Operator.** Validate a full limits snapshot (global/provider/account/model/credential/client/target/background/retry/queue) without touching the installed policy. Returns revision, fingerprint (SHA-256 of the canonical snapshot), validity, and violations. Fail-closed: violations install nothing. |
| `ActivatePolicy` | **Operator.** Install a prepared snapshot via compare-and-swap on the expected current revision; mismatch ⇒ `STALE_GENERATION`, nothing consumed. Bumps revision, drops stale-policy queued entries, leaves admitted reservations releasable. |
| `RecoverAuthority` | **Operator.** Fence the authority to a new epoch; invalidates unreleased reservations. Queued entries (policy-stamped only) stay queued and promotable. |
| `Reconcile` | **Operator.** Confirm restored live reservations after a restart; transfers their ownership to the reconciling worker and lowers the recovery gate. |

## 4. Python integration points

- `capacity_authority_for(handler, logical_request_id, mode)` —
  `gateway/runtime/coordinator_admission.py`: selects the pinned
  authority. `go` returns the shared sidecar client (probes the socket
  at selection: unreachable ⇒ `CapacityAuthorityError("socket_down")`).
  Go mode never silently falls back to Python; every RPC fault raises.
- Initial acquire — `gateway/runtime/coordinator_credentials.py`
  (go-acquire slice, after routing/identity, before any credential is
  held): builds one `CapacityRequest` from the resolved plan
  (client/provider/account/model/target, workload class from priority,
  deadline, runtime generation, idempotency key) and acquires through
  the pinned authority. `admitted` ⇒ proceed; `queued` ⇒ bounded
  `wait_grant` on the exact ticket (grant ⇒ admitted; no grant ⇒ cancel
  the precise ticket, fail `admission_timeout`); reject/fault ⇒
  fail-closed with the diagnostic reason.
- Release / reacquire — `AdmissionHolder`
  (`coordinator_admission.py`): in go mode the held ticket is a
  `GoTicket` settled only through the pinned authority
  (`ownership_mismatch` if it is not Go-issued). The Go acquire path
  stamps the pinned `CapacityRequest` on the ticket
  (`_grant_request`); `attach` adopts its immutable identity
  (logical id, provider/account/credential scope), so retry
  re-acquires as a new physical attempt (`attempt_kind="retry"`, new
  attempt id) under the same scopes and `close_logical` releases the
  right mode pin. No Python retry-budget slot is taken in go mode
  (Go enforces retry capacity at admission).
- Client guards (`go_capacity_authority.py`): one live reservation per
  logical id (second acquire while live raises; same
  `(logical, key, attempt)` replays the live ticket); `ReleaseResult`
  only after confirmed ack or observe-verified already-settled;
  `MAX_LIVE_TICKETS = 4096` and `MAX_DOMAIN_CLIENTS = 16` bound client
  state fail-closed; `MAX_PINNED_MODES = 4096` bounds the mode registry
  fail-closed (`authority_registry_full`, never evict a live pin).
  Handle capacity is reserved before any state-changing RPC, so an
  overload refusal issues no RPC and needs no compensation. A losing
  grant whose settle fails is retained as a bounded observable
  unresolved liability (`unresolved_liability`), never silently
  dropped. A request pinned to a validated policy revision that the
  authority has moved past fails typed (`publication_mismatch`) —
  only a client that never learned any revision bootstraps once.

## 5. Ownership semantics (fail-closed)

- Worker identity is the stable `(uid, pid)` observed at `Acquire`,
  scoped to the authority instance — never the connection, so
  reconnects keep their rights. `Release`, `RenewLease`,
  `ObserveAttempt`, `ResolveReservation`, `CancelPending`, `WaitGrant`
  are owner-checked: another worker ⇒ `PEER_DENIED`, unknown/missing
  record ⇒ deny.
- The ownership index is bounded: exhaustion unwinds the grant and
  reports `OWNERSHIP_UNAVAILABLE` — never an executable grant without
  ownership protection.
- Duplicate registration compares the existing owner: the same
  authenticated owner re-registering is idempotent success (even when
  the index is full); a different owner is denied (`PEER_DENIED`),
  never success; forged selectors are denied. Applies to
  reservation, queue-ticket, and logical-request keys; wait-grant and
  promotion paths deny on conflict without touching another owner's
  grant.
- Retry-budget, lease-TTL `[1s, 15min]` (default 60s), foreground
  reserve, bounded FIFOs per provider (no cross-provider head-of-line
  blocking), and generation fencing follow the mirrored Python
  contracts (atomic single-lock acquisition; only capacity-shaped
  rejections queue; hard rejections fail fast).

## 6. Restart recovery and operator semantics

- `concurrencyd --ledger-path <file>` (write-ahead durable):
  transitions are appended as `[u32 len][JSON][crc32]` frames with one
  fsync per append — admission, promotion, enqueue, settlement,
  cancellation/expiry, policy activation (full image + revision),
  authority/generation fencing, renewals — before they are reported
  committed. Startup replays in order under the single engine lock
  into a fenced new epoch and enters recovery mode
  (RECOVERING → RECONCILING → READY): new grants refuse
  `RECOVERY_PENDING` until authenticated `Reconcile` represents the
  outstanding liability. Torn trailing frame ⇒ truncate and discard
  (never acked); mid-file checksum failure ⇒ refuse to start, never
  silently discard history. Kill-restart holds caps with no
  over-admission; empty history starts ready. `--snapshot-path`
  remains as the legacy snapshot restore/export path (snapshot
  migrates to a ledger baseline when no ledger exists).
- Classification on restore: settled/expired-deadline ⇒ dropped;
  queued with live deadline ⇒ requeued (not-dispatched); admitted
  with live lease ⇒ active; admitted with expired lease ⇒ uncertain
  (slot held until explicitly settled). Never interpret lease expiry
  as proof an upstream request stopped.
- If any live reservation is restored, the fail-closed recovery gate
  is raised: idempotent replays and valid-owner releases still
  succeed while gated. A ledger/snapshot with no live state restores
  without the gate.
- Operator path (`go_capacity_authority.py`: `set_drain`,
  `publish_snapshot_policy` (prepare → compare-and-swap activate →
  revision + fingerprint verification), `reconcile`; `Reconcile` also
  transfers ownership of confirmed reservations to the reconciling
  worker). `GetHealth` exposes `recovery_pending` for readiness
  gating, plus installed policy revision and fingerprint.
- Authority split (engine-authoritative): the **authority epoch**
  (fencing, `RecoverAuthority`), the **policy revision** (queue
  shaping, `PublishPolicy` / `PreparePolicy` / `ActivatePolicy`),
  and the **runtime generation** (Python configuration) are three
  distinct identifiers — never equated. Acquires stamp the policy
  revision; a stale pinned revision fails typed
  (`publication_mismatch`) instead of executing under an unverified
  newer policy. Pre-split snapshots adopt the legacy epoch as the
  policy revision.

## 7. Live-test evidence

Real `concurrencyd` on a private socket, real `GoCapacityAuthority`
(no mocks, no provider traffic — capacity plane only).
`test_go_authority_live.py` (11 tests): single admit/release, queued
promote/release, delayed grant beyond the IPC timeout, coordinator
go-acquire branch, grant→execute→stream→settle ordering, bounded-HTTP
single-grant path, bounded-HTTP queued promote + cancel, retry under
the same authority with adopted grant-request identity (no manual
holder seeding), cross-process release denied, restart recovery
gated, operator drain + publish.

Companion suites (same live-sidecar pattern, separate files):

- `test_go_bounded_handoff.py` — the authority-neutral bounded-HTTP
  handoff through a genuine `GatewayHandler`: one Go grant, one
  dispatch, zero remaining active; failed-handoff grant settlement;
  broken-stream settlement. No manual hook invocation.
- `test_go_retry_reconnect_end_to_end.py` — a refused pre-dispatch
  attempt released `failed`, retry acquires a second Go grant under
  identical provider/account/credential scopes, zero Python retry
  slots, downstream 200, pools drain. (A generic *dispatched* 429 is
  deliberately not replayed: 429 evidence is UNKNOWN and lifecycle
  v2 terminates UNKNOWN as UNCERTAIN — a past P0 amplification
  incident. The retryable case is proven-not-executed transport
  failure.)
- `test_go_fairness_soak.py` — provider-A saturation does not starve
  B; concurrent acquire replay of one immutable attempt yields one
  grant; drain to zero.
- `test_go_sse_settlement.py` — broken stream settles `uncertain`
  exactly once; completed stream settles `succeeded`; pre-first-byte
  disconnect settles `cancelled`; no orphans.
- `test_go_observe_ticket.py` (scripted transport) — 27 terminal
  cases: exact-ticket queued/granted/cancelled/expired/unknown,
  promotion-race release (never executable), unknown never cleaned.
- `test_go_policy_publication.py` (scripted transport) — snapshot
  shape, prepare-reject installs nothing, stale activate consumes
  nothing, clean publish verifies revision + fingerprint, validated
  stale acquire fails typed, single bootstrap refresh.
- `test_go_liability_compensation.py` (scripted transport) —
  overload refused before any RPC; losing-grant settle failure
  retained as bounded observable liability.
- `server_ownership_dup_test.go`, `ledger_test.go`,
  `ledger_restart_test.go`, `policy_transaction_test.go` — Go side:
  duplicate-registration owner compare, write-ahead ledger,
  kill-restart no-over-admission, atomic policy install.
- `test_go_sidecar_qualification.py` — the ISOLATED sidecar gate
  (Stage 3, no live traffic), against the built binary on private
  paths: the daemon refuses an unset identity configuration BEFORE it
  binds a socket; an established authority refuses to start over a
  lost ledger (while a first install starts); a second writer on the
  same state directory is refused; the socket is owner-only unless a
  socket group is configured (and a group that cannot traverse the
  socket's directory is refused). A SIGKILL with a permit held: the
  permit survives, the recovery gate is raised, new grants are refused
  until the worker claims and the operator reconciles, the recovered
  permit is still releasable by its owner, and the capacity is not
  over-admitted. The liability journal against the REAL authority: a
  liability is discharged when the authority proves the permit is
  gone, and a liability recorded before a restart is PRESERVED (the
  new authority lifetime cannot answer for it).

## 8. Open items

- **GO-DISC-04 — ACCEPTED RISK (dispositioned 2026-11-15)**: after a
  generation bump Go fences stale per-request generations
  (`STALE_GENERATION`); Python has no per-request generation fencing
  and would admit. The divergence is DELIBERATELY PRESERVED and
  remains visible: it is the only `xfail` in
  `test_concurrency_shadow.py` and it shows up as one `mismatched`
  class in the shadow parity tally.
  Boundary: in shadow mode the mirror is diagnostics-only, so the
  divergence cannot change an admission; in `go` mode Go's fence wins
  and the behaviour is FAIL-CLOSED, so the divergence cannot
  over-admit in the authoritative mode. The divergence therefore
  cannot reach a served request, and closing it would require a
  per-request generation fence in the Python admission path — a
  change to the Python layer, which the milestone's non-goals
  exclude. A later disposition needs that layer change, not a
  mirror change.
- **The mirror's policy-revision mapping (landed)**: the shadow mirror
  OWNS the wire's `policy_generation`. The authority fences a
  request whose `policy_generation` is not the revision it has
  PUBLISHED (`concurrency/engine.go`: the request's policy generation
  is compared with the engine's published `policyRevision`). The
  mirror used to put the authority EPOCH in that field, which was
  correct only while the epoch and the revision moved together. They
  do not: `PublishPolicy` advances the revision ALONE, and
  `RecoverAuthority` advances the epoch ALONE.
  Three counters, three lifecycles, never substituted for one
  another:
  - the AUTHORITY EPOCH fences the authority and its reservations
    (`RecoverAuthority`, `UpdateGeneration`);
  - the POLICY REVISION is what the authority has published and
    fences every request against it (`PreparePolicy`/`ActivatePolicy`
    advance it, `PublishPolicy` advances it alone);
  - the RUNTIME GENERATION belongs to the gateway's runtime
    publication and is OPAQUE to the authority — the engine never
    compares it (`concurrency/protocol.go`: an opaque correlation
    tag).
  The mirror learns the published revision from the authority
  (`GetCapacity`), sends exactly that revision, and never derives one
  from the epoch. When the revision cannot be learned, or when the
  authority has moved on to another revision, the mirror reports an
  EXPLICIT incomparable state (`policy_revision_unknown` /
  `policy_skew`) instead of a match, a mismatch, or a silently
  abandoned comparison; the parity summary counts those states
  separately from verdict mismatches. A caller may PIN a revision
  (`policy_revision=`) for a deliberate probe — a stale pin reaches
  the authority's fence and is never healed — which is how the
  GO-DISC-04 divergence stays observable. Evidence:
  `test_concurrency_mirror_policy_revision.py` (8 tests against a
  real sidecar) and `test_concurrency_shadow.py`.
- **The mirror's runtime-generation tag (landed)**: the runtime
  generation belongs to the GATEWAY's runtime publication, so the
  gateway owns the number and REPORTS it. The publication seam
  (`gateway/runtime/publication.py` — the one boundary that startup,
  reload and the control path all pass through) reports the generation
  it just published, and the mirror carries it on the wire as the
  opaque correlation tag it always was. The tag used to be carried as
  0 ("unknown") because nothing reported it, which made it useless
  for the correlation it exists for. The three counters stay distinct:
  the mirror still sends the PUBLISHED POLICY REVISION in
  `policy_generation`, the authority epoch still fences the authority
  and its reservations, and the runtime generation still gates nothing
  — the authority never compares it (`concurrency/protocol.go`,
  `concurrency/engine.go`: an opaque correlation tag, preserved
  verbatim across an authority recovery). A publication that FAILS
  does not move the tag: the report happens where the publication has
  succeeded. Evidence:
  `test_concurrency_shadow.py::test_the_gateway_reports_its_runtime_generation_to_the_mirror`.
- **Composition-carried policy revision**: acquires stamp the last
  snapshot-seen revision; a pinned request the authority has moved
  past fails typed (`publication_mismatch`) — validated-or-fail,
  with a single bootstrap refresh for clients that never learned a
  revision.
- **Streaming lease renewal (landed)**: the lease supervisor is started
  for an EXECUTABLE Go reservation and is owned by the request's
  admission holder, so it is stopped at terminal settlement. The
  coordinator's Go RETRY path attaches the new ticket's owning
  authority and starts a supervisor for it too: a long-running retried
  stream cannot outlive its Go lease. The supervisor's in-flight guard
  means "no renewal is running"; a renewal that outlives the bounded
  wait leaves the lease's health UNKNOWN on the holder, which is
  retained rather than discarded. Evidence:
  `test_go_lease_supervision.py`, `test_go_lease_supervisor_sync.py`.
- **Operation-journal bound (landed)**: the in-memory op journal is
  bounded by `maxOpRecords + maxOpSettlementReserve`, and the bound
  actually holds. The FIRST required terminal settlement of a LIVE
  reservation is a real liability and is always journalable; a
  REDUNDANT terminal operation against already-terminal state admits
  no new liability, so it never consumes journal capacity (the
  reservation/tombstone record is its authority). Redundancy is
  decided from the PRE-operation state, because the first release of a
  live reservation flips the terminal flag. Replay of an existing op
  ID still converges on its recorded outcome. Evidence:
  `concurrency/opid_growth_test.go` and
  `concurrency/opid_saturation_test.go`.
- **WAL replay bound (landed)**: `RecoverFromLedger` bounds the TOTAL
  reconstructed op index, not only the retained live evidence. A
  ledger holding more than the ceiling of RECENT terminal operation
  records is refused with an explicit recovery error rather than
  silently rebuilding an oversized index. Evidence:
  `concurrency/opid_replay_recent_test.go`.
- **Writer-lock lifetime (landed)**: the exclusive writer lock is held
  by a PROCESS-LIFETIME owner that RETAINS the open file handle.
  `os.File` installs a finalizer that closes the descriptor when the
  object is collected, so a lock handle that is only a local variable
  releases the flock during garbage collection -- while the daemon is
  still running and still able to append to the ledger -- and a second
  daemon could then open the same ledger for writing. The handle is
  closed explicitly during shutdown, after the authority has stopped
  writing. Evidence: `concurrency/cmd/concurrencyd/durable_test.go`
  (`TestDurableWriterLockSurvivesGarbageCollection`).
- **Control socket access policy (landed)**: the socket is 0600 by
  default (owner only). With `--socket-group` it becomes 0660
  owner:group, so an authorized NON-ROOT service identity can REACH
  the authority; the group grants ACCESS only and never an operator
  role, which stays with the explicit `--worker-uids` /
  `--operator-uids` peer authorization. The daemon runs under its own
  service account, never as root. Evidence:
  `concurrency/server_socket_group_test.go` and
  `test_concurrencyd_service_unit.py`.
- **First-frame bound (landed)**: an UNCLASSIFIED connection (one that
  has not yet sent a frame, so its op is unknown) may hold a
  connection slot only until `FirstFrameTimeout` (5s by default). A
  client that opens a connection and never speaks therefore cannot
  hold a RESERVED slot for the whole read timeout, so the control
  reserve stays reachable. Evidence:
  `concurrency/server_progress_test.go`
  (`TestControlCallsProgressUnderIdleClientSaturation`).
- **Durable production startup (landed)**: `concurrencyd --durable`
  requires `--ledger-path` and `--state-dir`. The state directory
  holds the WAL, a durable initialization marker, and an EXCLUSIVE
  writer lock held for the process lifetime. First installation is
  distinguished from LOSS of previously initialized state: an
  established authority whose ledger is missing or empty REFUSES to
  start rather than minting a fresh authority over lost history. The
  state directory must be private and owned by the daemon's UID, and
  symlinked state or ledger paths are refused. Evidence:
  `concurrency/cmd/concurrencyd/durable_test.go` and the supervised
  unit `ops/systemd/locus-concurrencyd.service`.
- **Two-phase recovery ownership transfer (landed)**: under separate
  service identities the operator and the gateway worker are DIFFERENT
  processes, so a single `Reconcile` call binds the reservation to the
  operator's connection and the worker can never settle it. The
  transfer is now two phase: the WORKER calls `ClaimRecovery`, proving
  its identity by its own connection (never by a PID in a request
  body), and the OPERATOR calls `Reconcile` naming that claim. The
  reservation is bound to the CLAIMED worker, and only the
  reservations that worker claimed may be transferred to it. A claim is
  consumed exactly once. Evidence:
  `concurrency/server_recovery_transfer_test.go` (a forked child
  process is the distinct peer).
- **Control-slot eligibility per request (landed)**: a connection that
  classified itself as CONTROL on its first frame must not keep a
  reserved slot for an ordinary long wait afterwards, or an authorized
  client could park a `WaitGrant` in a reserved slot and starve the
  operations that FREE capacity. Control-slot eligibility is therefore
  re-evaluated on EVERY request: an ordinary request in the reserved
  region gives the slot back (and is refused when the ordinary region
  is full). Evidence:
  `concurrency/server_progress_test.go`
  (`TestControlSlotCannotBeReusedByALongWait`).
- **Worker-ownership index reclamation (landed)**: the ownership index
  is reclaimed, but only LATE. A binding is marked terminal when its
  selector settles and is dropped only once it has been terminal for
  longer than the op replay window. Within that window a duplicate
  release by the SAME worker must still be idempotent success, not a
  PEER_DENIED refusal, so the binding must still be present. A LIVE
  binding is never reclaimed: a permit that may still be held keeps
  its owner. Evidence: `concurrency/server_ownership_reclaim_test.go`.
- **Control-plane connection reserve (landed)**: the connection pool
  reserves slots for control-plane traffic. A `WaitGrant` may hold its
  connection for up to `maxWaitGrantHold`; if waiters could take every
  slot, the operations that FREE capacity (`Release`,
  `CancelPending`, `RenewLease`) and the operator controls could not
  get a connection, and the authority would deadlock on exactly the
  cleanup it needs. The op is not known until a connection's first
  frame is read, so an unclassified connection enters the reserved
  region and is DEMOTED (returning its slot) when it proves to be
  ordinary. The total number of served connections never exceeds
  `MaxConns`. Evidence: `concurrency/server_progress_test.go`.
- **Lost-response op IDs**: stable operation IDs with server-side
  replay dedupe (landed): every state-changing RPC carries one stable
  op ID (`AcquireWithOp`, `ReleaseWithOp`, `CancelPendingWithOp`,
  `WaitGrantWithOp`, `Prepare/ActivatePolicyWithOp`, `ObserveOp`);
  replay returns the recorded verdict verbatim, fingerprint mismatch
  and unknown op IDs fail closed, reconcile maps
  granted/settled/not-committed/unknown to retain-drop-refresh-claim-
  nothing. Evidence: `concurrency/opid_replay_test.go` (16 tests) and
  `test_go_opid_replay.py` (19 tests, scripted transport); `go test
  -race` green; release ack is now exact (`settled is not True`
  rejects absent/`None`/`False`/0/`"true"`). Independent rerun:
  70 passed (opid + live + reconnect + 429 + handoff + disconnect +
  policy + liability + operator-live) plus 133 passed 1 xfailed
  (fairness/SSE/observe/acquire/capacity/shadow/races/cancel/
  dashboard/operator).
- **Terminal attempt replay (P0-D)**: settled/cancelled/expired
  attempts carry an explicit terminal mark; replay returns a
  non-executable duplicate rejection instead of a fresh admission,
  including after WAL replay (`TestOpIdemTerminalSurvivesWALReplay`).
- **Harness close discipline (T-02)**: live retry tests drain the
  client socket to EOF before closing (server answers `Connection:
  close`); closing with unread bytes outstanding sends RST, which the
  relay correctly observes as a mid-relay disconnect. Reconnect proof
  stable across 8 consecutive runs.
- **Queue wait/poll split (P0-G)**: a wait-deadline expiry now
  reports the ticket still queued (`GrantPending` + position) — only
  the ticket's own admission deadline, explicit cancel, or
  revocation terminates an entry. The client caps every per-hold
  wait deadline at the hold end (the server refuses waits past its
  30s single-hold cap), which fixes queued production requests with
  true deadlines past the cap being rejected instead of waiting.
  Lost-hold reconcile uses `ObserveTicket`, never `ObserveAttempt`;
  both coordinator dead `"granted"` cancel branches are removed and
  unreconciled cancels surface as `go_cancel_state`. Evidence: engine
  `TestWaitGrantTimeoutLeavesTicketLive`, scripted
  `test_wait_hold_loss_reconciles_via_observe_ticket`,
  `test_wait_hold_loss_still_queued_reissues_fresh_hold`,
  `test_wait_hold_deadline_capped_at_hold_end`, live
  `test_live_queue_true_deadline_multi_hold_promotes` (45s true
  deadline promotes in the second hold) and
  `test_live_poll_expiry_ticket_stays_queued`.
- **Stale op-ID replay is state-aware (P0-01)**: `AcquireWithOp`
  and `WaitGrantWithOp` replay branches now resolve against current
  authority state (mirroring `ObserveOp`'s granted-recheck) instead
  of returning the recorded result blindly. A released, fenced,
  cancelled, expired, or tombstone-evicted attempt replays as a
  terminal duplicate; a live reservation or ticket replays the
  original; a promoted ticket replays the verified live grant; a
  recorded rejection replays verbatim. No replay mints capacity or
  returns an executable permit for settled capacity. Evidence: engine
  `TestOpAcquireReplayAfterReleaseIsTerminal`,
  `TestOpAcquireReplayAfterQueueCancelIsTerminal`,
  `TestOpAcquireReplayAfterPromoteVerifiesGrant`,
  `TestOpWaitReplayAfterReleaseIsTerminal` (all race-clean) plus
  scripted `test_stale_acquire_replay_returns_terminal_duplicate`
  pinning the client path (terminal duplicate, no new mint).
- **Immutable capacity binding across retries (P0-02)**:
  `CapacityBinding` (frozen, in `capacity_authority.py`) pins the
  physical destination — provider, account, environment, executable
  model, target, endpoint, credential scope, client, workload, and
  generation — from the initial validated request; the holder pins it
  at attach (first wins) and every retry is built from it via
  `retry_request()`, changing only attempt identity, priority, and
  deadline. The `route_model` alias fallback is gone; missing or
  mismatched bindings refuse fail-closed. Evidence: new
  `test_capacity_binding.py` (5 tests: identical retry, alias-proof,
  missing/mismatch refusal, matches-roundtrip), updated
  `test_go_mode_reacquire_retry` (alias fixture + binding asserts),
  and the live reconnect test now comparing all 10 identity
  dimensions across both attempts. New Go tests registered in
  `ops/test_impact.py` groups (coordinator/publication/
  operator_control).
- **Release acknowledgement echo (P0-L remainder)**: release
  responses now echo `reservation_id` and `authority_instance_id`
  (server + live acquire carry the instance); the client requires
  the reservation echo exactly and records instance rotations
  instead of rejecting legitimate post-restart settlements (the
  strict first cut broke `test_live_sidecar_restart_recovery_gated`
  — corrected). Evidence: wrong/absent-reservation and rotation
  regressions in `test_go_opid_replay.py`, all fakes model the echo.
- **Go execution handoff fail-closed (P0-M)**: a Go ticket without
  a ready grant hook (missing methods, discovery fault) or any
  mode/ticket divergence is terminal — the grant settles `failed`
  and the request rejects 503 without dispatch. An unexpected
  (non-typed) hook exception settles the same way instead of
  propagating with the reservation held. Evidence: new
  `test_go_handoff_failclosed.py` (2 live bounded-handler tests:
  nulled hook, raising hook; both 503 + failed settle + zero
  sends).
- **Retry execution-slot reacquisition (P0-B)**: every Go retry now
  takes the local execution slot through the shared grant handoff
  (`AdmissionHolder.acquire_execution_for_retry`, wired into
  `authorize_retry`'s Go branch) before dispatch. A failed handoff
  settles the fresh grant (cancelled/failed) and abandons without
  dispatch; disconnect maps to cancelled. Evidence: holder unit
  tests (success/missing-hook/hook-failure/cancelled/non-go),
  go-mode budget test asserting exactly one handoff call, the live
  reconnect test asserting the production hook fires twice, and a
  3-request concurrent soak asserting dispatch never exceeds the
  2-worker execution pool (all in `test_go_handoff_failclosed.py`).
  Incidental finding while soaking: the sidecar's per-provider
  retry budget (floor 3) legitimately refuses a 4th simultaneous
  retry — the soak uses 3 requests to respect that isolation.
