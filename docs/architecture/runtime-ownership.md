# Runtime state ownership map

This map records the current stateful request and runtime owners. It is an
implementation guide: ownership changes should update the table and retain
the listed tests for the affected boundary.

| Resource | Created or acquired by | Mutated by | Released or closed by | Published by |
| --- | --- | --- | --- | --- |
| Runtime generation | `generation_build.build_generation()` | Immutable after construction | `discard_generation()` for rejected candidates; retained while requests hold it | `Runtime.install_generation()` swaps the runtime reference and manager snapshot, then serializes health activation and route-set sync before returning that exact published generation |
| Request plan | `CoordinatorPreparationMixin.resolve_plan()` and `bind_executable_target()` | Not mutated; binding returns a replacement plan | Request scope ends after coordinator settlement | Passed down the request pipeline; it is not global state |
| Logical lifecycle and physical attempts | `execute_logical_request()` creates `LogicalRequest`; `coordinator_attempt_preparation.prepare_next_attempt()` creates and authorizes each `PhysicalAttempt` | `coordinator_attempt_execution.run_prepared_attempt()` owns dispatch, delivery, attempt recording, and failure classification; the lifecycle loop owns retry authorization and transitions | Terminal lifecycle decision; no separate close operation | Lifecycle owns outcome transitions; `http_attempt_record.record_delivery_attempt()` owns sanitized HTTP attempt records |
| Request resources and credential lease | `RequestResources`; `CoordinatorCredentialsMixin` registers acquired leases | Resource owner tracks registrations; lease manager tracks lease counts | `settle_delegation()` closes the request scope | Not published |
| Admission ticket | Admission controller; attached to `AdmissionHolder` | Admission controller owns counters; holder tracks the current ticket; retry coordinator releases and reacquires | `settle_delegation()` releases the current ticket and closes its logical ticket | Not published |
| Budget reservation | `CoordinatorAccountingMixin` after request preflight | Accounting service reconciles each attempt and records dispatch evidence | `coordinator_terminal.settle_terminal_execution()` makes one terminal settlement; request-scope cleanup is idempotent | Accounting service owns durable ledger effects |
| Attempt delivery session | `HTTPAttemptSession` creates one request-scoped state holder and callback set | Observer records attempt evidence; precommit controller classifies/releases held bytes; wire writer performs all attempt response writes; `http_attempt_record` owns sanitized attempt records; `http_stream_diagnostics` owns final stream snapshots; the session's wire state records commitment | HTTP delivery settles precommit and stream state before the request scope closes | Not published |
| HTTP execution preparation | `http_execution_preparation.prepare_http_execution()` resolves request shape, bound credential identity, timeout/retry inputs, and budget preflight | Preparation is immutable after return; budget service owns reservation state | A budget denial returns before delivery-session construction; admitted reservations settle through coordinator terminal settlement | Plan generation is pinned at request acceptance |
| Proxy request preparation | `proxy_request.prepare_proxy_request()` reads/normalizes body and binds the executable target after authorization | Returned `PreparedProxyRequest` is immutable | Body rejection returns before admission; admitted request is owned by proxy execution | Bound plan carries the selected target |
| Post-admission proxy resources | `proxy_execution.execute_admitted_proxy_request()` acquires request resources and credential lease after a ticket is attached | Request scope tracks credential lease and selected secret; HTTP execution owns delivery state | `settle_delegation()` releases ticket, closes scope, and completes request log on every path | Not published |
| Hierarchical shared admission | `admission_shared_policy` snapshots config and evaluates policy; `admission_shared_reservation.acquire_hierarchy()` owns ordered counter acquisition and rollback | Shared budget counters are mutated only by reservation/release helpers | Failed acquisition rolls back only counters actually taken; successful ticket is released by its owner | Shared budget is process-owned |
| Request log entry | HTTP handler creates it after authorization and route binding | HTTP observer, delivery, accounting, and log finalization update it | `_complete_request_log()` appends once; handler log owner flushes/closes the process log | Request log sink |
| Credential health registry | Process registry factory | Attempt recorder records provider-confirmed health; dispatch checks eligibility | Registry lifetime is process-owned | Runtime generation activation adopts candidate exclusions |
| Route-disable registry | Process route-state owner | Control plane changes route state; dispatch checks it before every attempt | Process lifetime; removed environments are synchronized on publication | Runtime installation synchronizes known environments |

## Authority plane

The capacity authority is a second implementation of the same contract as
the in-process admission controller, not a second gateway. Its state
owners are listed here so that the two planes are read together.

| Resource | Created or acquired by | Mutated by | Released or closed by | Published by |
| --- | --- | --- | --- | --- |
| Capacity authority seam | `gateway/runtime/capacity_authority.py` defines the `CapacityAuthority` interface; the runtime composition chooses the implementation | The implementation, never the caller | Rebound with the generation it belongs to | The runtime generation carries the bound authority |
| Worker authority client | `gateway/runtime/go_capacity_client.py` opens the worker-role connection to the sidecar | The client, one request per call | Closed with the generation's shutdown (`gateway/runtime/lifecycle_shutdown.py`) | Not published; the client reports to the request path |
| Operator authority client | `gateway/runtime/go_operator_client.py` performs the authority's own mutations (drain, policy publication, recovery reconcile); the operator identity only (`gateway/runtime/operator_broker.py` submits; the broker calls) | The operator process, under the operator account | Closed with the operator session | Published as capacity policy, by the operator identity alone |
| Authority wire transport | `gateway/runtime/go_capacity_transport.py` owns the socket path, the timeout, the length-prefixed JSON framing, the stable-op-ID slot and the read-only views (observe an op, capacity, health) | The transport, one envelope at a time | With the client that holds it | Never; it carries no policy of its own |
| Unresolved liability registry | `gateway/runtime/go_liability_state.py` owns the retained liability records, their bound and their identity | The store, through its contract; the client asks it to stash, count, snapshot, hand off, restore and release | Records settle with the attempt, or are handed to recovery ownership | Reported as retained or uncertain liabilities |
| Authority client registry | `gateway/runtime/capacity_registry.py` keeps one client per (role, domain) for the process | The registry, under its own lock | Process lifetime | Process-local; deliberately not a shared store |
| Operator target overrides | `persist_operator_overrides()` / `load_operator_overrides()` in `gateway/runtime/capacity_overrides.py` | The operator plane, under the runtime publication lock | Expired entries are pruned on publication and swept at TTL | Applied to every sidecar policy publication |
| Liability journal | `gateway/runtime/go_liability_journal.py` | The worker half records dispatched liabilities; the operator half authorizes the rebind | Records settle with the attempt, or are transferred to recovery | Reported as retained or uncertain liabilities |
| Wire protocol manifest | `concurrency/protocol_manifest.json` (checked in) | Never at run time; both implementations are asserted against it | Not applicable | `concurrency/protocol_manifest_test.go` and `verify/check_protocol_conformance.py` assert it |
| Wire protocol names (Python) | `gateway/runtime/go_protocol.py` | Never at run time; the constants mirror the manifest | Not applicable | Asserted against the manifest by `verify/check_protocol_conformance.py` |
| Capacity wire vocabularies (release outcomes, already-settled rejections) | `gateway/runtime/go_protocol.py` owns them; `gateway/runtime/capacity_authority.py` re-exports the shared "gone" set for the batch package | Never at run time; the sets are read, never written | Not applicable | Asserted against the manifest by `verify/check_protocol_conformance.py`, which also refuses a second declaration of either vocabulary |
| Operator administrator account | `gateway/control/admin_accounts.py` | The account store writes the verifier and appends audit events | The account file and its lock are closed per operation; the record persists until the operator changes it | Read by the dashboard login and the `locus admin` commands |
| Shadow mirror decisions | `gateway/runtime/concurrency_mirror.py` sends a decision to the sidecar and compares verdicts | The mirror, per request | Per request; the mirror gates nothing | Reported as agreement or disagreement only |

`gateway/runtime/go_capacity_authority.py` is a re-export shim over those
owners: it names no state of its own, so an existing import keeps working
while every symbol has exactly one definition.

Two rules hold across the plane:

- The worker role and the operator role are different identities. The
  serving process never holds operator authority, so a policy publication
  is a constrained request to the broker, never a direct call. The two
  roles are also different CLIENTS: the worker client exposes no drain,
  no policy publication and no recovery reconcile, so no code path can
  reach an operator operation by accident. The split runs both ways: the
  operator client holds no admission handle and exposes no admission
  operation (no acquire, release, renew, cancel or wait), so it cannot
  mint or settle server-side capacity. The two clients share the WIRE
  (`gateway/runtime/go_capacity_transport.py`), not the protocol.
- The liability records have ONE owner
  (`gateway/runtime/go_liability_state.py`). The client holds a store and
  speaks to it; the durable journal asks the client's PUBLIC contract to
  restore or release a record, and asks the registry's PUBLIC lookup for
  the client that owns a socket domain. No module reaches into another
  module's private attributes, and the plane's modules do not import
  each other in a cycle (asserted by
  `verify/check_authority_state_owners.py` and
  `test_go_capacity_plane_boundaries.py`).
- The client is INJECTED, not looked up. The composition creates the
  worker and operator clients once and the runtime carries them; the
  control plane, the coordinator and the recovery path receive the
  client they must use. `gateway/runtime/capacity_registry.py` remains
  the only place a client is created, and it is a cache, not a
  locator.
- The request path names the `CapacityAuthority` seam, never a transport
  or a socket. A wire-level failure degrades to the in-process path or
  refuses the request; it never invents a decision.

## Ordering rules

- Route and credential eligibility are rechecked immediately before each
  physical dispatch.
- `prepare_next_attempt()` finishes cancellation/deadline and mutable eligibility
  checks before `run_prepared_attempt()` records dispatch; the dispatch marker
  remains immediately adjacent to provider invocation.
- The request generation pin includes adapter terminal policy and guard-bridge
  configuration. A concurrent publication cannot change the stream terminal
  vocabulary or no-progress budget for an already accepted request.
- `run_prepared_attempt()` delivers and records provider truth before returning
  a retry decision to the logical coordinator loop.
- Dispatch evidence is recorded against the reservation that authorizes that
  attempt. A retry cannot reuse an earlier attempt's reservation marker.
- `record_attempt_outcome()` remains the attempt accounting and lifecycle
  authority. `authorize_retry()` remains the retry transition authority.
- The logical finalizer claims settlement before invoking accounting, so
  re-entry cannot settle the same reservation twice.
- Timing evidence uses monotonic request-local boundaries. Proxy entry starts
  at `_proxy`; the pre-admission marker is immediately before the admission
  call; the post-admission interval ends after `adapter.build_request()` and
  before `adapter.send()`. Transport connection setup, request write, and
  response-header wait are recorded separately. First upstream byte and first
  qualifying answer/tool output are measured from attempt start. The current
  downstream-commit marker is the HTTP response-header commit; it does not
  measure first answer-body delivery. These intervals overlap by design and
  must not be summed as independent cost buckets. The output-to-commit delta
  is absent if headers committed before qualifying output, since that ordering
  is not a zero-length output-to-commit delay.
- Downstream commitment is read from the wire state. An uncertain commitment
  blocks replay; the coordinator never infers commitment from upstream status.
- A handler instance can serve sequential keep-alive requests. Request route,
  target, identity, generation shadows, and logical IDs are cleared or
  restored at each `handle_one_request()` boundary.
- Generation installs serialize post-swap health activation and route-set
  synchronization; an earlier install cannot publish route state after a
  later install.
- A required post-swap publication effect failure leaves the newly installed
  generation in place, latches dispatch unready, rejects new request planning
  with 503, and makes readiness return 503. A later complete generation
  publication must repair the effects before dispatch resumes. This is
  fail-closed recovery, not rollback of the already installed generation.
- The Muse origin-root catalog has its own handler mixin and uses the regular
  coordinator for authorization and route binding.

Runtime health activation and route-set synchronization run after the
generation swap. Failures are recorded in `Runtime.publication_failure`, raised
as `RuntimePublicationError`, surfaced by readiness, and block new dispatch
until a later complete publication succeeds. These are required runtime
effects, not optional telemetry.
