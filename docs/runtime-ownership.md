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
