# locus-concurrency — Go upstream-reservation authority (Stage A)

Stdlib-only Go module. Owns **upstream reservations only**: atomic
concurrency slots, retry-attempt budgets, bounded per-provider queues,
leases, generation fencing, drain semantics. No auth, routing, providers,
lifecycle, or accounting — the Python gateway keeps those.

Layout: `protocol.go` (typed IDs, validation), `frames.go`
(length-prefixed JSON framing), `engine.go` (atomic admission authority),
`recovery_snapshot.go` (snapshot schema, locked export, eager ticket-index
restoration, restart adoption, and worker reconciliation), `recovery_replay.go`
(locked ledger-record application and operation-journal reconstruction),
`recovery.go` (ledger replay orchestration and WAL commit ordering),
`ledger_store.go`
(append-only ledger file, checksummed framing, fsync, and close under its leaf
mutex; it never calls back into `Engine`),
`engine_capacity.go` (hierarchical capacity checks and locked counter
transitions on the same `Engine` owner),
`engine_views.go` (locked capacity, health, authority/policy metadata, and stable-operation outcome
projections; operation observation rechecks live reservation/ticket state
without mutating the journal),
`engine_idempotency.go` (attempt-tuple fingerprints and reservation/ticket
bindings plus keyed Acquire replay under the same `Engine.mu`; no lock or WAL
ownership),
`engine_preview.go` (read-only admission vote under the existing engine lock;
no reservation, ticket, expiry, or WAL mutation),
`engine_reservations.go` (reservation settlement, lease renewal, and
observation under the same lock and WAL owner),
`engine_authority.go` (drain controls and epoch/policy fencing under the
same engine lock and WAL owner),
`engine_acquire_commit.go` (durable grant and enqueue commits after votes in
`Engine`, preserving WAL-before-mutation),
`engine_queue.go` (queue lifecycle, deadline expiry, and terminal-ticket
retention under the existing engine lock),
`engine_queue_policy.go` (read-only queue-bound and live-partition votes shared
by `Acquire` and `PreviewAcquire`; no lock, expiry mutation, or WAL ownership),
`engine_attempt_index.go` (one live queue ticket per bound physical attempt;
uses the existing engine lock and owns no queue lifecycle, admission vote, or
WAL write),
`engine_policy_image.go` (immutable capacity-policy snapshots, config mapping,
canonical fingerprinting, and pure validation; no installed-policy or WAL
ownership),
`engine_policy.go` (prepare/activate/publish policy transactions under the
existing engine lock and WAL owner),
`server.go` (worker/operator Unix-socket front end and lifecycle:
frame limits; shutdown closes both listeners), `server_ownership.go`
(kernel `SO_PEERCRED`, worker/operator identity, ownership and recovery),
`server_socket.go` (shared bind, permission, stale-path, and inode-safe
cleanup), `cmd/concurrencyd` (standalone binary).

Qualify: `go vet ./...`, `go test -race -count=1 .`,
fuzz `go test -fuzz FuzzDecodeFrame -fuzztime 60s .`,
bench `go test -run XXX -bench .`.
Full contract: `ops/GO_CONCURRENCY_AUTHORITY.md`.
