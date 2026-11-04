# Documentation index

Current documentation, grouped by purpose. The README configuration table
is the canonical reference for `LOCUS_*` settings and defaults; documents
below link to it rather than copying it.

## Start here

- [Getting started](GETTING_STARTED.md) — clean-checkout setup, first run, first status check
- [Architecture](ARCHITECTURE.md) — components, ownership boundaries, and request flow
- [Configuration](CONFIGURATION.md) — where settings live, precedence, and how to verify a value
- [Usage](USAGE.md) — operator CLI, API dialects, dashboard, and worked examples
- [Development](DEVELOPMENT.md) — local workflow, impact groups, debugging
- [Testing](TESTING.md) — suites, qualification profiles, and evidence classes
- [Limitations](LIMITATIONS.md) — known constraints and unsupported scenarios
- [Troubleshooting](TROUBLESHOOTING.md) — common failures and remedies

## Current reference (in docs/)

- [Runtime ownership](runtime-ownership.md) — which module owns each runtime concern
- [Integration interface](integration-interface.md) — client-facing HTTP surface
- [Admission backpressure](admission-backpressure.md) — queueing and backpressure behavior
- [Locus naming](locus-naming.md) — naming conventions (Locus vs. legacy FI names)

## Qualification and historical evidence

These record what was measured or decided at a point in time. They are
preserved as evidence, not maintained as current documentation:

- [Production convergence report](production-convergence-report.md) — release status and activation boundary
- [Stabilization qualification](stabilization-qualification.md)
- [Real-provider qualification plan](real-provider-qualification-plan.md)
- [Adversarial closure gate](adversarial-closure-gate.md)
- [WP-C config identity qualification](wp_c_config_identity_qualification.md)
- [Ideal README (design intent)](IDEAL_README.md) — aspirational design text, not a claim about the current implementation

Historical material also lives outside `docs/` and is intentionally not
moved (qualification and acceptance tooling references it by path):

- Repository-root ledgers and audits (`TASK-LEDGER.md`, `conv-LEDGER.md`,
  `OBJECTIVE-CLAUSE-INDEX.md`, `DECOMPOSITION-PROGRESS.md`,
  `FINAL_CORRECTNESS_AUDIT.md`, `SYSTEMIC_EFFICACY_AUDIT_2026-11-02.md`,
  `AUDIT_2026-11-02.md`, `WP-F-FINDINGS.md`, `handoff.md`, `MEMORY.md`)
- `audit/` — dated audit reports
- `release-candidates/` — staged release candidates with their qualification records and wheels
- `ARCHIVE/` — the archived monolithic gateway, retained for reference only
- `benchmarks/results/` — recorded synthetic benchmark output

## Contracts

- `../AGENTS.md` — product-wide engineering rules (binding)
- `../gateway/AGENTS.md` — request-path, lifecycle, and evidence boundaries (binding within `gateway/`)
- `../gateway/security/AGENTS.md` and `../gateway/router/AGENTS.md` — subtree contracts
