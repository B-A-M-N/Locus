# Locus Documentation Index

Canonical documentation for Locus is organized by document class so current
specifications and operator runbooks stay distinct from historical audits and
superseded plans.

## Current Architecture (`docs/architecture/`)
- [ARCHITECTURE.md](architecture/ARCHITECTURE.md) — System architecture and boundaries
- [runtime-ownership.md](architecture/runtime-ownership.md) — Runtime state ownership map
- [admission-backpressure.md](architecture/admission-backpressure.md) — Hierarchical admission and backpressure
- [credential-cache-affinity.md](architecture/credential-cache-affinity.md) — Credential selection and cache affinity
- [integration-interface.md](architecture/integration-interface.md) — External integration contract
- [LIMITATIONS.md](architecture/LIMITATIONS.md) — Explicit operational limitations

## Operator Runbooks (`docs/operator/`)
- [GETTING_STARTED.md](operator/GETTING_STARTED.md) — Quick start
- [CONFIGURATION.md](operator/CONFIGURATION.md) — Configuration reference
- [USAGE.md](operator/USAGE.md) — Day-to-day CLI and gateway usage
- [UPGRADE.md](operator/UPGRADE.md) — Current system-service deployment and upgrade workflow
- [TROUBLESHOOTING.md](operator/TROUBLESHOOTING.md) — Diagnostics and recovery

## Development & Qualification (`docs/development/`)
- [DEVELOPMENT.md](development/DEVELOPMENT.md) — Development setup and conventions
- [TESTING.md](development/TESTING.md) — Test suites, impact groups, and qualification profiles
- [adversarial-closure-gate.md](development/adversarial-closure-gate.md) — Adversarial closure discipline

## Design Decisions (`docs/decisions/`)
- [locus-naming.md](decisions/locus-naming.md) — Canonical naming and compatibility aliases

## Historical Audits (`docs/audits/`)
Point-in-time audit reports and findings preserved unmodified for traceability:
- `AUDIT_2026-11-02.md`, `CHAOS_ASSESSMENT.md`, `CORRECTNESS_REMEDIATION_REPORT.md`,
  `FINAL_CORRECTNESS_AUDIT.md`, `META-PRECOMMIT-504-2026-10-31.md`,
  `SYSTEMIC_EFFICACY_AUDIT_2026-11-02.md`, `SYSTEMS-AUDIT-2026-10-30.md`,
  `WP-F-FINDINGS.md`

## Archive (`docs/archive/`)
Historical ledgers, handoffs, clause index, migration maps, and point-in-time qualification snapshots:
- `DECOMPOSITION-PROGRESS.md`, `IDEAL_README.md`, `MEMORY.md`,
  `OBJECTIVE-CLAUSE-INDEX.md`, `TASK-LEDGER.md`, `conv-LEDGER.md`, `handoff.md`,
  `loc-r22-test-migration-map.json`, `loc-r22-doc-migration-map.json`,
  and historical qualification reports.
