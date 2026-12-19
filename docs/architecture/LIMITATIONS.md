# Limitations

Implementation limitations are distinct from external service failures
(a provider outage is not a Locus bug; the items below are).

From the README ([Limitations](../README.md#limitations),
[Demonstrated vs experimental](../README.md#demonstrated-vs-experimental)):

- Machine-wide only: coordinates clients on one machine.
- Retry ownership is local: clients should disable redundant retry
  loops; the gateway bounds its own retries and reports normalized upstream
  status/category for errors without relaying provider diagnostic bodies.
- Batch budget enforcement requires fail-closed durable accounting:
  a positive `LOCUS_BATCH_BUDGET_USD` is accepted only when
  `LOCUS_BUDGET_MODE=enforce`, `LOCUS_ACCOUNTING_MODE=durable` (with
  `LOCUS_LEDGER_PATH`), `LOCUS_PRICES_PATH` (pointing to a valid price
  file), and single-process `LOCUS_PROCESS_COUNT=1` are configured;
  otherwise configuration validation fails closed. Native provider batch
  delegation fails closed where the provider does not declare native batch
  support, and native batch provider behavior is synthetically qualified
  via loopback tests and remains unqualified for live-provider execution.
- Connection reuse is opt-in and disabled by default.
- Telemetry retention is a host log-rotation policy; there is no
  built-in retention pruner.
- Cooperative identity mode weakens the security model and is
  loopback-only by startup refusal; legacy credential passthrough
  cannot verify provider-account ownership.
- Value-based redaction does not identify secrets shorter than 8 characters
  in successful upstream content. Upstream error bodies are withheld and
  unclassified error text is reduced to a category; a client secret containing
  a comma cannot be configured.
- No `LICENSE` file ships yet (see README, Licensing).
- Hosted CI runs the repository's own declared impact groups
  (`.github/workflows/ci.yml`); the candidate and endurance qualification
  is a separate release gate
  (`.github/workflows/release-qualification.yml`). The full-suite CI job
  is advisory while the load-sensitive failures recorded in
  `TASK-LEDGER.md` remain open. Local verification is the commands in
  [TESTING.md](TESTING.md).

See [TROUBLESHOOTING.md](TROUBLESHOOTING.md) for remedies.
