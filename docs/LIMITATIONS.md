# Limitations

Implementation limitations are distinct from external service failures
(a provider outage is not a Locus bug; the items below are).

From the README ([Limitations](../README.md#limitations),
[Demonstrated vs experimental](../README.md#demonstrated-vs-experimental)):

- Machine-wide only: coordinates clients on one machine.
- Retry ownership is local: clients should disable redundant retry
  loops; the gateway bounds its own retries and reports final upstream
  errors unchanged.
- Batch budget enforcement does not exist: positive
  `LOCUS_BATCH_BUDGET_USD` is rejected rather than advertised as
  enforced. Native provider batch delegation fails closed where the
  provider does not declare native batch support.
- Connection reuse is opt-in and disabled by default.
- Telemetry retention is a host log-rotation policy; there is no
  built-in retention pruner.
- Cooperative identity mode weakens the security model and is
  loopback-only by startup refusal; legacy credential passthrough
  cannot verify provider-account ownership.
- Secrets shorter than 8 characters are not redacted from upstream
  responses; a client secret containing a comma cannot be configured.
- No `LICENSE` file ships yet (see README, Licensing) and there is no
  hosted CI configuration in this repository; verification is the
  local commands in [TESTING.md](TESTING.md).

See [TROUBLESHOOTING.md](TROUBLESHOOTING.md) for remedies.
