# Examples

Worked examples live in [docs/USAGE.md](../docs/USAGE.md) so there is
one copy of each command. The control-plane examples there
(`locus status`, `curl http://127.0.0.1:18769/v1/models`) were
verified against a local start without a provider key; the live
completion example requires a configured upstream and is marked as
such. This directory is intentionally kept as an index only — runnable
fixtures belong in `benchmarks/` (synthetic) and `test_*.py`
(loopback integration tests), not here.
