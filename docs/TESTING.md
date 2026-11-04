# Testing and verification

## Suites

```bash
# Full suite
PYTHONDONTWRITEBYTECODE=1 python3 -m pytest -q -p no:cacheprovider

# Risk-based focused groups (manifest is a selector, not evidence)
python3 ops/test_impact.py --list
python3 ops/test_impact.py <group> --check    # confirm listed files exist
python3 ops/test_impact.py <group>            # see docs/DEVELOPMENT.md
```

Groups include `coordinator`, `admission`, `security`, `routing`,
`accounting`, `http_delivery`, `precommit`, `publication`,
`dashboard_telemetry`, `imports`, `packaging`, `qualification`,
`operator_control`, `acceptance`, and `full`.

## Qualification

```bash
python3 ops/qualify.py --profile fast
python3 ops/qualify.py --profile affected --changed-files <files>
python3 ops/qualify.py --profile candidate --no-reuse
python3 ops/qualify.py --profile endurance \
  --endurance-check mixed-provider-soak \
  --endurance-check cancellation \
  --endurance-check resource-leak --no-reuse
python3 ops/probe_isolated_readiness.py --release-root ~/.local/share/locus/releases/<release-id>
```

Evidence is content-addressed under `.qualification/` (gitignored) and
frozen to the exact candidate commit. See README,
[Running tests](../README.md#running-tests), and
[Reproducible packaging](../README.md#reproducible-packaging).

## Consistency checks

```bash
python3 ops/verify_documentation.py        # gateway settings vs. README
python3 ops/check_packaging_manifest.py    # shipped packages/assets
python3 ops/smoke_installed.py             # installed-import isolation
```

## Evidence classes — read a pass correctly

- Unit/integration tests with loopback fixtures prove the tested
  boundary, not a live provider.
- Synthetic benchmarks (`benchmarks/benchmark_*.py`) prove transport
  and admission behavior, not real provider latency.
- `benchmarks/compare_fi_latency.py` is live: it consumes inference
  quota. Run only for an explicitly authorized, bounded canary.
- Staging and production behavior is unqualified unless actually
  exercised; label it as such.

## Acceptance checks

`verify/run_all.py` runs the standalone acceptance checks that pin
security, authorization, retry, and destination invariants
independently of the pytest suite.
