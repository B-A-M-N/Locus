# Development

Binding contract: `../AGENTS.md` and, inside `gateway/`,
`../gateway/AGENTS.md`. This page is the practical workflow.

## Setup

See [GETTING_STARTED.md](GETTING_STARTED.md). For tests, install the
`dev` extra (`pip install '.[dev]'`) or use a checkout with pytest
available.

## Change workflow

1. Read the owning contract and trace the actual entry point and state
   owner for the path being changed.
2. Reproduce the defect with a focused test.
3. Make the smallest root-cause change in the owning module; do not
   create a second state owner or duplicate a provider, admission,
   retry, or stream policy.
4. Run focused tests, then the affected impact group
   (`python3 ops/test_impact.py --list`, then
   `python3 ops/test_impact.py <group> --check` before running it).
5. Inspect the final diff; preserve unrelated changes. Do not commit,
   push, tag, or release without maintainer approval.

## Debugging

- `locus status` and the dashboard show admission, route, and
  accounting state without exposing prompts or secrets.
- Request evidence is content-free by design: timings, counts, typed
  outcomes, and approved provider identifiers only
  (`gateway/observability/`).
- `python3 ops/verify_documentation.py` reports configuration drift
  between code and README.
- `python3 ops/check_packaging_manifest.py` verifies the shipped
  package and asset list.

## What not to do

- Do not move `test_*.py` files or `gateway/` packages casually: the
  packaging contract (`pyproject.toml`), `ops/test_impact.py`, and the
  qualification harness select them by path.
- Do not put credentials in test output, logs, or commits; use managed
  credential loading and opaque fingerprints.
- Do not add batching delays to interactive streams, and do not change
  deployed connection-reuse settings without the qualification in
  `AGENTS.md`.
