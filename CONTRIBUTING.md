# Contributing to Locus

Short version. The binding engineering contract is `AGENTS.md`
(product-wide) and `gateway/AGENTS.md` (request path). Read both before
changing code.

## Before you start

- Trace the actual entry point and state owner for the path you will
  change. Do not create a second state owner or duplicate a provider,
  admission, retry, or stream policy.
- Preserve unrelated changes in the working tree. Do not overwrite
  another contributor's work.

## Workflow

1. Reproduce the defect with a focused test, or write the regression
   case for the behavior you are changing.
2. Make the smallest root-cause change in the owning module.
3. Run focused tests, then the affected impact group:
   `python3 ops/test_impact.py --list`, then
   `python3 ops/test_impact.py <group> --check` before running it.
4. Run the full suite for shared runtime, routing, admission,
   credentials, streaming, or packaging changes:
   `PYTHONDONTWRITEBYTECODE=1 python3 -m pytest -q -p no:cacheprovider`
5. Keep documentation accurate: every gateway setting must be in the
   README configuration table (`python3 ops/verify_documentation.py`).
6. Update the owning contract (`AGENTS.md` / `gateway/AGENTS.md`) only
   when code changes alter an invariant or workflow.

## Rules that do not bend

- Never print, log, or commit credentials. Use managed credential
  loading and opaque fingerprints.
- New configuration uses the `LOCUS_*` prefix only.
- Keep prompt and response contents out of operational telemetry.
- Do not restart a shared gateway, edit its systemd configuration, or
  send live provider traffic without explicit maintainer approval.
- Do not commit, push, tag, or release without maintainer approval.

## Licensing

No `LICENSE` file ships with this repository yet, so no open-source
license is granted by this checkout. By contributing, you agree that
the maintainer may include your contribution in Locus; confirm
licensing terms with the maintainer before contributing code you need
to keep under other terms.
