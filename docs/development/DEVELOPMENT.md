# Development

Binding contract: `../AGENTS.md` and, inside `gateway/`,
`../gateway/AGENTS.md`. This page is the practical workflow.

## Setup

See [GETTING_STARTED.md](../operator/GETTING_STARTED.md). Keep the repository
`.venv` as an **editable development installation** for fast local iteration:

```bash
cd ~/Locus
source .venv/bin/activate
python -m pip install -e '.[dev]'
```

### Development vs. Production Boundaries

Editable installation and immutable production releases coexist without conflict:

| Entry point | Target | State / Socket |
| --- | --- | --- |
| `locus` (`/usr/local/bin/locus`) | Installed immutable production (`/usr/local/share/locus/applications/`) | `/var/lib/locus-*`, `/run/locus-operator/control.sock` |
| `locus-dev` (from editable `.venv`) | Isolated local development checkout | `~/.local/state/locus-dev` (`LOCUS_DEV_STATE_DIR`), port `18869` (`LOCUS_DEV_PORT`) |

- `locus-dev` explicitly disables production descriptor auto-discovery and
  refuses to target `/run/locus-operator`, `/var/lib/locus`,
  `/usr/local/share/locus`, or `/etc/locus`.
- Do not install the production system launcher into `.venv` as a substitute
  for `/usr/local/bin/locus`.
- Remember that editable mode makes edited Python files immediately importable
  on next process start; it does not reload modules inside an already running
  process.
- Operator group membership (`locus-operators`) is independent of editable
  Python installation. After one-time provisioning, log out of your desktop
  session and log back in once so all new terminals inherit `locus-operators`
  permanently (a new terminal window opened from an older desktop session can
  inherit stale group credentials). No recurring `newgrp`, `sg`, or `sudo` is
  needed for ordinary `locus` usage.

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
