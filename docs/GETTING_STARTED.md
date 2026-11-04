# Getting started

Clean-checkout setup and a first successful run. The canonical command
reference is the README ([Quick start](../README.md#quick-start),
[Configuration](../README.md#configuration)); this page adds the
clean-checkout detail.

## 1. Clone and install

```bash
git clone <this-repository> locus && cd locus
python3 -m venv ~/.local/share/locus/venv
~/.local/share/locus/venv/bin/python -m pip install .
export PATH="$HOME/.local/share/locus/venv/bin:$PATH"
```

The core has no third-party dependencies (`pyproject.toml`:
`dependencies = []`). Optional extras: `.[credentials]`, `.[toml]`,
`.[dev]`. See [README, Reproducible packaging](../README.md#reproducible-packaging).

## 2. Verify the install (no provider needed)

```bash
locus help          # lists start/status/dashboard/pause/resume/stop/route/admin
python3 -c "import locus_gateway; print('import ok')"
python3 ops/check_packaging_manifest.py   # expect: PACKAGING_MANIFEST: PASS
python3 ops/verify_documentation.py       # expect: UNDOCUMENTED GATEWAY SETTINGS: none
```

## 3. Start, observe, stop

```bash
locus start        # foreground; Ctrl+C stops it. Use --port 18770 to override.
locus status       # in another terminal: gateway and route readiness
locus dashboard    # opens http://127.0.0.1:18800
locus stop
```

`locus start` without a provider key still serves the control plane and
status; live completions require an upstream (`LOCUS_UPSTREAM`,
`LOCUS_API_KEY` — see [CONFIGURATION.md](CONFIGURATION.md)). To start a
service that accepts no requests until you have checked startup evidence:

```bash
LOCUS_START_PAUSED=1 locus start
locus status       # readiness should be false / draining
locus resume       # authenticated operator resume clears admission
```

## 4. Configure

Copy `.env.example` to a local `.env` (gitignored) and fill in only what
you need; unset variables use their documented defaults. Never commit
`.env`. The full variable table is in the README
([Configuration](../README.md#configuration)).

## 5. Run the tests

```bash
PYTHONDONTWRITEBYTECODE=1 python3 -m pytest -q -p no:cacheprovider
```

Full methodology: [TESTING.md](TESTING.md).
