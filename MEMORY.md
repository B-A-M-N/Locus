# FI-gateway-release — durable notes

- Product name: Locus. Keep `FI_GW_*` env compat, paths, service identity.
- Deploy lock: `ops/DEPLOYMENT_LOCK.md` — never restart prod, never bypass
  pre-commit hook (`--no-verify` forbidden). One deployment owner.
- Prod runs Python 3.10.12; shell has uv. Free-threaded venvs live
  in-project: `.venv-314t` (3.14.6t), `.venv-315t` (3.15.0b2t), both
  gitignored. Locks: `requirements-py314t.lock`, `requirements-py315t.lock`.
  `cryptography==49.0.0` + `keyring==25.7.0` keep GIL off after import.
  runaway_guard NOT qualified for no-GIL — excluded from t-locks.
- Test cmd: `python -m pytest -q --ignore=test_fi_gateway_integration.py
  -p no:cacheprovider`; no-GIL: `./.venv-315t/bin/python -X gil=0 -m pytest ...`
-_counters are ints: `assertEqual(counter, N)` never `assertEqual(counter, "N")`.
- Redaction: `token` substring rule hides `*_tokens` counts; `prompt_text`
  is dropped; `credential_id` fingerprint exempt.
- Capacity keys in admission use `\x1f` separator; inbound `:`/`|`/`/`
  stripped from segments. Qualified triples: provider+account+model,
  provider+account+principal.
- Parallel SSE/redact probe (`/tmp/locus_parallel_probe.py`): 8 threads wall
  1.76s (gil=1) vs 0.24s (gil=0) — hot path genuinely parallelizes.
- No-GIL full sweep 2026-10-31 (3.15t, `-X gil=0`, 8m18s): 1624 passed,
  3 failed. Triage: all 3 were settle-after-delivery test races (log
  receipt written after downstream delivery; immediate-read assertions).
  Fixed with the poll-loop convention in `test_gateway_runtime_observability.py`,
  `test_precommit_failclosed.py`, and `test_gateway_muse_compatibility.py`
  (the 3rd needed `import time` too). Root-caused via /tmp probes: the
  receipt is never lost — an 8s poll observes what the immediate read
  misses; log_degraded stays False. Isolated patch:
  `/tmp/locus-nogil-racefixes.patch` (3 test files only, no prod code).
- Review gate: block is runtime-enforced, not repo-enforced
  (`core.hooksPath=/home/bamn/.githooks` holds identity guards only, and
  identity is canonical). Nothing in the repo restores jev-latest quota;
  creating a fake config would be gate bypass — forbidden.
- 4th race fix 2026-10-31: same test flaked differently under 2x concurrent
  full-suite load (`_active_count == 1` — ticket release also settles after
  delivery). Added settle poll (8s) to `test_precommit_failclosed.py`;
  3/3 green no-GIL after. Convention: poll-with-deadline distinguishes real
  leaks (never drains → hard fail) from slowness. Also note: do not run
  multiple full sweeps concurrently on this box and then blame the tests —
  the flake appeared only under concurrent matrix + sweep load.
- Post-freeze refactor (not before release): DeliverySession extraction in
  `gateway/runtime/http.py` + full-window scan removal in streaming hot path.
  Scoped 2026-10-31: `scan_precommit_window(bytes(held_bytes))` at http.py
  ~1836/~2527/~2649 is already conditional on newly-observed frames
  (`frames_now > precommit_scanned_frames`); remaining step is passing only
  new-frame deltas instead of the whole window. Do not start while http.py /
  coordinator.py / admission.py carry concurrent staged+unstaged edits.
