# Troubleshooting

Actual failure modes and remedies. For behavior contracts, see the
README sections linked below.

## Gateway will not start

- Port already in use: `locus start --port 18770`, or stop the other
  process. Check with `locus status` in another terminal.
- Non-loopback bind refused: Locus binds `127.0.0.1` by default
  (`LOCUS_BIND`). A non-loopback bind is refused at startup, including
  for cooperative identity mode.
- Startup fails on generation validation: a rejected config candidate
  never alters the active generation. Fix the candidate (usually a
  route, provider binding, or shared-credential policy error) and
  reload; check `locus status` for the reported reason.

## Requests return errors

- 429: admission is protecting upstream capacity. Wait for the
  `Retry-After` / cooldown window; per-model vs. account-wide scope is
  in the README ([What it does](../README.md#what-it-does)).
- 503 with `Retry-After` after a large-request failure: the gateway is
  refusing an identical retry instead of consuming upstream capacity.
  The cooldown grows to five minutes and clears after a success.
- Model not found / routing error: the model is not in your route
  configuration. Check `LOCUS_ENVIRONMENT_PROVIDERS` (every configured
  environment must be mapped when it is non-empty) and the model
  registry (README, Model registry, aliases and routing).
- Authentication failures throttled as 429: repeated bad credentials
  are counted per environment in `authenticated` mode. Use the
  configured client credential; see README, Client identity.

## Streams end incomplete or UNCERTAIN

A missing terminal event is never reported as success. If execution is
ambiguous, Locus records UNCERTAIN instead of replaying. Diagnose with
request evidence in `locus status` / the dashboard (timings, typed
outcomes, no prompt content), not by retrying blindly — an ambiguous
upstream operation must not be retried.

## Dashboard shows stale or PENDING data

Telemetry is reported current only when the index has actually caught
up; PENDING/UNCERTAIN labels are honest states, not bugs. Check that
the gateway is running (`locus status`), that the gateway log source
matches, and that SSE vs. polling freshness is reported separately
(README, Operations dashboard).

## Tests or packaging

- `python3 ops/verify_documentation.py` reports a gateway setting the
  README does not mention: document it in the README table (canonical)
  or remove the dead reader.
- `python3 ops/check_packaging_manifest.py` fails: a new `gateway/`
  subpackage must be added deliberately to the explicit package list
  in `pyproject.toml`.
- Import failures on a bare install: the core is stdlib-only; third
  party imports are lazy and belong to optional extras
  (README, Reproducible packaging).
