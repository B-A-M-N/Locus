# Meta 504 root cause — 2026-10-31

## Evidence source

The host sample came from the local production request log at
`/home/bamn/.fi-gateway/gateway-requests.jsonl`. It was read for diagnosis;
the log is ignored by Git and excluded from candidate source archives. The
load tests in this qualification used loopback mocks. No FI staging telemetry
or real upstream requests were used.

## What the production log establishes

The sampled failures contain three gateway outcomes: precommit 504s with
upstream HTTP 200, `UPSTREAM_OUTCOME_UNCERTAIN` 504s with upstream status 0,
and `GATEWAY_QUEUE_TIMEOUT` 503s. A later sample at 06:35:25Z contained 9, 4,
and 3 of those classes respectively. Two uncertain transport failures lasted
about 30.5 seconds without response headers. A separate 5.65 second uncertain
record was explicitly marked `client_disconnected`; it does not prove the
client received a 504.

The log does not establish which timeout phase fired for the no-header
failures. Its active and queue values are request-setup snapshots from an
environment-local controller, not measurements at timeout, so low values do
not rule out later shared-budget contention. The old admission path also
replaced scoped refusal details with generic `admission_timeout`; those queue
records do not identify the blocked capacity dimension. No conclusion that
global capacity was or was not responsible follows from those counters.

## Candidate corrections

- The validated Responses start predicate requires `type=response.created`,
  a response ID, and `status=in_progress`. A structurally valid start commits
  the stream while terminal validation and delivery accounting continue.
  Regression: `test_precommit_failclosed.py::PrecommitFailClosedTests.test_valid_responses_start_releases_before_long_silent_generation`.
- Admission now preserves scoped timeout reasons, including provider and
  managed-credential capacity. One credential's reservations are shared by
  its logical ID across rotations; the secret and lease are acquired only
  after admission and the exact selected version is revalidated.
- Production urllib transport failures now record only allowlisted
  `phase`, `category`, and `reused` values. The ordinary urllib path cannot
  distinguish connect/TLS from response-header timeout, so that phase remains
  `unknown` rather than being guessed. Outcome-unknown dispatches still do
  not replay.
- The inbound listener now uses a bounded socket backlog and waits briefly
  for a bounded worker slot rather than immediately resetting accepted burst
  connections. The measured default worker pool is 128 with a 256 hard
  admission ceiling.

These changes are covered by the full local suite, installed-wheel smoke, and
loopback mixed-provider qualification. They have not been activated on the
production process. The live service remains on the old source identity and
no restart or live configuration change was performed. The benchmark does
not establish FI staging or real provider latency/capacity.

If the errors recur after a controlled candidate activation, correlate the
privacy-safe timeout category/phase and scoped admission reason. For precommit
failures, record only whether the response ID was present and the enumerated
status; never log the event payload.
