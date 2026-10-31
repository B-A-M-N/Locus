# Locus release candidate: 2026-10-31

This is an isolated, reproducibly built candidate from the dirty source tree
at base commit `c73cb967129b05d0a012c1a17cef6d2acebae02d`. It has not been
installed into or activated on the production service.

## Frozen artifacts

| Artifact | SHA-256 |
|---|---|
| `source.tar.gz` | `1714dfa9c1ef4c03ea9f76211ffd25a047bc4543997a839b77e35cbac6f622fb` |
| `locus_gateway-1.0.0-py3-none-any.whl` | `bb4c07efc3af78b84a5c517cd5cf1e114dbb4b5248eb5a2349afc37e6c6b568b` |
| `runaway_guard-0.1.0-py3-none-any.whl` | `18feece8ca760c673c2b4b3338cec583853dbb1e5ddc93851784608365e6225e` |
| `capacity-summary.json` | `8294d23da44c9dcf8774c39a70eafe9befae61ad72cb669256f15516832c9c79` |

The gateway wheel was built twice from independent extractions of the frozen
source archive. Both builds were byte-identical. The guard wheel was likewise
built twice from clean commit
`ee3969adc03e1ad3fae7c13876873615e42a7844`; both builds were byte-identical.
The source archive excludes Git internals, local credentials/configuration,
virtual environments, generated artifacts, release-candidate metadata,
`ops/DEPLOYMENT_LOCK.md`, and the separate live-log root-cause report; the base
Git commit and all build artifact hashes are recorded here.

## Verification

- Full source suite: 1,812 passed, 1 skipped, 179 subtests passed.
- Repository verification runner: 11/11 checks passed.
- Installed-wheel loopback smoke: 9/9 checks passed. Imports came from the
  isolated virtual environment's `site-packages`.
- Installed `locus` CLI startup on an ephemeral loopback port: health 200,
  startup receipt matched release ID `locus-rc-20261031-1714dfa9`, the receipt
  reported source identity `22fb6637f2a54c5ed559f57c42cdacc2a8ba4b7b18b0f8ae3081f04707d82302`
  and limits 256 global / 64 client / 32 initial model / 128 model ceiling,
  and SIGINT shutdown exited cleanly.
- Loopback concurrency burst at 32, 64, 128, and 256 simultaneous callers:
  all requests completed with valid terminal SSE, zero client failures, and
  zero gateway rejections. At 256 callers the measured shared reservation peak
  was 113, p95 admission wait was 2.80 s, and p95 completion was 9.12 s. This
  is a single mock-upstream burst, not a sustained production capacity claim.

## Meta 504 finding

Recent host logs show three distinct Meta failure classes: upstream HTTP 200
followed by gateway 504 `GATEWAY_PRECOMMIT_FAILED`; upstream status 0 with
`UPSTREAM_OUTCOME_UNCERTAIN`; and 25 second `GATEWAY_QUEUE_TIMEOUT` 503s. The
precommit examples had near-zero queue wait and no terminal event. Recent
transport-uncertain examples had no response headers after about 30 seconds;
the current log omits the exact timeout phase. Queue failures waited 25 seconds
with active counts of 1–2 and queue depths 2–3, so the blocked scoped limit is
not yet identified. The 256 burst benchmark does not establish that increasing
the cap alone fixes these failures.
The candidate recognizes a validated `response.created` start as sufficient
to commit the stream while continuing to validate the eventual terminal
outcome; the regression is covered by
`test_precommit_failclosed.py::PrecommitFailClosedTests.test_valid_responses_start_releases_before_long_silent_generation`.
The privacy-safe production record includes only event-type counts, not the
`response.created` payload's response ID or status, so it cannot prove whether
the recorded start met the candidate's structural validator. The fix covers
validated starts; it does not turn arbitrary metadata or reasoning events into
downstream progress.

The [root-cause report](../../audit/META-PRECOMMIT-504-2026-10-31.md) records
the host evidence and exact code path. The live service logs report source identity
`83fa2065f066e5c3d0a9e048c8203eee82904a7acbcb1ae100d32a031d5b8b8c`, while the
candidate source reports `22fb6637f2a54c5ed559f57c42cdacc2a8ba4b7b18b0f8ae3081f04707d82302`.
The candidate fix is therefore not active in the running process. No service
restart or live configuration change was made.

## Deployment state

The live deployment remains the rollback point and was not modified. Before a
cutover, review the operator-managed environment, install these exact wheels in
an isolated environment, verify the startup receipt and health endpoints, and
prepare rollback to the preserved live service configuration and source
identity. Do not deploy directly from the mutable checkout.
