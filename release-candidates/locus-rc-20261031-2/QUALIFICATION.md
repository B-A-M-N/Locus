# Locus release candidate: 2026-10-31, revision 2

This candidate was built from the dirty source tree at base commit
`c73cb967129b05d0a012c1a17cef6d2acebae02d`. It is local and has not been
activated on production.

## Frozen artifacts

| Artifact | SHA-256 |
|---|---|
| `source.tar.gz` | `9c034bf638f12ab8669154523230b9e720666f11556c8532f9c9ccdce579f098` |
| `locus_gateway-1.0.0-py3-none-any.whl` | `67d811cc409da5ea00cb2fc597bf3661d6f79d380b78d43dbfd15e552cee567d` |
| `runaway_guard-0.1.0-py3-none-any.whl` | `18feece8ca760c673c2b4b3338cec583853dbb1e5ddc93851784608365e6225e` |
| `capacity-summary.json` | `c53be9e75172ae2288a0bda45dbb58d8e8c6e60b4202959dd90df13a394f6466` |

The source archive was generated twice with the same deterministic settings and
matched byte-for-byte. Two gateway wheel builds from separate extractions of
that archive matched; two builds of the pinned guard dependency also matched.
The source archive excludes Git metadata, virtual environments, build output,
release metadata, `.env`, local JSONL logs, `ops/DEPLOYMENT_LOCK.md`, and the
separate host-log report. In particular, `fi-gateway-log.jsonl` remains local
and ignored; no production log content is packaged.

## Verification

- Full source suite: **1,820 passed, 1 skipped, 179 subtests passed**.
- Repository verification runner: **11/11 checks passed**.
- Installed-wheel loopback smoke: **9/9 passed** from isolated
  `site-packages`, using only local fixtures.
- Installed `locus` CLI on an ephemeral loopback port: health returned 200;
  the authenticated status response reported release ID
  `locus-rc-20261031-9c034bf6`, code identity
  `2ea8a4aebc184d1bd484911c4cd7e86572b2ea11a2db57e36c13a1ce7958ac73`, limits
  256 global / 64 per client / 64 per credential / 32 initial per model / 128
  model ceiling; SIGINT shutdown exited cleanly.

## Capacity evidence and limits

The benchmark uses the actual bounded listener and composed runtime with three
loopback mocks. It does not contact FI staging or real providers.

- A 256-client mixed-provider burst at 128 workers completed with all 256
  responses at HTTP 200, no queue rejection, and clean shutdown. Per-provider
  completion p95 was 5.75–5.79 seconds; peak sampled RSS was about 57 MB.
- A controlled 128-client worker comparison used the same 10 ms mock delay
  and limits. The 512-worker run completed in 3.27 seconds with provider p95
  3.10–3.22 seconds. The 128-worker run completed in 3.09 seconds with p95
  2.87–3.04 seconds. This is a modest improvement, not proof that either
  setting is optimal.
- A five-minute soak at 128 concurrent clients completed 7,168 requests, all
  HTTP 200. It observed 166 of 168 requested downstream cancellations and
  shut down with zero active reservations, queued requests, or remaining
  workers. Per-wave completion p95 had a median near 5.0 seconds and reached
  about 9.3 seconds late in the run; sampled RSS peaked near 203 MB.

The 256 value is a hard admission ceiling, not a demonstrated throughput
target. High-concurrency latency worsens in these local tests. The per-provider
limits are independently configurable through `LOCUS_PROVIDER_LIMITS`; the
loopback results do not select safe limits for FI staging or production. The
128-worker listener uses a bounded listen backlog to absorb short bursts
without unbounded request threads or immediate resets.

## 504 findings and deployment state

The production log sample showed gateway precommit 504s after upstream HTTP
200, upstream-outcome-uncertain 504s without response headers, and admission
queue 503s. The candidate validates Responses start events before committing,
preserves scoped admission refusal reasons, caps managed credentials across
rotations, and records content-free transport timeout diagnostics. Unknown
transport phases remain `unknown`; no connect-versus-header phase is guessed.
See [the host-log root-cause report](../../audit/META-PRECOMMIT-504-2026-10-31.md).

The inspected production process still runs the old source identity. No
production restart, deployment, live config change, or FI staging request was
performed. This candidate has not been qualified against real-provider
latency or capacity; treat provider-specific caps as operator policy pending
staging evidence.
