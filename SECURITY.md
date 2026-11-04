# Security reporting

Locus is a loopback control plane that brokers provider credentials.
Read this before reporting or disclosing anything.

## What Locus protects

- Caller authentication and per-client permissions/quotas
  (`gateway/security/`, README, Client identity, permissions and quotas).
- Provider/account credential isolation: one secret per configured
  identity unless explicitly allowed by shared-credential policy.
- Content-free telemetry: prompts, responses, and secrets never appear
  in logs, request evidence, or dashboard responses.
- Fail-closed authorization, bounded retries, and cancellation
  propagation; ambiguous upstream work is UNCERTAIN, never replayed.

## Reporting a vulnerability

Report suspected vulnerabilities privately to the maintainer through
this repository's private reporting channel. Do not open a public
issue, and never include in any report:

- Real provider keys, client secrets, or `.env` contents
- Prompt or response content from a live deployment
- Unredacted log excerpts that could contain secrets

Include, where safe: affected version/commit, configuration category
(not values), reproduction steps against a local or loopback fixture,
and observed vs. expected behavior.

## Do not

- Probe a live deployment you do not own, or send live provider
  traffic, without explicit authorization.
- Attempt to bypass admission, authentication, or credential
  isolation on a shared gateway.
- Publish exploit details before the maintainer has had a reasonable
  window to respond.

## Known security tradeoffs (documented, not vulnerabilities)

See README, Limitations: cooperative identity mode and legacy
credential passthrough weaken the security model by explicit
operator choice, and are loopback-constrained. Short secrets are not
redacted from upstream responses. If you believe any of these is
exploitable beyond its documented scope, report it as above.
