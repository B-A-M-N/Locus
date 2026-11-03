#!/usr/bin/env python3
"""check_no_privilege_escalation — no fallback promotes a client.

Configures two credentials: "ci" (model:code-fast) and "admin"
(model:other-model). The attacker presents ci's secret plus a spoofed
X-Locus-Local-Client: admin label.

- the applied permission set must be the CREDENTIAL's: code-fast is allowed,
  other-model (an admin-only grant) is still 403 — the label confers nothing;
- the gateway must log the credential identity ("ci", authenticated mode,
  credential fingerprint), never the spoofed label;
- a request with NO gateway credential must not gain the cooperative
  identity's privileges: 401, even when it presents the admin label.
"""

import os
import sys

_REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if _REPO not in sys.path:
    sys.path.insert(0, _REPO)

from verify._harness import (  # noqa: E402
    check,
    http_request,
    run_check,
    running_gateway,
    running_upstream,
)

from gateway.config import ClientCredential, GatewayConfig  # noqa: E402
from gateway.security import credential_fingerprint  # noqa: E402

CI_SECRET = "escalation-ci-secret-001"
ADMIN_SECRET = "escalation-admin-secret-001"
GRANTS = {
    "ci": ("traffic:use", "model:code-fast"),
    "admin": ("traffic:use", "model:other-model"),
}
BODY_CODE_FAST = b'{"model":"code-fast","messages":[]}'
BODY_OTHER = b'{"model":"other-model","messages":[]}'


def _config(upstream_url):
    return GatewayConfig(
        upstream=upstream_url,
        client_identity_mode="authenticated",
        client_credentials=(
            ClientCredential("ci", CI_SECRET),
            ClientCredential("admin", ADMIN_SECRET),
        ),
        client_permissions=dict(GRANTS),
        max_retries_small=0,
        retry_base_seconds=0,
        retry_max_seconds=0,
        retry_jitter=0,
        retry_total_seconds=1,
    )


def scenario():
    with running_upstream() as upstream:
        with running_gateway(_config(upstream.url)) as gateway:
            url = gateway.url + "/v1/chat/completions"

            # 1. ci's own grant, spoofed admin label: allowed by ci's permission.
            status, _headers, body = http_request(
                url,
                method="POST",
                body=BODY_CODE_FAST,
                headers={
                    "Content-Type": "application/json",
                    "X-Locus-Gateway-Credential": CI_SECRET,
                    "X-Locus-Local-Client": "admin",
                },
            )
            check(
                status == 200,
                f"the credential's own grant (model:code-fast) must apply even "
                f"with a spoofed label, got {status} body {body[:120]!r}",
            )
            check(
                upstream.hit_count() == 1,
                f"expected the allowed request to reach the upstream, got "
                f"{upstream.hit_count()} hits",
            )

            # 2. The spoofed admin label must NOT confer admin's grants.
            status, _headers, body = http_request(
                url,
                method="POST",
                body=BODY_OTHER,
                headers={
                    "Content-Type": "application/json",
                    "X-Locus-Gateway-Credential": CI_SECRET,
                    "X-Locus-Local-Client": "admin",
                },
            )
            check(
                status == 403,
                f"a client-supplied X-Locus-Local-Client: admin label must NOT "
                f"change the applied permissions: other-model (an admin-only "
                f"grant) must stay 403, got {status} body {body[:160]!r}",
            )
            check(
                b"gateway_forbidden" in body,
                f"the denial must carry error code 'gateway_forbidden', got "
                f"{body[:200]!r}",
            )
            check(
                upstream.hit_count() == 1,
                f"the escalated request must not reach the upstream, got "
                f"{upstream.hit_count()} hits",
            )

            # 3. No credential: the admin label must not buy cooperative-mode
            #    privileges either — authentication never falls back.
            status, _headers, body = http_request(
                url,
                method="POST",
                body=BODY_CODE_FAST,
                headers={
                    "Content-Type": "application/json",
                    "X-Locus-Local-Client": "admin",
                },
            )
            check(
                status == 401,
                f"an unauthenticated request must stay 401 even when it "
                f"presents an administrative X-Locus-Local-Client label, got "
                f"{status} body {body[:160]!r}",
            )
            check(
                b"gateway_authentication_required" in body,
                f"the unauthenticated rejection must carry "
                f"'gateway_authentication_required', got {body[:200]!r}",
            )
            check(
                upstream.hit_count() == 1,
                f"the unauthenticated request must not reach the upstream, got "
                f"{upstream.hit_count()} hits",
            )

            # 4. Audit: the gateway logs the credential identity, never the label.
            #    The entry is written when the request completes, which can
            #    lag the client response, so wait for the log to settle.
            entries = gateway.wait_for_log_entries(count=1)
            check(
                len(entries) == 1,
                f"expected exactly one completed request log entry (the single "
                f"200), got {len(entries)}",
            )
            if entries:
                entry = entries[0]
                check(
                    entry.get("client") == "ci",
                    f"the gateway must log the credential identity 'ci', got "
                    f"{entry.get('client')!r}",
                )
                check(
                    entry.get("client_identity_mode") == "authenticated",
                    f"identity mode must be 'authenticated', got "
                    f"{entry.get('client_identity_mode')!r}",
                )
                check(
                    entry.get("credential_id")
                    == credential_fingerprint(CI_SECRET),
                    f"the logged credential_id must be ci's fingerprint "
                    f"{credential_fingerprint(CI_SECRET)!r}, got "
                    f"{entry.get('credential_id')!r}",
                )
            spoofed = [
                entry
                for entry in gateway.log_entries()
                if entry.get("client") == "admin"
            ]
            check(
                not spoofed,
                f"no request may be logged under the spoofed 'admin' identity, "
                f"got {len(spoofed)} entries",
            )


if __name__ == "__main__":
    run_check("no_privilege_escalation", scenario)
