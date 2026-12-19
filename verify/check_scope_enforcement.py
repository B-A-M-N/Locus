#!/usr/bin/env python3
"""check_scope_enforcement — per-client provider/account/model scopes.

Every client carries `traffic:use` plus the scopes under test:

- account:freeinference reaches the production route (200, upstream hit) and
  is DENIED the staging route (403, NO upstream hit);
- account:production is denied the staging route;
- model:code-fast is allowed code-fast (200) and denied other-model
  (403, no upstream hit);
- model:code-fast POSTing a body with NO `model` field is denied 403 with
  error code `gateway_forbidden` and ZERO upstream hits, while
  GET /v1/models on the same client is still 200 with exactly one upstream hit;
- when a model-scoped client has no configured model registry, its catalog
  request fails closed without contacting the upstream;
- a client holding NO `model:` grants is unrestricted in the model family
  (a POST without a model succeeds).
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

GRANTS = {
    "free": ("traffic:use", "account:freeinference"),
    "prodonly": ("traffic:use", "account:production"),
    "modeler": ("traffic:use", "model:code-fast"),
    "plain": ("traffic:use",),
}
SECRETS = {name: "scope-secret-%s-001" % name for name in GRANTS}

BODY_CODE_FAST = b'{"model":"code-fast","messages":[]}'
BODY_OTHER = b'{"model":"other-model","messages":[]}'
BODY_NO_MODEL = b'{"messages":[]}'


def _config(production_url, staging_url):
    return GatewayConfig(
        upstream=production_url,
        upstreams={"staging": staging_url},
        client_identity_mode="authenticated",
        client_credentials=tuple(
            ClientCredential(name, SECRETS[name]) for name in GRANTS
        ),
        client_permissions=dict(GRANTS),
        max_retries_small=0,
        retry_base_seconds=0,
        retry_max_seconds=0,
        retry_jitter=0,
        retry_total_seconds=1,
    )


def scenario():
    with running_upstream() as production, running_upstream() as staging:
        config = _config(production.url, staging.url)
        with running_gateway(config) as gateway:
            def call(path, body, name):
                return http_request(
                    gateway.url + path,
                    method="POST",
                    body=body,
                    headers={
                        "Content-Type": "application/json",
                        "X-Locus-Gateway-Credential": SECRETS[name],
                    },
                )

            # -- account scopes ------------------------------------------------
            status, _headers, _body = call(
                "/v1/chat/completions", BODY_CODE_FAST, "free"
            )
            check(
                status == 200,
                f"client with account:freeinference must reach the production "
                f"route, got {status}",
            )
            check(
                production.hit_count() == 1,
                f"expected the allowed production request to hit the "
                f"production upstream once, got {production.hit_count()} hits",
            )

            status, _headers, body = call(
                "/staging/v1/chat/completions", BODY_CODE_FAST, "free"
            )
            check(
                status == 403,
                f"client with account:freeinference must be DENIED the "
                f"staging route with 403, got {status}",
            )
            check(
                b"gateway_forbidden" in body,
                f"the staging denial must carry error code "
                f"'gateway_forbidden', got {body[:200]!r}",
            )
            check(
                production.hit_count() == 1,
                "the denied staging request must not be served from production",
            )
            check(
                staging.hit_count() == 0,
                f"the denied staging request must not reach the staging "
                f"upstream, got {staging.hit_count()} hits",
            )

            status, _headers, _body = call(
                "/staging/v1/chat/completions", BODY_CODE_FAST, "prodonly"
            )
            check(
                status == 403,
                f"client with account:production must be DENIED the staging "
                f"route with 403, got {status}",
            )
            check(
                staging.hit_count() == 0,
                f"the staging upstream must remain untouched, got "
                f"{staging.hit_count()} hits",
            )

            # -- model scopes ----------------------------------------------------
            status, _headers, _body = call(
                "/v1/chat/completions", BODY_CODE_FAST, "modeler"
            )
            check(
                status == 200,
                f"client with model:code-fast must be allowed code-fast, got "
                f"{status}",
            )
            check(
                production.hit_count() == 2,
                f"expected the allowed model request to hit the upstream, got "
                f"{production.hit_count()} hits",
            )

            status, _headers, body = call(
                "/v1/chat/completions", BODY_OTHER, "modeler"
            )
            check(
                status == 403,
                f"client with model:code-fast must be DENIED other-model with "
                f"403, got {status}",
            )
            check(
                b"gateway_forbidden" in body,
                f"the model denial must carry error code "
                f"'gateway_forbidden', got {body[:200]!r}",
            )
            check(
                production.hit_count() == 2,
                f"a denied model request must not reach the upstream, got "
                f"{production.hit_count()} hits",
            )

            # -- model-less POST on a scoped client ------------------------------
            status, _headers, body = call(
                "/v1/chat/completions", BODY_NO_MODEL, "modeler"
            )
            check(
                status == 403,
                f"a model-scoped client POSTing a body with NO 'model' field "
                f"must be denied 403 (the provider default is not permitted), "
                f"got {status}",
            )
            check(
                b"gateway_forbidden" in body,
                f"the model-less denial must carry error code "
                f"'gateway_forbidden', got {body[:200]!r}",
            )
            check(
                production.hit_count() == 2,
                f"the model-less denial must produce ZERO upstream hits, got "
                f"{production.hit_count()} hits",
            )

            status, _headers, _body = http_request(
                gateway.url + "/v1/models",
                method="GET",
                headers={"X-Locus-Gateway-Credential": SECRETS["modeler"]},
            )
            check(
                status == 503,
                f"GET /v1/models must fail closed when the model-scoped "
                f"client has no configured catalog, got {status}",
            )
            check(
                production.hit_count() == 2,
                f"a catalog without authorized model evidence must not reach "
                f"the upstream, got {production.hit_count()} total hits",
            )

            # -- unscoped client: model family unrestricted ----------------------
            status, _headers, _body = call(
                "/v1/chat/completions", BODY_NO_MODEL, "plain"
            )
            check(
                status == 200,
                f"a client with NO 'model:' grants is unrestricted in the "
                f"model family: a POST without a model must succeed, got "
                f"{status}",
            )
            check(
                production.hit_count() == 3,
                f"expected the unrestricted POST to hit the upstream, got "
                f"{production.hit_count()} hits",
            )


if __name__ == "__main__":
    run_check("scope_enforcement", scenario)
