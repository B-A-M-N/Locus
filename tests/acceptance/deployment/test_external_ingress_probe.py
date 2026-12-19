import pytest

from ops import probe_external_ingress


def test_external_probe_checks_declared_inference_routes_and_blocks_controls(monkeypatch):
    requests = []

    def status(request, timeout):
        requests.append((request, timeout))
        if request.full_url.endswith("/models") and not request.header_items():
            return 401
        if request.full_url.endswith("/__locus_gateway_credentials/create"):
            return 404
        if ("/__locus_gateway_" in request.full_url
                or "/__fi_gateway_" in request.full_url):
            return 403
        return 200

    monkeypatch.setattr(probe_external_ingress, "_status", status)
    ok, evidence = probe_external_ingress.probe(
        "https://gateway.example.test", public_routes=("/v1/*",),
        authorization="Bearer ingress-test", client_key="locus_test")

    assert ok
    assert len(requests) == 2 + len(probe_external_ingress.INTERNAL_PROBES)
    assert requests[0][0].full_url.endswith("/v1/models")
    assert requests[0][0].get_header("X-api-key") == "locus_test"
    assert all(item["passed"] for item in evidence)


def test_external_probe_fails_if_internal_route_reaches_gateway(monkeypatch):
    def reachable(request, _timeout):
        if ("/__locus_gateway_" in request.full_url
                or "/__fi_gateway_" in request.full_url):
            return 200
        if not request.header_items():
            return 401
        return 200

    monkeypatch.setattr(probe_external_ingress, "_status", reachable)
    ok, evidence = probe_external_ingress.probe(
        "https://gateway.example.test", public_routes=("/v1/*",))
    assert not ok
    assert any(item["kind"] == "internal_block" and not item["passed"]
               for item in evidence)


@pytest.mark.parametrize("url", ["http://gateway.example.test", "not-a-url"])
def test_external_probe_requires_https(url):
    with pytest.raises(ValueError, match="HTTPS"):
        probe_external_ingress.probe(url)
