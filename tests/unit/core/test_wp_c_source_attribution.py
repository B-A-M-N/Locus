"""Work-package C cross-version regression tests: source attribution (ITEM 7).

Owned scope: gateway/security/source_attribution.py (+ this test file).

ITEM 7: IPv4-mapped source attribution must produce a stable canonical string,
not an interpreter-version artifact. Per CPython,
``ipaddress.ip_address('::ffff:127.0.0.1').compressed`` returns
``'::ffff:7f00:1'`` on Python 3.10 and ``'::ffff:127.0.0.1'`` on 3.11+ (and,
worse, ``'::ffff:127.0.0.1'`` compressed the same on 3.10/3.11 ONLY for the
dotted-quad input; the hex ``7f00:1`` spelling is produced by 3.10 alone). The
product's attributable ``source_ip`` feeds the dashboard's
``json_extract(payload, '$.source_ip')`` filter (gateway/dashboard.py), so a
version-dependent canonical form is an unstable identifier: the same logical
peer would be stored/compared differently depending on which interpreter
served the request, and a caller's canonicalized filter value would match on
one version and return zero rows on the other.

These tests FAILING-FIRST on 3.10: before the owning-module fix, a peer
received as an IPv4-mapped IPv6 address was rendered by ``.compressed`` as
``::ffff:7f00:1`` on 3.10 (assertion fails there and the live-gateway 3.10
dashboard filter would produce zero http-rows), while 3.11 produced the
dotted-quad form. After the fix both interpreters render the stable
``::ffff:<dotted-v4>`` canonical form everywhere.

The existing test_gateway_dashboard.py / test_source_attribution.py assertions
that these replaced broaden on every interpreter (they run green under both
3.10 and 3.11); the product change is the owning-layer fix that makes the
previously interpreter-specific ``source_ip == peer`` echo true on 3.10 as well.
"""

from __future__ import annotations

import unittest

from gateway.security.source_attribution import source_attribution


class TestSourceAttributionCrossVersion(unittest.TestCase):
    def test_ipv4_mapped_loopback_canonical_form_is_stable(self):
        # Both spellings of the same IPv4-mapped loopback peer, plus the
        # native IPv4 form, must produce ONE stable canonical source_ip and
        # the same (loopback, not machine-id) security evidence everywhere.
        for peer in ("::ffff:127.0.0.1", "::ffff:7f00:1"):
            with self.subTest(peer=peer):
                result = source_attribution(peer, 43123)
                self.assertEqual(result["source_ip"], "::ffff:127.0.0.1")
                self.assertEqual(result["peer_address"], "::ffff:127.0.0.1")
                self.assertEqual(result["source_ip_evidence"], "loopback")
        self.assertEqual(source_attribution("127.0.0.1", 43123)["source_ip"],
                         "127.0.0.1")

    def test_ipv4_mapped_proxy_chain_source_canonical_is_stable(self):
        for peer in ("::ffff:10.0.0.2", "::ffff:a00:2"):
            with self.subTest(peer=peer):
                result = source_attribution(
                    peer, 443, "100.78.4.9", ("::ffff:10.0.0.0/104",))
                # The trusted hop is the IPv4-mapped peer itself; the source
                # walks from it to the untrusted client address, which is a
                # native IPv4 dotted-quad.
                self.assertEqual(result["source_ip"], "100.78.4.9")
                self.assertEqual(result["source_ip_evidence"], "trusted_proxy")

    def test_native_ipv6_and_scoped_peers_unchanged(self):
        # Native IPv6 and scope-bearing links are NOT IPv4-mapped: compressed
        # output is correct and stable on every version.
        self.assertEqual(source_attribution("::1", 443)["source_ip"], "::1")
        self.assertEqual(source_attribution("fe80::1%eth0", 1234)["peer_address"],
                         "fe80::1%eth0")
        self.assertEqual(source_attribution("fe80::1%eth0", 1234)["source_ip"],
                         "fe80::1%eth0")


if __name__ == "__main__":
    unittest.main()