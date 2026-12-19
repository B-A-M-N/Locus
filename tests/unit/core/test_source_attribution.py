"""Adversarial tests for TCP and explicitly trusted-proxy source evidence."""
import unittest

from gateway.security.source_attribution import (
    parse_trusted_proxy_cidrs, source_attribution,
)


class SourceAttributionTests(unittest.TestCase):
    def test_loopback_ipv4_and_ipv6_are_not_machine_identity(self):
        for peer in ("127.0.0.1", "::1", "::ffff:127.0.0.1"):
            with self.subTest(peer=peer):
                result = source_attribution(peer, 43123)
                self.assertEqual(result["source_ip"], peer)
                self.assertEqual(result["source_ip_evidence"], "loopback")
                self.assertEqual(result["client_machine_label"], "")
                self.assertEqual(result["client_machine_evidence"], "unknown")

    def test_direct_lan_and_tailnet_peers_use_socket_address(self):
        for peer in ("192.168.1.20", "100.78.4.9"):
            with self.subTest(peer=peer):
                result = source_attribution(peer, 40000)
                self.assertEqual(result["source_ip"], peer)
                self.assertEqual(result["source_ip_evidence"], "direct_peer")

    def test_untrusted_forwarding_headers_cannot_spoof_source(self):
        result = source_attribution(
            "192.168.1.20", 40000, "203.0.113.8", ("10.0.0.0/8",))
        self.assertEqual(result["source_ip"], "192.168.1.20")
        self.assertEqual(result["source_ip_evidence"], "direct_peer")

    def test_trusted_single_and_multi_hop_chains(self):
        networks = ("10.0.0.0/8",)
        single = source_attribution("10.0.0.2", 443, "100.78.4.9", networks)
        multi = source_attribution(
            "10.0.0.2", 443, "100.78.4.9, 10.0.0.3", networks)
        self.assertEqual((single["source_ip"], single["source_ip_evidence"]),
                         ("100.78.4.9", "trusted_proxy"))
        self.assertEqual((multi["source_ip"], multi["source_ip_evidence"]),
                         ("100.78.4.9", "trusted_proxy"))
        mapped = source_attribution(
            "::ffff:10.0.0.2", 443, "100.78.4.9", networks)
        self.assertEqual(mapped["source_ip_evidence"], "trusted_proxy")

    def test_malformed_trusted_chain_fails_closed(self):
        for forwarded in ("not-an-ip", "100.64.0.1, garbage", "", "x" * 1025):
            with self.subTest(forwarded=forwarded[:20]):
                result = source_attribution(
                    "10.0.0.2", 443, forwarded, ("10.0.0.0/8",))
                if forwarded:
                    self.assertEqual(result["source_ip"], "")
                    self.assertEqual(result["source_ip_evidence"], "unknown")
        stripped = source_attribution("10.0.0.2", 443, "", ("10.0.0.0/8",))
        self.assertEqual(stripped["source_ip"], "")
        self.assertEqual(stripped["source_ip_evidence"], "unknown")

    def test_ipv6_scope_is_preserved_for_direct_peer(self):
        result = source_attribution("fe80::1%eth0", 1234)
        self.assertEqual(result["peer_address"], "fe80::1%eth0")
        self.assertEqual(result["source_ip"], "fe80::1%eth0")
        self.assertEqual(result["source_ip_evidence"], "direct_peer")

    def test_disconnected_or_invalid_peer_is_unknown(self):
        self.assertEqual(source_attribution(None, None)["source_ip_evidence"], "unknown")
        self.assertEqual(source_attribution("192.0.2.3", 0)["source_ip"], "")

    def test_network_configuration_is_canonical_and_rejects_bad_values(self):
        self.assertEqual(
            parse_trusted_proxy_cidrs("10.0.0.7/8, 2001:db8::/32,10.0.0.0/8"),
            ("10.0.0.0/8", "2001:db8::/32"),
        )
        with self.assertRaises(ValueError):
            parse_trusted_proxy_cidrs("not-a-network")


if __name__ == "__main__":
    unittest.main()
