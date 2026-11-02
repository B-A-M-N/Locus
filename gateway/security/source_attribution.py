"""Trust-bounded attribution for an accepted gateway TCP peer.

Forwarding metadata is ignored unless the socket peer belongs to an explicit
operator-configured trusted proxy network. This module never treats an IP as
authentication or claims it identifies a physical machine.
"""
from __future__ import annotations

import ipaddress
from typing import Iterable, Optional, Tuple


def parse_trusted_proxy_cidrs(value: str) -> Tuple[str, ...]:
    """Parse comma-separated proxy networks into canonical CIDR strings."""
    if not isinstance(value, str):
        raise ValueError("trusted proxy CIDRs must be text")
    result = []
    for part in value.split(","):
        item = part.strip()
        if not item:
            continue
        try:
            network = ipaddress.ip_network(item, strict=False)
        except ValueError as exc:
            raise ValueError("LOCUS_TRUSTED_PROXY_CIDRS contains an invalid network") from exc
        result.append(network.with_prefixlen)
    return tuple(dict.fromkeys(result))


def _address(
    value: object, *, allow_scope: bool,
) -> Optional[ipaddress.IPv4Address | ipaddress.IPv6Address]:
    if not isinstance(value, str) or not value or len(value) > 128:
        return None
    if not allow_scope and "%" in value:
        return None
    try:
        return ipaddress.ip_address(value.strip())
    except ValueError:
        return None


def _canonical(
    address: ipaddress.IPv4Address | ipaddress.IPv6Address,
) -> str:
    """Stable canonical textual form of an address, independent of Python.

    ``ipaddress.ip_address(...).compressed`` renders an IPv4-mapped IPv6
    address differently by interpreter version: 3.10 yields ``::ffff:7f00:1``
    while 3.11+ yields ``::ffff:127.0.0.1``. That makes ``source_ip`` /
    ``peer_address`` unstable as a cross-version identifier and breaks the
    dashboard's ``source_ip`` filter when it compares a canonicalized caller
    value against the stored form. Force IPv4-mapped addresses into the
    dotted-quad ``::ffff:<v4>`` spelling (the 3.11+ canonical form) so every
    interpreter produces the same string. Native IPv4 and IPv6 addresses are
    unchanged by ``compressed``.
    """
    mapped = getattr(address, "ipv4_mapped", None)
    if mapped is not None:
        return "::ffff:{}".format(mapped)
    return address.compressed


def _in_network(
    address: ipaddress.IPv4Address | ipaddress.IPv6Address,
    network: ipaddress.IPv4Network | ipaddress.IPv6Network,
) -> bool:
    if address.version == network.version:
        return address in network
    mapped = getattr(address, "ipv4_mapped", None)
    return bool(mapped is not None and mapped.version == network.version
                and mapped in network)


def _is_loopback(address: ipaddress.IPv4Address | ipaddress.IPv6Address) -> bool:
    mapped = getattr(address, "ipv4_mapped", None)
    return address.is_loopback or bool(mapped is not None and mapped.is_loopback)


def source_attribution(
    peer_host: object,
    peer_port: object,
    forwarded_for: object = "",
    trusted_proxy_cidrs: Iterable[str] = (),
) -> dict:
    """Return sanitized TCP-peer and effective-source evidence.

    An invalid/missing TCP peer is unknown. An untrusted peer's forwarding
    header is ignored. For a trusted peer, X-Forwarded-For is walked from the
    nearest hop toward the client, stopping at the first untrusted address.
    Malformed trusted-chain metadata fails closed to unknown source IP.
    """
    result = {
        "peer_address": "", "peer_port": 0, "source_ip": "",
        "source_ip_evidence": "unknown", "client_machine_label": "",
        "client_machine_evidence": "unknown",
    }
    peer = _address(peer_host, allow_scope=True)
    try:
        port = int(peer_port)
    except (TypeError, ValueError, OverflowError):
        return result
    if peer is None or not 1 <= port <= 65535:
        return result

    peer_text = _canonical(peer)
    result.update(peer_address=peer_text, peer_port=port)
    networks = []
    try:
        networks = [ipaddress.ip_network(item, strict=False)
                    for item in trusted_proxy_cidrs]
    except (TypeError, ValueError):
        # Configuration validation should reject this before serving. Do not
        # trust proxy metadata if a caller bypassed validation.
        networks = []

    trusted_peer = any(_in_network(peer, network) for network in networks)
    forwarded = forwarded_for if isinstance(forwarded_for, str) else ""
    if trusted_peer:
        if not forwarded.strip():
            return result
        if len(forwarded) > 1024:
            return result
        raw_chain = forwarded.split(",")
        if not 1 <= len(raw_chain) <= 16:
            return result
        chain = [_address(item.strip(), allow_scope=False) for item in raw_chain]
        if any(item is None for item in chain):
            return result
        addresses = [item for item in chain if item is not None]
        source = addresses[0]
        for hop in reversed(addresses):
            is_trusted = any(_in_network(hop, network) for network in networks)
            if not is_trusted:
                source = hop
                break
        result.update(source_ip=_canonical(source),
                      source_ip_evidence="trusted_proxy")
        return result

    result["source_ip"] = peer_text
    result["source_ip_evidence"] = "loopback" if _is_loopback(peer) else "direct_peer"
    return result


__all__ = ["parse_trusted_proxy_cidrs", "source_attribution"]
