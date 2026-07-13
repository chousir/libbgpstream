"""Synthetic-but-valid BGP/BMP/RIS-Live message generators for offline testing.

The goal is data that real parsers (BGPKit) accept, so the end-to-end test proves
requirement 5, not merely that files decompress.  BGP/BMP encoding follows
RFC 4271 (BGP UPDATE) and RFC 7854 (BMP); AS_PATH uses 4-octet ASNs as is
conventional for BMP Route Monitoring.
"""

from __future__ import annotations

import ipaddress
import struct

BGP_MARKER = b"\xff" * 16


def bgp_update(
    prefix: str = "192.0.2.0/24",
    as_path=(64500, 64501),
    next_hop: str = "192.0.2.1",
    origin: int = 0,
) -> bytes:
    """A minimal valid BGP UPDATE announcing one IPv4 prefix (4-octet ASNs)."""
    net = ipaddress.ip_network(prefix, strict=False)
    plen = net.prefixlen
    nbytes = (plen + 7) // 8
    nlri = bytes([plen]) + net.network_address.packed[:nbytes]

    # Path attributes ------------------------------------------------------
    # ORIGIN (well-known transitive, type 1)
    attr_origin = bytes([0x40, 1, 1, origin])
    # AS_PATH (type 2): one AS_SEQUENCE segment, 4-octet ASNs
    seg = bytes([2, len(as_path)]) + b"".join(struct.pack("!I", a) for a in as_path)
    attr_aspath = bytes([0x40, 2, len(seg)]) + seg
    # NEXT_HOP (type 3)
    nh = ipaddress.ip_address(next_hop).packed
    attr_nh = bytes([0x40, 3, 4]) + nh
    path_attrs = attr_origin + attr_aspath + attr_nh

    body = struct.pack("!H", 0)                    # withdrawn routes length = 0
    body += struct.pack("!H", len(path_attrs))     # total path attr length
    body += path_attrs
    body += nlri

    total_len = 19 + len(body)                     # 16 marker + 2 len + 1 type
    return BGP_MARKER + struct.pack("!H", total_len) + bytes([2]) + body


def bmp_per_peer_header(
    peer_as: int = 64500,
    peer_ip: str = "192.0.2.9",
    peer_bgp_id: str = "192.0.2.9",
    ts_sec: int = 1_768_000_000,
    ts_usec: int = 0,
) -> bytes:
    peer_type = 0
    peer_flags = 0                                  # V=0 -> IPv4 peer address
    distinguisher = b"\x00" * 8
    addr = b"\x00" * 12 + ipaddress.ip_address(peer_ip).packed  # IPv4 in low 4
    return (
        bytes([peer_type, peer_flags])
        + distinguisher
        + addr
        + struct.pack("!I", peer_as)
        + ipaddress.ip_address(peer_bgp_id).packed
        + struct.pack("!I", ts_sec)
        + struct.pack("!I", ts_usec)
    )


def bmp_route_monitoring(update: bytes | None = None, **peer_kwargs) -> bytes:
    """A BMP Route Monitoring message (type 0) wrapping a BGP UPDATE."""
    if update is None:
        update = bgp_update()
    payload = bmp_per_peer_header(**peer_kwargs) + update
    msg_type = 0
    length = 6 + len(payload)                        # common header is 6 bytes
    common = bytes([3]) + struct.pack("!I", length) + bytes([msg_type])
    return common + payload


def openbmp_wrap(bmp: bytes, router_ip: str = "10.0.0.1",
                 collector_hash: bytes = b"\x11" * 16,
                 router_hash: bytes | None = None) -> bytes:
    """Wrap a raw BMP message in a canonical OpenBMP binary RAW_BMP header.

    Matches the fixed layout parsed by openbmp.raw_bmp_router_id (magic, versions,
    header length @6, message length @8, flags @12, obj type @13, collector hash
    @14, router hash @30, router IP @46), so both header-stripping and per-router
    routing are exercised exactly as on the real openbmp.bmp_raw topic.
    """
    import hashlib

    if router_hash is None:
        router_hash = hashlib.md5(router_ip.encode()).digest()
    rip = ipaddress.ip_address(router_ip)
    flags = 0
    if rip.version == 6:
        flags |= 0x80
        router_ip_bytes = rip.packed
    else:
        router_ip_bytes = rip.packed + b"\x00" * 12
    body = collector_hash[:16].ljust(16, b"\x00") + router_hash[:16].ljust(16, b"\x00") + router_ip_bytes
    header_len = 4 + 2 + 2 + 4 + 1 + 1 + len(body)  # = 62
    header = (
        b"OBMP" + bytes([1, 7])
        + struct.pack("!H", header_len)
        + struct.pack("!I", len(bmp))
        + bytes([flags, 12])
        + body
    )
    assert len(header) == header_len
    return header + bmp


def ris_message(
    host: str = "rrc21",
    peer: str = "2001:db8::1",
    peer_asn: str = "64500",
    prefix: str = "192.0.2.0/24",
    as_path=(64500, 64501),
    next_hop: str = "192.0.2.1",
    timestamp: float = 1_768_000_000.0,
) -> dict:
    """A RIS-Live ``ris_message`` envelope (the full frame we would receive)."""
    return {
        "type": "ris_message",
        "data": {
            "timestamp": timestamp,
            "peer": peer,
            "peer_asn": peer_asn,
            "id": f"{host}-synthetic",
            "host": host,
            "type": "UPDATE",
            "path": list(as_path),
            "origin": "igp",
            "announcements": [
                {"next_hop": next_hop, "prefixes": [prefix]},
            ],
            "withdrawals": [],
        },
    }
