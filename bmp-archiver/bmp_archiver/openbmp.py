"""OpenBMP / BMP framing helpers.

RouteViews forwards BMP through an OpenBMP collector onto Kafka.  Depending on
deployment, a Kafka message value is either:

  * a **raw BMP** message (RFC 7854 framing), or
  * a BMP message wrapped in an **OpenBMP binary header** (magic ``OBMP``).

BGPKit's BMP parser expects raw BMP, so if the OpenBMP wrapper is present we must
strip it before storing.  Stripping is robust: the OpenBMP header carries its own
*header length* field, so we can skip exactly that many bytes without decoding the
(version-specific) TLVs inside.

Extracting the collector/router *name* from the OpenBMP header for per-node
routing is version-specific and therefore best-effort; production deployments
should prefer routing by Kafka topic/key (see RouteViewsSource).
"""

from __future__ import annotations

OBMP_MAGIC = b"OBMP"
BMP_VERSION = 3
BMP_COMMON_HEADER_LEN = 6


def has_openbmp_header(value: bytes) -> bool:
    return len(value) >= 4 and value[:4] == OBMP_MAGIC


def strip_openbmp(value: bytes) -> bytes:
    """Return the raw BMP payload, removing an OpenBMP wrapper if present.

    Uses the OpenBMP header-length field (u16 at offset 6) to skip the whole
    header regardless of its internal layout.  If there is no ``OBMP`` magic the
    value is assumed to already be raw BMP and returned unchanged.
    """
    if not has_openbmp_header(value):
        return value
    if len(value) < 8:
        return b""
    header_len = int.from_bytes(value[6:8], "big")
    if header_len <= 0 or header_len > len(value):
        # malformed; fall back to returning nothing rather than corrupt output
        return b""
    return value[header_len:]


def iter_bmp_messages(buf: bytes):
    """Yield complete BMP messages from a byte buffer (RFC 7854 framing).

    Stops at the first truncated/invalid message.  Used by the verifier and the
    structural validator to prove a stored file frames cleanly.
    """
    pos = 0
    n = len(buf)
    while pos + BMP_COMMON_HEADER_LEN <= n:
        version = buf[pos]
        length = int.from_bytes(buf[pos + 1 : pos + 5], "big")
        if version != BMP_VERSION or length < BMP_COMMON_HEADER_LEN:
            return
        if pos + length > n:
            return  # truncated tail
        yield buf[pos : pos + length]
        pos += length


def raw_bmp_router_id(value: bytes) -> str | None:
    """Per-router label from an OpenBMP binary RAW_BMP header (topic openbmp.bmp_raw).

    The public CAIDA/RouteViews stream multiplexes every router onto one topic, so
    per-node splitting (req 11) needs a per-router key from the header.  The
    OpenBMP binary header is fixed-size up to the router IP:

        off 0  magic "OBMP"      off 12 flags
        off 4  ver major/minor   off 13 obj type (12 = RAW_BMP)
        off 6  header length u16  off 14 collector hash [16]
        off 8  message length u32 off 30 router hash [16]
                                  off 46 router IP [16]  (IPv4 in first 4)

    We prefer the router IP (human-meaningful in filenames), else the router hash.
    Returns None if the header is too short or the fields are zero, so the caller
    can fall back to the Kafka key.  NOTE: validate against the live feed; the
    (fixed) offsets follow the OpenBMP binary header used by OpenBMPd/Bimper.
    """
    if not has_openbmp_header(value):
        return None
    header_len = int.from_bytes(value[6:8], "big") if len(value) >= 8 else 0
    if len(value) < 62 or header_len < 62:
        # header too short for the router-IP field; try the router hash instead
        if len(value) >= 46 and value[30:46] != b"\x00" * 16:
            return value[30:46].hex()[:12]
        return None
    flags = value[12]
    router_ip = value[46:62]
    if flags & 0x80:  # IPv6 router address
        import ipaddress
        if router_ip != b"\x00" * 16:
            return str(ipaddress.IPv6Address(router_ip))
    else:  # IPv4 in the first 4 bytes
        if router_ip[:4] != b"\x00" * 4:
            return "%d.%d.%d.%d" % tuple(router_ip[:4])
    if value[30:46] != b"\x00" * 16:  # fall back to router hash
        return value[30:46].hex()[:12]
    return None


def best_effort_router_name(value: bytes) -> str | None:
    """Best-effort collector/router label from an OpenBMP header.

    Deliberately conservative: scans the header region for a printable ASCII run
    that looks like a hostname.  Returns None if nothing plausible is found, in
    which case the caller falls back to Kafka key / configured node.
    """
    if not has_openbmp_header(value) or len(value) < 8:
        return None
    header_len = int.from_bytes(value[6:8], "big")
    header = value[:header_len] if 0 < header_len <= len(value) else value[:64]
    run = bytearray()
    best = ""
    for b in header[12:]:  # skip magic/version/lengths/flags/type
        if 0x21 <= b <= 0x7E and b not in b"\x00":
            run.append(b)
        else:
            if len(run) > len(best) and b"." in bytes(run):
                best = run.decode("ascii", "ignore")
            run = bytearray()
    if len(run) > len(best) and b"." in bytes(run):
        best = run.decode("ascii", "ignore")
    return best or None
