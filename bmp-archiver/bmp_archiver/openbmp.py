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
