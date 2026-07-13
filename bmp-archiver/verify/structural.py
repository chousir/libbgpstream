"""Offline structural validator for produced archive files.

Proves, without any third-party dependency, that each stored file:
  * decompresses cleanly (req 4), and
  * contains well-formed records (req 3) -- BMP messages that frame per RFC 7854,
    or RIS-Live ``ris_message`` JSON objects, one per line.

This is the fast offline gate (req 8).  The BGPKit verifier (verify/bgpkit) is the
authoritative req-5 check and runs the same files through BGPKit itself.
"""

from __future__ import annotations

import bz2
import gzip
import json
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from bmp_archiver import openbmp  # noqa: E402


def _read(path: str) -> bytes:
    if path.endswith(".bz2"):
        with bz2.open(path, "rb") as f:
            return f.read()
    if path.endswith(".gz"):
        with gzip.open(path, "rb") as f:
            return f.read()
    with open(path, "rb") as f:
        return f.read()


def validate_bmp(data: bytes) -> tuple[int, int]:
    """Return (messages, leftover_bytes). leftover != 0 means truncation."""
    consumed = 0
    count = 0
    for msg in openbmp.iter_bmp_messages(data):
        consumed += len(msg)
        count += 1
    return count, len(data) - consumed


def validate_ndjson(data: bytes) -> tuple[int, int]:
    """Return (ris_messages, bad_lines)."""
    good = bad = 0
    for line in data.split(b"\n"):
        line = line.strip()
        if not line:
            continue
        try:
            obj = json.loads(line)
        except ValueError:
            bad += 1
            continue
        if obj.get("type") == "ris_message" and (obj.get("data") or {}).get("host"):
            good += 1
        else:
            bad += 1
    return good, bad


def validate_file(path: str) -> dict:
    data = _read(path)
    if not data:
        return {"path": path, "ok": False, "reason": "empty"}
    if data[:1] == b"\x03":                       # BMP version byte
        count, leftover = validate_bmp(data)
        return {"path": path, "kind": "bmp", "records": count,
                "ok": count > 0 and leftover == 0,
                "reason": f"{leftover} leftover bytes" if leftover else ""}
    if data[:1] in (b"{", b"["):                  # NDJSON
        good, bad = validate_ndjson(data)
        return {"path": path, "kind": "ris-live", "records": good,
                "ok": good > 0 and bad == 0,
                "reason": f"{bad} bad lines" if bad else ""}
    return {"path": path, "ok": False, "reason": f"unknown content {data[:4]!r}"}


def main(argv=None) -> int:
    import argparse
    ap = argparse.ArgumentParser(description="Structural validator for archives")
    ap.add_argument("paths", nargs="+", help="files or directories")
    args = ap.parse_args(argv)

    files = []
    for p in args.paths:
        if os.path.isdir(p):
            files += [os.path.join(p, f) for f in sorted(os.listdir(p))
                      if f.endswith((".bz2", ".gz"))]
        else:
            files.append(p)

    if not files:
        print("no archive files found", file=sys.stderr)
        return 1

    total = ok = 0
    for path in files:
        r = validate_file(path)
        total += 1
        ok += 1 if r.get("ok") else 0
        status = "OK " if r.get("ok") else "BAD"
        print(f"[{status}] {os.path.basename(path):45s} "
              f"{r.get('kind','?'):8s} records={r.get('records','?')} "
              f"{r.get('reason','')}")
    print(f"\n{ok}/{total} files valid")
    return 0 if ok == total else 1


if __name__ == "__main__":
    sys.exit(main())
