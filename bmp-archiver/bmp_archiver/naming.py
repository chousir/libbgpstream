"""Output-file naming.

Requirement 12 gives two concrete examples (which use '.' separators):

    bmp.routeviews.bknix.20260713.0000.bz2
    bmp.ripe.rrc00..20260713.1432.gz

and one abstract pattern (which uses '-' separators):

    bmp.{organization}-{node}-{date}-{time}.{ext}

The concrete examples are more authoritative than the abstract pattern, so the
default template follows the dotted style.  It is a plain str.format template,
so switching to the dashed style is a one-line config change:

    filename_template: "bmp.{org}-{node}-{date}-{time}.{ext}"

Fields available to the template:
    org   organization label   (e.g. "routeviews", "ripe")
    node  node/collector label (e.g. "bknix", "rrc00")
    date  UTC date  YYYYMMDD
    time  UTC time  HHMM
    ext   compression extension ("bz2" or "gz")

Stdlib-only: importable and testable without any third-party package.
"""

from __future__ import annotations

import datetime
import re

DEFAULT_TEMPLATE = "bmp.{org}.{node}.{date}.{time}.{ext}"

# Anything that is not a safe filename atom is collapsed to '-' so that a
# malicious / malformed node label from the wire can never escape the output dir.
_UNSAFE = re.compile(r"[^A-Za-z0-9._-]+")


def sanitize_label(label: str) -> str:
    """Make a wire-supplied label safe to embed in a filename.

    Strips path separators and other unsafe characters.  An empty or all-unsafe
    label becomes "unknown" so we never produce a nameless file.
    """
    if label is None:
        return "unknown"
    cleaned = _UNSAFE.sub("-", str(label)).strip("-._")
    return cleaned or "unknown"


def build_filename(
    org: str,
    node: str,
    when: datetime.datetime,
    ext: str,
    template: str = DEFAULT_TEMPLATE,
) -> str:
    """Render the output filename for a file opened at UTC time ``when``.

    ``when`` must be timezone-aware UTC (see naming of rotation start time).
    """
    if when.tzinfo is None:
        raise ValueError("`when` must be timezone-aware (UTC)")
    when = when.astimezone(datetime.timezone.utc)
    return template.format(
        org=sanitize_label(org),
        node=sanitize_label(node),
        date=when.strftime("%Y%m%d"),
        time=when.strftime("%H%M"),
        ext=ext,
    )
