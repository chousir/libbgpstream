"""Source interface.

A Source knows how to make *one* connection to an upstream feed and pump raw
records into the WriterRegistry until the connection drops or a stop is
requested.  Reconnection/backoff is NOT the source's job -- the orchestrator
supervises each source and restarts it (see orchestrator.py).  This keeps each
source small and makes the 24/7 resiliency logic live in exactly one place.
"""

from __future__ import annotations

import threading

from ..rotator import WriterRegistry


class Source:
    #: short label used in logs/metrics, e.g. "ris-live", "routeviews"
    name: str = "source"
    #: organization label baked into output filenames, e.g. "ripe", "routeviews"
    org: str = "unknown"

    def connect_and_consume(
        self, registry: WriterRegistry, stop: threading.Event
    ) -> None:
        """Connect once and consume until disconnect or ``stop`` is set.

        Implementations should:
          * return normally when ``stop`` is set (clean shutdown), and
          * raise on connection errors (the supervisor will back off + retry).
        For every complete record, call::

            registry.writer_for(self.org, node).write_record(raw_bytes)
        """
        raise NotImplementedError
