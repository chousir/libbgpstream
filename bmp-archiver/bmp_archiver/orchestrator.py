"""Supervisor: runs sources 24/7, restarts them with backoff, flushes on a timer.

Design for stability (req 6):
  * Each source runs in its own thread with an independent supervise loop, so a
    stall or crash in one feed never blocks the other.
  * connect_and_consume() is retried with exponential backoff + jitter, capped;
    backoff resets after a connection has run healthily for a while.
  * A single flush thread periodically drains every node's buffer, bounding the
    crash-loss window even for quiet nodes.
  * SIGINT/SIGTERM trigger a graceful shutdown: stop sources, flush + finalize
    all open files (atomic .part -> final rename) so no data is left dangling.
"""

from __future__ import annotations

import logging
import random
import threading
import time

from .rotator import WriterRegistry, recover_partials
from .sources.base import Source

log = logging.getLogger("bmp_archiver.orchestrator")


class Orchestrator:
    def __init__(self, registry: WriterRegistry, sources: list[Source],
                 backoff_initial=1.0, backoff_max=60.0,
                 flush_tick=1.0, stats_interval=60.0):
        self.registry = registry
        self.sources = sources
        self.backoff_initial = backoff_initial
        self.backoff_max = backoff_max
        self.flush_tick = flush_tick
        self.stats_interval = stats_interval
        self.stop = threading.Event()
        self._threads: list[threading.Thread] = []

    # -- per-source supervise loop -----------------------------------------

    def _supervise(self, source: Source) -> None:
        backoff = self.backoff_initial
        while not self.stop.is_set():
            started = time.monotonic()
            try:
                log.info("[%s] connecting", source.name)
                source.connect_and_consume(self.registry, self.stop)
                # returned cleanly (stop requested)
                if self.stop.is_set():
                    break
                log.warning("[%s] consumer returned; reconnecting", source.name)
            except Exception as exc:  # noqa: BLE001 - keep the service alive
                log.error("[%s] error: %s", source.name, exc)
            # reset backoff if the last run was healthy for a while
            if time.monotonic() - started > max(30.0, self.backoff_max):
                backoff = self.backoff_initial
            if self.stop.wait(backoff + random.uniform(0, backoff * 0.25)):
                break
            backoff = min(backoff * 2, self.backoff_max)

    # -- periodic maintenance ----------------------------------------------

    def _flusher(self) -> None:
        last_stats = time.monotonic()
        while not self.stop.wait(self.flush_tick):
            self.registry.flush_all()
            now = time.monotonic()
            if now - last_stats >= self.stats_interval:
                log.info("stats: %s", self.registry.stats())
                last_stats = now

    # -- lifecycle ----------------------------------------------------------

    def run(self) -> None:
        recovered = recover_partials(self.registry.out_dir)
        if recovered:
            log.warning("recovered %d partial file(s) from a previous run",
                        len(recovered))
        for source in self.sources:
            t = threading.Thread(target=self._supervise, args=(source,),
                                 name=f"src-{source.name}", daemon=True)
            t.start()
            self._threads.append(t)
        flusher = threading.Thread(target=self._flusher, name="flusher",
                                   daemon=True)
        flusher.start()
        self._threads.append(flusher)
        log.info("started %d source(s)", len(self.sources))

        # block until stopped
        while not self.stop.wait(0.5):
            if not any(t.is_alive() for t in self._threads[:-1]):
                log.error("all sources have exited")
                break

    def shutdown(self) -> None:
        log.info("shutting down; flushing open files")
        self.stop.set()
        for t in self._threads:
            t.join(timeout=10)
        self.registry.close_all()
        log.info("final stats: %s", self.registry.stats())
        log.info("shutdown complete")
