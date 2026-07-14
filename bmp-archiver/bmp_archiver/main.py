"""Entrypoint: build sources from config and run the supervisor until signalled."""

from __future__ import annotations

import argparse
import logging
import os
import signal
import sys

from .config import Config
from .orchestrator import Orchestrator
from .rotator import WriterRegistry
from .sources.ris_live import RisLiveSource
from .sources.routeviews import RouteViewsSource


def build_sources(cfg: Config):
    sources = []
    if cfg.ris_live.enabled:
        sources.append(RisLiveSource(
            url=cfg.ris_live.url,
            hosts=cfg.ris_live.hosts,
            client_id=cfg.ris_live.client_id,
            idle_timeout=cfg.ris_live.idle_timeout,
        ))
    if cfg.routeviews.enabled:
        if not cfg.routeviews.brokers or not cfg.routeviews.topics:
            logging.getLogger("bmp_archiver").error(
                "routeviews enabled but brokers/topics not set; disabling. "
                "Set BMP_RV_BROKERS and BMP_RV_TOPICS (or the YAML).")
        else:
            sources.append(RouteViewsSource(
                brokers=cfg.routeviews.brokers,
                topics=cfg.routeviews.topics,
                group_id=cfg.routeviews.group_id,
                framing=cfg.routeviews.framing,
                node_from=cfg.routeviews.node_from,
                topic_node_map=cfg.routeviews.topic_node_map,
                topic_node_regex=cfg.routeviews.topic_node_regex,
                fixed_node=cfg.routeviews.fixed_node,
                offset_reset=cfg.routeviews.offset_reset,
                debug=cfg.routeviews.debug,
            ))
    return sources


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description="Raw BMP/RIS-Live stream archiver")
    ap.add_argument("-c", "--config", default=os.environ.get("BMP_CONFIG"),
                    help="path to config.yaml (env overrides still apply)")
    ap.add_argument("-v", "--verbose", action="store_true")
    args = ap.parse_args(argv)

    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )

    cfg = Config.load(args.config)
    registry = WriterRegistry(cfg.output.dir, **cfg.writer_kwargs())
    sources = build_sources(cfg)
    if not sources:
        logging.getLogger("bmp_archiver").error("no sources enabled; exiting")
        return 2

    orch = Orchestrator(
        registry, sources,
        backoff_initial=cfg.supervisor.backoff_initial,
        backoff_max=cfg.supervisor.backoff_max,
        flush_tick=cfg.supervisor.flush_tick,
        stats_interval=cfg.supervisor.stats_interval,
    )

    def _handle(signum, _frame):
        logging.getLogger("bmp_archiver").info("signal %d received", signum)
        orch.stop.set()

    signal.signal(signal.SIGINT, _handle)
    signal.signal(signal.SIGTERM, _handle)

    try:
        orch.run()
    finally:
        orch.shutdown()
    return 0


if __name__ == "__main__":
    sys.exit(main())
