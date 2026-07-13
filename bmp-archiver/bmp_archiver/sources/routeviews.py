"""RouteViews source: raw BMP over an OpenBMP/Kafka feed.

RouteViews forwards live BMP via an OpenBMP collector onto Kafka.  We consume the
topic(s) with librdkafka (confluent-kafka -- battle-tested, C-backed, well suited
to a 24/7 pipeline) and store the **raw BMP** message bytes so BGPKit can parse
them.

Per-node routing (req 11) -- the collector/router identity is NOT present in an
arbitrary BMP UPDATE (only in the session's Initiation message), so we route by,
in priority order:
  1. explicit topic->node map (config), else
  2. the Kafka message key (RouteViews commonly keys by router), else
  3. the OpenBMP header router name (best-effort), else
  4. "unknown".

Framing (req 3/5) -- `framing: raw_bmp` stores the value as-is; `framing: openbmp`
strips the OpenBMP wrapper first.  `framing: auto` (default) strips only when the
``OBMP`` magic is present.  The exact RouteViews wire format is the one thing to
confirm against the live feed; both paths are exercised by the mock producer.
"""

from __future__ import annotations

import logging
import threading

from .base import Source
from .. import openbmp
from ..rotator import WriterRegistry

log = logging.getLogger("bmp_archiver.routeviews")


class RouteViewsSource(Source):
    name = "routeviews"
    org = "routeviews"

    def __init__(
        self,
        brokers: str,
        topics: list[str],
        group_id: str = "bmp-archiver",
        framing: str = "auto",          # auto | raw_bmp | openbmp
        node_from: str = "key",         # key | topic_map | openbmp | fixed
        topic_node_map: dict | None = None,
        fixed_node: str = "unknown",
        offset_reset: str = "latest",
        poll_timeout: float = 1.0,
        extra_conf: dict | None = None,
    ):
        if not topics:
            raise ValueError("RouteViewsSource requires at least one topic")
        self.brokers = brokers
        self.topics = topics
        self.group_id = group_id
        self.framing = framing
        self.node_from = node_from
        self.topic_node_map = topic_node_map or {}
        self.fixed_node = fixed_node
        self.offset_reset = offset_reset
        self.poll_timeout = poll_timeout
        self.extra_conf = extra_conf or {}

    # -- framing / routing --------------------------------------------------

    def _to_raw_bmp(self, value: bytes) -> bytes:
        if self.framing == "raw_bmp":
            return value
        if self.framing == "openbmp":
            return openbmp.strip_openbmp(value)
        # auto
        return openbmp.strip_openbmp(value) if openbmp.has_openbmp_header(value) else value

    def _openbmp_node(self, value: bytes):
        # router IP/hash from the OpenBMP header, then a hostname heuristic
        return (openbmp.raw_bmp_router_id(value)
                or openbmp.best_effort_router_name(value))

    def _node_for(self, msg, value: bytes) -> str:
        if self.node_from == "topic_map":
            return self.topic_node_map.get(msg.topic(), self.fixed_node)
        if self.node_from == "fixed":
            return self.fixed_node
        if self.node_from == "openbmp":
            # per-router split for the multiplexed openbmp.bmp_raw topic
            key = msg.key()
            return (self._openbmp_node(value)
                    or (key.decode("utf-8", "replace") if key else None)
                    or self.fixed_node)
        # default: key (falls back to topic map, then OpenBMP header, then fixed)
        key = msg.key()
        if key:
            return key.decode("utf-8", "replace")
        return (
            self.topic_node_map.get(msg.topic())
            or self._openbmp_node(value)
            or self.fixed_node
        )

    # -- consume ------------------------------------------------------------

    def connect_and_consume(
        self, registry: WriterRegistry, stop: threading.Event
    ) -> None:
        from confluent_kafka import Consumer, KafkaError  # lazy import

        conf = {
            "bootstrap.servers": self.brokers,
            "group.id": self.group_id,
            "auto.offset.reset": self.offset_reset,
            # let us checkpoint only what we've actually flushed to disk
            "enable.auto.commit": True,
            "enable.partition.eof": False,
            **self.extra_conf,
        }
        consumer = Consumer(conf)
        consumer.subscribe(self.topics)
        log.info("subscribed to %s on %s", self.topics, self.brokers)
        try:
            while not stop.is_set():
                msg = consumer.poll(self.poll_timeout)
                if msg is None:
                    continue
                if msg.error():
                    # EOF is not an error in continuous mode; anything else -> raise
                    if msg.error().code() == KafkaError._PARTITION_EOF:
                        continue
                    raise ConnectionError(f"kafka error: {msg.error()}")
                value = msg.value()
                if not value:
                    continue
                bmp = self._to_raw_bmp(value)
                if not bmp:
                    log.debug("empty BMP payload after framing; skipping")
                    continue
                node = self._node_for(msg, value)
                registry.writer_for(self.org, node).write_record(bmp)
        finally:
            try:
                consumer.close()
            except Exception:  # noqa: BLE001
                pass
