"""RouteViews source: raw BMP over the CAIDA/RouteViews OpenBMP/Kafka feed.

RouteViews forwards live BMP via an OpenBMP collector onto a public, read-only
Kafka cluster (``bmp.bgpstream.caida.org:9092``, topic ``openbmp.bmp_raw``).  We
consume it with librdkafka (confluent-kafka -- C-backed, well suited to a 24/7
pipeline) and store the **raw BMP** message bytes so BGPKit can parse them.

Observability (why "connected but no data" is now diagnosable) -- librdkafka does
most of its work on a background thread and, by default, reports connection
problems (unreachable advertised listeners, auth, DNS) only to its own internal
log which the app never sees.  We therefore:
  * route librdkafka's log through our logger and install an ``error_cb``;
  * log the partition assignment we actually receive (zero partitions -> the
    reason we'd get no data);
  * log the first message, then a periodic heartbeat that *warns* while the feed
    is connected but silent.
Use ``python -m bmp_archiver.probe`` for a one-shot manual check (see README).

Consumer group -- for a public broadcast feed you almost never want a *shared*,
stable group: multiple consumers in one group split the partitions (so a second
instance can get none), and stale committed offsets can strand you off the live
tail.  So an empty ``group_id`` (the default) means "ephemeral unique group,
don't commit offsets" -- every start joins alone and tails from ``offset_reset``.
Pass an explicit ``group_id`` only when you deliberately want resumable offsets.

Per-node routing (req 11) -- the live feed uses a topic *per collector+peer*,
named ``routeviews.<collector>.<peer-asn>.bmp_raw``, so the natural node is the
collector, taken straight from the topic name (``node_from: topic``, the
default).  Other modes: ``topic_map`` (explicit topic->node), ``openbmp`` (router
id from the header -- note the live feed carries an opaque router *hash*, not a
routable IP), ``key`` (Kafka key), ``fixed``.

Framing (req 3/5) -- ``raw_bmp`` stores the value as-is; ``openbmp`` strips the
OpenBMP wrapper first; ``auto`` strips only when the ``OBMP`` magic is present.
"""

from __future__ import annotations

import logging
import os
import re
import socket
import threading
import time

from .base import Source
from .. import openbmp
from ..rotator import WriterRegistry

log = logging.getLogger("bmp_archiver.routeviews")

# Live RouteViews topics are named routeviews.<collector>.<peer-asn>.bmp_raw;
# the collector is the node we split on (req 11). Capture group named "node".
DEFAULT_TOPIC_NODE_REGEX = r"^routeviews\.(?P<node>.+)\.[^.]+\.bmp_raw$"


class RouteViewsSource(Source):
    name = "routeviews"
    org = "routeviews"

    def __init__(
        self,
        brokers: str,
        topics: list[str],
        group_id: str = "",             # "" -> ephemeral unique group (no commit)
        framing: str = "auto",          # auto | raw_bmp | openbmp
        node_from: str = "topic",       # topic | key | topic_map | openbmp | fixed
        topic_node_map: dict | None = None,
        topic_node_regex: str = DEFAULT_TOPIC_NODE_REGEX,
        fixed_node: str = "unknown",
        offset_reset: str = "latest",
        poll_timeout: float = 1.0,
        debug: str = "",                # librdkafka debug contexts, e.g. "broker,fetch"
        heartbeat_interval: float = 30.0,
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
        self.topic_node_regex = re.compile(topic_node_regex) if topic_node_regex else None
        self.fixed_node = fixed_node
        self.offset_reset = offset_reset
        self.poll_timeout = poll_timeout
        self.debug = debug
        self.heartbeat_interval = heartbeat_interval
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

    def _node_from_topic(self, topic: str):
        # routeviews.<collector>.<peer-asn>.bmp_raw -> <collector>
        if self.topic_node_regex and topic:
            m = self.topic_node_regex.search(topic)
            if m:
                gd = m.groupdict()
                return gd.get("node") or (m.group(1) if m.groups() else None)
        return None

    def _node_for(self, msg, value: bytes) -> str:
        if self.node_from == "topic":
            # per-collector split from the live RouteViews topic name
            return self._node_from_topic(msg.topic()) or self.fixed_node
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

    def _effective_group(self) -> tuple[str, bool]:
        """Return (group_id, commit_offsets).

        Empty configured group -> an ephemeral per-process group so we always get
        every partition from the live tail and don't touch committed offsets.
        """
        if self.group_id:
            return self.group_id, True
        return f"bmp-archiver-{socket.gethostname()}-{os.getpid()}", False

    def connect_and_consume(
        self, registry: WriterRegistry, stop: threading.Event
    ) -> None:
        from confluent_kafka import Consumer, KafkaError  # lazy import

        group_id, do_commit = self._effective_group()

        def _error_cb(err):
            # Surfaces the failures that otherwise make librdkafka look "connected
            # but silent": unreachable advertised brokers, auth, DNS, timeouts.
            log.error("[%s] kafka: %s", self.name, err)

        conf = {
            "bootstrap.servers": self.brokers,
            "group.id": group_id,
            "client.id": f"bmp-archiver-{socket.gethostname()}",
            "auto.offset.reset": self.offset_reset,
            "enable.auto.commit": do_commit,
            "enable.partition.eof": False,
            "socket.keepalive.enable": True,
            "error_cb": _error_cb,
            **({"debug": self.debug} if self.debug else {}),
            **self.extra_conf,
        }
        # Passing logger= routes librdkafka's internal log through Python logging,
        # so broker/metadata warnings appear in `docker compose logs`.
        consumer = Consumer(conf, logger=log)

        assigned: list = []

        def _on_assign(_c, partitions):
            assigned[:] = partitions
            desc = ", ".join(f"{p.topic}[{p.partition}]" for p in partitions)
            log.info("[%s] assigned %d partition(s): %s",
                     self.name, len(partitions), desc or "(none)")
            if not partitions:
                log.warning("[%s] got 0 partitions -- another consumer may share "
                            "group '%s'. Use an empty BMP_RV_GROUP_ID for a unique "
                            "group.", self.name, group_id)

        def _on_revoke(_c, partitions):
            log.info("[%s] revoked %d partition(s)", self.name, len(partitions))

        consumer.subscribe(self.topics, on_assign=_on_assign, on_revoke=_on_revoke)
        log.info("[%s] subscribed to %s on %s (group=%s, offset=%s, commit=%s)",
                 self.name, self.topics, self.brokers, group_id,
                 self.offset_reset, do_commit)

        started = time.monotonic()
        last_beat = started
        msgs = 0
        raw_bytes = 0
        first_logged = False
        try:
            while not stop.is_set():
                msg = consumer.poll(self.poll_timeout)

                now = time.monotonic()
                if now - last_beat >= self.heartbeat_interval:
                    elapsed = now - started
                    if msgs == 0:
                        log.warning(
                            "[%s] connected %.0fs but 0 messages (assigned=%d "
                            "partition(s)). Check topic %s, offset_reset=%s, and "
                            "reachability of the advertised brokers "
                            "(BMP_RV_DEBUG=broker,fetch for detail).",
                            self.name, elapsed, len(assigned), self.topics,
                            self.offset_reset)
                    else:
                        log.info("[%s] heartbeat: %d msgs / %d raw bytes in %.0fs "
                                 "(%.1f msg/s)", self.name, msgs, raw_bytes,
                                 elapsed, msgs / max(elapsed, 1e-9))
                    last_beat = now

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
                if not first_logged:
                    log.info("[%s] first message: %d bytes, key=%r, openbmp=%s",
                             self.name, len(value), msg.key(),
                             openbmp.has_openbmp_header(value))
                    first_logged = True
                bmp = self._to_raw_bmp(value)
                if not bmp:
                    log.debug("empty BMP payload after framing; skipping")
                    continue
                node = self._node_for(msg, value)
                registry.writer_for(self.org, node).write_record(bmp)
                msgs += 1
                raw_bytes += len(bmp)
        finally:
            try:
                consumer.close()
            except Exception:  # noqa: BLE001
                pass
