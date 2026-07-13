"""Mock RouteViews producer: writes BMP messages to Kafka for offline testing.

Emits BMP Route Monitoring messages keyed by router/node name (so the archiver's
``node_from: key`` routing is exercised) and can wrap them in an OpenBMP header to
test the stripping path.  Faithful to the real design: the archiver consumes this
exactly as it would consume RouteViews' feed.
"""

from __future__ import annotations

import itertools
import os
import time

from confluent_kafka import Producer

from .synth import bmp_route_monitoring, bgp_update, openbmp_wrap

BROKERS = os.environ.get("MOCK_KAFKA_BROKERS", "redpanda:9092")
TOPIC = os.environ.get("MOCK_KAFKA_TOPIC", "routeviews.bmp")
NODES = os.environ.get("MOCK_KAFKA_NODES",
                       "route-views2,route-views.bknix,route-views3").split(",")
FRAMING = os.environ.get("MOCK_KAFKA_FRAMING", "raw_bmp")   # raw_bmp | openbmp
RATE = float(os.environ.get("MOCK_KAFKA_RATE", "200"))      # msgs/sec


def build_value(node: str, n: int) -> bytes:
    bmp = bmp_route_monitoring(
        bgp_update(prefix=f"10.{n % 256}.0.0/16", as_path=(64500, 64500 + n % 50)),
        peer_as=64500 + (n % 10),
    )
    if FRAMING == "openbmp":
        # give each node a distinct router IP in the OpenBMP header, mirroring the
        # real multiplexed openbmp.bmp_raw topic (node_from: openbmp routes by it)
        idx = NODES.index(node) + 1
        return openbmp_wrap(bmp, router_ip=f"10.0.0.{idx}")
    return bmp


def main():
    producer = Producer({"bootstrap.servers": BROKERS,
                         "linger.ms": 50, "batch.num.messages": 1000})
    print(f"mock producer -> {BROKERS} topic={TOPIC} framing={FRAMING} "
          f"nodes={NODES} rate={RATE}/s", flush=True)
    nodes = itertools.cycle(NODES)
    delay = 1.0 / RATE if RATE > 0 else 0
    n = 0
    while True:
        node = next(nodes)
        try:
            producer.produce(TOPIC, key=node.encode(), value=build_value(node, n))
            producer.poll(0)
        except BufferError:
            producer.flush(5)
        n += 1
        if n % 1000 == 0:
            producer.flush(5)
            print(f"produced {n} messages", flush=True)
        if delay:
            time.sleep(delay)


if __name__ == "__main__":
    main()
