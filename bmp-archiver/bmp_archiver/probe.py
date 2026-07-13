"""One-shot manual verification probe for the RouteViews live BMP Kafka feed.

Answers the question "is the archiver actually going to receive anything?" without
running the whole archiver.  It:
  1. connects to the broker and prints cluster metadata (brokers + the topic's
     partitions) -- if the topic is missing or a partition has no leader you see
     it here;
  2. prints each partition's low/high watermark and how many messages sit between
     `latest` and the tail -- confirms the feed is live and moving;
  3. consumes a few live messages and, per message, reports byte length, Kafka
     key, whether an OpenBMP header is present, the parsed router id (the node the
     archiver would file it under), and the first BMP message type after stripping.

Run it inside the image (librdkafka is bundled there):

    docker compose run --rm --no-deps archiver python -m bmp_archiver.probe
    # or against the mock:
    #   BMP_RV_BROKERS=redpanda:9092 BMP_RV_TOPICS=routeviews.bmp \
    #   docker compose -f docker-compose.test.yml run --rm --no-deps archiver \
    #     python -m bmp_archiver.probe --from-beginning

It honours the same BMP_RV_* env vars as the archiver, so a green probe means the
archiver, run with the same settings, will receive data too.
"""

from __future__ import annotations

import argparse
import os
import sys
import time

from . import openbmp

_BMP_TYPES = {
    0: "route-monitoring", 1: "statistics-report", 2: "peer-down",
    3: "peer-up", 4: "initiation", 5: "termination", 6: "route-mirroring",
}


def _first_bmp_type(raw: bytes) -> str:
    if len(raw) >= 6 and raw[0] == 3:
        return _BMP_TYPES.get(raw[5], f"type-{raw[5]}")
    return "not-bmp"


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--brokers",
                    default=os.environ.get("BMP_RV_BROKERS",
                                           "bmp.bgpstream.caida.org:9092"))
    ap.add_argument("--topic",
                    default=os.environ.get("BMP_RV_TOPICS",
                                           "openbmp.bmp_raw").split(",")[0].strip())
    ap.add_argument("--framing",
                    default=os.environ.get("BMP_RV_FRAMING", "openbmp"))
    ap.add_argument("--count", type=int, default=5,
                    help="messages to sample before exiting")
    ap.add_argument("--timeout", type=float, default=30.0,
                    help="give up waiting for messages after this many seconds")
    ap.add_argument("--from-beginning", action="store_true",
                    help="read from the start of the partition (else live tail)")
    ap.add_argument("--debug", default=os.environ.get("BMP_RV_DEBUG", ""),
                    help="librdkafka debug contexts, e.g. broker,fetch")
    args = ap.parse_args(argv)

    from confluent_kafka import Consumer, KafkaError, TopicPartition

    print(f"[probe] broker={args.brokers} topic={args.topic} "
          f"framing={args.framing}")

    def _error_cb(err):
        print(f"[probe] kafka error: {err}", file=sys.stderr)

    conf = {
        "bootstrap.servers": args.brokers,
        "group.id": f"bmp-archiver-probe-{os.getpid()}",
        "client.id": "bmp-archiver-probe",
        "enable.auto.commit": False,
        "auto.offset.reset": "earliest" if args.from_beginning else "latest",
        "error_cb": _error_cb,
        **({"debug": args.debug} if args.debug else {}),
    }
    consumer = Consumer(conf)

    # 1) metadata: does the topic exist, and how many partitions?
    try:
        md = consumer.list_topics(topic=args.topic, timeout=10)
    except Exception as exc:  # noqa: BLE001
        print(f"[probe] FAIL: could not fetch metadata: {exc}", file=sys.stderr)
        return 2
    print(f"[probe] brokers: "
          + ", ".join(f"{b.id}@{b.host}:{b.port}" for b in md.brokers.values()))
    tmd = md.topics.get(args.topic)
    if tmd is None or tmd.error is not None:
        print(f"[probe] FAIL: topic {args.topic!r} not available: "
              f"{getattr(tmd, 'error', 'missing')}", file=sys.stderr)
        return 2
    parts = sorted(tmd.partitions)
    print(f"[probe] topic {args.topic!r}: {len(parts)} partition(s)")

    # 2) watermarks: is the feed live and moving?
    backlog = 0
    for p in parts:
        try:
            lo, hi = consumer.get_watermark_offsets(
                TopicPartition(args.topic, p), timeout=10)
            backlog += max(hi - lo, 0)
            print(f"[probe]   p{p}: low={lo} high={hi} ({hi - lo} msgs)")
        except Exception as exc:  # noqa: BLE001
            print(f"[probe]   p{p}: watermark error: {exc}", file=sys.stderr)
    if backlog == 0:
        print("[probe] note: topic currently has 0 buffered messages "
              "(may still be live -- sampling below).")

    # 3) sample live messages
    consumer.subscribe([args.topic])
    print(f"[probe] sampling up to {args.count} message(s), "
          f"{args.timeout:.0f}s timeout...")
    seen = 0
    deadline = time.monotonic() + args.timeout
    try:
        while seen < args.count and time.monotonic() < deadline:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    continue
                print(f"[probe] message error: {msg.error()}", file=sys.stderr)
                continue
            value = msg.value() or b""
            has_obmp = openbmp.has_openbmp_header(value)
            raw = openbmp.strip_openbmp(value) if (
                args.framing == "openbmp" or
                (args.framing == "auto" and has_obmp)) else value
            router = (openbmp.raw_bmp_router_id(value)
                      or openbmp.best_effort_router_name(value) or "?")
            seen += 1
            print(f"[probe] #{seen}: {len(value)}B key={msg.key()!r} "
                  f"openbmp={has_obmp} router={router} "
                  f"bmp={_first_bmp_type(raw)}")
    finally:
        consumer.close()

    if seen == 0:
        print("[probe] FAIL: connected but received 0 messages within the "
              "timeout. If watermarks above were nonzero, retry with "
              "--from-beginning; if metadata failed, the advertised brokers are "
              "likely unreachable from here.", file=sys.stderr)
        return 1
    print(f"[probe] OK: received {seen} message(s). The archiver with the same "
          f"BMP_RV_* settings will archive this feed.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
