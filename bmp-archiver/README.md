# bmp-archiver

A 24/7 Dockerized archiver that captures the **raw** live BGP feeds from
**RouteViews** (BMP over an OpenBMP/Kafka stream) and **RIPE RIS-Live**
(JSON over WebSocket), and writes them to buffered, size-rolled, compressed,
per-node files whose contents can be re-parsed by **[BGPKit](https://bgpkit.com)**.

## Why this does *not* use bgpreader / libbgpstream

The task started from `libbgpstream`'s `bgpreader`. Investigating the tool showed
that `bgpreader` is a **decoder**: its only outputs are pipe-delimited *text*
(`-e` elem format, `-m` bgpdump format, `-r` record debug) written to stdout. It
has no raw/binary/MRT output mode, and it discards the original wire bytes inside
its parser.

BGPKit reads **binary** BGP data (MRT/BMP) and RIS-Live JSON — it cannot read
`bgpreader`'s text. So "based on bgpreader" and "raw data readable by BGPKit" are
mutually exclusive. Given the choice, this project captures the **raw wire
stream** directly (the BGPKit-readable option), which means `bgpreader`/
`libbgpstream` are not in the data path at all. The libbgpstream repo is left
untouched (req 9 is moot once raw capture is chosen).

## How each requirement is met

| # | Requirement | How |
|---|-------------|-----|
| 1 | RouteViews + RIS-Live live streams | `sources/routeviews.py` (Kafka/BMP), `sources/ris_live.py` (WebSocket/JSON) |
| 2 | Buffer to avoid frequent syscalls / disk writes | `rotator.py`: records are streamed into a compressor, whose output is batched in memory and written to disk only in ≥1 MiB chunks (or every `flush_interval`s) |
| 3 | Raw data | bytes are stored verbatim: raw BMP messages; full RIS-Live JSON frames |
| 4 | Compressed (.gz/.bz2, higher ratio preferred) | **bz2** default; **gz** selectable (see the CPU note below) |
| 5 | Readable by BGPKit | proven by `verify/bgpkit` (a Rust binary using `bgpkit-parser`): BMP via `parse_bmp_msg`, RIS-Live via `rislive::parse_ris_live_message` |
| 6 | 24/7 performance & stability | `orchestrator.py`: per-source supervise threads, exponential backoff+jitter reconnect, timed flush, graceful SIGTERM flush/finalize, `.part` recovery on restart; C-backed librdkafka consumer |
| 7 | Docker container | `Dockerfile`, `docker-compose.yml` |
| 8 | Test in Docker, no local pollution | `docker-compose.test.yml` + `scripts/integration_test.sh`: fully offline stack (Redpanda + mock feeds), nothing touches the internet |
| 10 | ≤ 50 MB per file | roll on **uncompressed** content at `roll_bytes` (default 50 MiB), on record boundaries so no record is split |
| 11 | Split by node | one writer per node; RIS node = `data.host` (rrc…), RouteViews node = Kafka key / OpenBMP router / config |
| 12 | `bmp.{org}-{node}-{date}-{time}.{ext}` | `naming.py`; default follows the dotted style of your examples: `bmp.{org}.{node}.{date}.{time}.{ext}` — a template, so switch to dashes in one line |

## Quick start

```sh
make unit          # stdlib unit tests (no Docker, no third-party deps)
make test          # full offline integration test in Docker (structural verify)
make test-bgpkit   # same + authoritative BGPKit (Rust) verification
```

`make test` brings up Redpanda + mock RouteViews/RIS-Live feeds + the archiver,
captures for ~25 s, gracefully stops it (proving flush/finalize leaves no `.part`
files), then validates every produced file. Example output:

```
bmp.ripe.rrc21.20260713.0705.2.bz2            ris-live records=216
bmp.routeviews.route-views2.20260713.0705.1.bz2  bmp   records=668
...
36/36 files parsed by BGPKit
```

## Running for real

```sh
BMP_RV_BROKERS=<routeviews-kafka:9092> \
BMP_RV_TOPICS=<routeviews-bmp-topic> \
docker compose up -d --build
```

RIS-Live is enabled by default and needs only outbound internet. Files land in
the `archive-data` Docker volume (`/data`). Stop with `docker compose down`
(a 30 s grace period lets the archiver flush and finalize open files).

### ⚠️ The one thing to confirm against the real RouteViews feed

The public RouteViews **broker/topic** and its exact **wire framing** are
deployment details this project cannot hard-code. Supply `BMP_RV_BROKERS` /
`BMP_RV_TOPICS`, and pick the framing:

* `BMP_RV_FRAMING=auto` (default) — store raw BMP as-is, or strip an OpenBMP
  header if the `OBMP` magic is present.
* `raw_bmp` — value is already raw BMP.
* `openbmp` — always strip the OpenBMP wrapper.

Both `raw_bmp` and `openbmp` paths are tested end-to-end (`make test-bgpkit
--framing openbmp`). Node routing defaults to the Kafka message **key**
(`BMP_RV_NODE_FROM=key`); use `topic_map` (with `topic_node_map`) if RouteViews
uses one topic per collector.

## Configuration

Edit `config/config.yaml` or use env overrides (env wins):

| Env | Meaning | Default |
|-----|---------|---------|
| `BMP_OUTPUT_DIR` | output directory | `/data` |
| `BMP_COMPRESSION` | `bz2` \| `gz` | `bz2` |
| `BMP_ROLL_BYTES` | uncompressed bytes per file | `52428800` (50 MiB) |
| `BMP_RIS_ENABLED` / `BMP_RIS_URL` / `BMP_RIS_HOSTS` | RIS-Live source | on / public ws / all RRCs |
| `BMP_RV_ENABLED` / `BMP_RV_BROKERS` / `BMP_RV_TOPICS` | RouteViews source | on / — / — |
| `BMP_RV_FRAMING` / `BMP_RV_NODE_FROM` | `auto\|raw_bmp\|openbmp` / `key\|topic_map\|openbmp\|fixed` | `auto` / `key` |
| `BMP_RV_OFFSET_RESET` / `BMP_RV_GROUP_ID` | Kafka offset / consumer group | `latest` / `bmp-archiver` |

## Reading the archives with BGPKit

* **BMP files** (`bmp.routeviews.*`): a concatenation of raw RFC 7854 BMP
  messages. Frame by the 5-byte length field and call
  `bgpkit_parser::parse_bmp_msg` (see `verify/bgpkit/src/main.rs`).
* **RIS-Live files** (`bmp.ripe.*`): NDJSON — one RIS-Live frame per line. Feed
  each line to `bgpkit_parser::rislive::parse_ris_live_message`.

Note RIS-Live is JSON, not BMP (despite the task wording); the `bmp.` filename
prefix is kept for a uniform naming scheme.

## Operational notes (24/7)

* **Compression tradeoff (req 4 vs req 6):** bz2 gives the best ratio but is
  CPU-heavy; at very high sustained message rates prefer `gz` (`BMP_COMPRESSION=gz`).
* **Crash window:** a hard kill can lose at most the compressor's in-flight block
  plus `flush_interval` of buffered output; SIGTERM shutdown loses nothing.
  Leftover `*.part` files from a hard kill are finalized on the next startup.
* **Isolation:** each source runs in its own supervised thread, so one feed
  stalling or erroring never blocks the other.

## Layout

```
bmp_archiver/         library package
  rotator.py          buffered, size-rolled, compressed per-node writer  (heart)
  naming.py           filename template
  openbmp.py          OpenBMP/BMP framing helpers
  config.py           YAML + env config
  orchestrator.py     24/7 supervisor (backoff, flush, signals)
  main.py             entrypoint
  sources/            ris_live.py, routeviews.py
mock/                 synthetic feeds + valid BGP/BMP/RIS-Live generators
verify/
  structural.py       offline structural validator (no deps)
  bgpkit/             authoritative BGPKit (Rust) verifier
tests/                stdlib unit tests
Dockerfile, docker-compose.yml            production
docker-compose.test.yml, scripts/         offline test stack
```
