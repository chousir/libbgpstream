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
| 11 | Split by node | one writer per node; RIS node = `data.host` (rrc…), RouteViews node = router IP/hash from the OpenBMP header (or Kafka key / config) |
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
bmp.routeviews.128.223.51.102.20260713.0705.1.bz2  bmp   records=668
...
36/36 files parsed by BGPKit
```

## Running for real

Both feeds are pre-configured, so this just works:

```sh
PUID=$(id -u) PGID=$(id -g) BMP_HOST_DATA=./data \
  docker compose up -d --build
```

Files land in the **bind-mounted host folder** `./data` (override with
`BMP_HOST_DATA=/abs/path`). Stop with `docker compose down` (a 30 s grace period
lets the archiver flush and finalize open files).

### RouteViews live BMP access (confirmed)

RouteViews' live BMP is published on a public, read-only Kafka cluster operated
with CAIDA (BGPStream project shorthand `caida-bmp`):

| Setting | Value |
|---------|-------|
| broker (`BMP_RV_BROKERS`) | `bmp.bgpstream.caida.org:9092` |
| topic (`BMP_RV_TOPICS`) | `openbmp.bmp_raw` |
| wire format | raw BMP wrapped in an **OpenBMP binary header** → `BMP_RV_FRAMING=openbmp` |
| per-node split | one topic multiplexes all routers → `BMP_RV_NODE_FROM=openbmp` splits by the router IP/hash in the OpenBMP header |
| offset | `latest` (live tail); use `earliest` to also pull the backlog |

These are the defaults in `config.yaml` / `docker-compose.yml`, confirmed against
CAIDA's [BGPStream V2](https://bgpstream.caida.org/v2-whats-new) docs. RIS-Live is
enabled by default and needs only outbound internet.

> Note on node labels: the `openbmp.bmp_raw` header carries the router **IP/hash**,
> not its hostname (the friendly name lives in the separate `openbmp.parsed.*`
> topics), so RouteViews files are named by router IP, e.g.
> `bmp.routeviews.128.223.51.102.<date>.<time>.bz2`. The `raw_bmp` and `openbmp`
> framing paths and per-router splitting are all tested end-to-end
> (`make test` / `scripts/integration_test.sh --framing openbmp`).

### Docker bind-mount permissions

Writing to a `-v` host folder normally fails when the container user's uid
differs from the host folder's owner. The image starts as root and its
entrypoint (`docker-entrypoint.sh`) creates the data dir, `chown`s it to
`PUID:PGID`, then drops to that user via `gosu`. Set `PUID`/`PGID` to your host
user (`$(id -u)`/`$(id -g)`) and the archived files are owned by you on the host —
no `chmod 777`, no root-owned output. (Alternatively run with `--user $(id -u)`
to skip the chown and run as-is.) The integration test asserts this by starting
from a non-world-writable dir and checking output ownership.

## Configuration

Edit `config/config.yaml` or use env overrides (env wins):

| Env | Meaning | Default |
|-----|---------|---------|
| `BMP_HOST_DATA` | host folder bind-mounted to `/data` (compose) | `./data` |
| `PUID` / `PGID` | uid/gid that owns the bind-mounted output | `1000` / `1000` |
| `BMP_OUTPUT_DIR` | output directory inside the container | `/data` |
| `BMP_COMPRESSION` | `bz2` \| `gz` | `bz2` |
| `BMP_ROLL_BYTES` | uncompressed bytes per file | `52428800` (50 MiB) |
| `BMP_RIS_ENABLED` / `BMP_RIS_URL` / `BMP_RIS_HOSTS` | RIS-Live source | on / public ws / all RRCs |
| `BMP_RV_ENABLED` / `BMP_RV_BROKERS` / `BMP_RV_TOPICS` | RouteViews source | on / `bmp.bgpstream.caida.org:9092` / `openbmp.bmp_raw` |
| `BMP_RV_FRAMING` / `BMP_RV_NODE_FROM` | `auto\|raw_bmp\|openbmp` / `key\|topic_map\|openbmp\|fixed` | `openbmp` / `openbmp` |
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
docker-entrypoint.sh  bind-mount perm fix: chown /data + gosu drop to PUID:PGID
  sources/            ris_live.py, routeviews.py
mock/                 synthetic feeds + valid BGP/BMP/RIS-Live generators
verify/
  structural.py       offline structural validator (no deps)
  bgpkit/             authoritative BGPKit (Rust) verifier
tests/                stdlib unit tests
Dockerfile, docker-compose.yml            production
docker-compose.test.yml, scripts/         offline test stack
```
