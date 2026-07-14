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
| 11 | Split by node | one writer per node; RIS node = `data.host` (rrc…), RouteViews node = **collector** parsed from the topic name `routeviews.<collector>.<peer-asn>.bmp_raw` |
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
bmp.routeviews.route-views2.20260713.0705.1.bz2  bmp      records=668
...
36/36 files parsed by BGPKit
```

## Running for real

Both feeds are pre-configured, so this just works:

```sh
PUID=$(id -u) PGID=$(id -g) BMP_HOST_DATA=./data \
  docker compose up -d --build          # or: make up
```

Files land in the **bind-mounted host folder** `./data` (override with
`BMP_HOST_DATA=/abs/path`). Stop with `docker compose down` / `make down` (a 30 s
grace period lets the archiver flush and finalize open files).

### Watching progress (it runs detached)

`up -d` runs in the background, so follow the logs to see it working:

```sh
docker compose logs -f archiver     # or: make logs
```

You'll see, per source, a `subscribed`/`connecting` line, a `first message`
line, and then a **heartbeat every 30 s** with a running message/byte count.
While a feed is connected but silent, the heartbeat instead prints a *warning*
telling you exactly what to check (topic, offset, partition assignment,
reachability) — so "connected but nothing archived" is never a silent mystery.
`make up-fg` runs in the foreground (logs inline, Ctrl-C to stop) if you'd
rather not detach.

Files only appear in `./data` once a node's first file **rolls or the archiver
is stopped** — until then bytes accumulate in the open `*.part` file (see the
buffering note below). For a quick end-to-end sanity check without waiting for a
50 MB roll, set a tiny roll size: `BMP_ROLL_BYTES=65536 make up-fg`.

### Verifying the RouteViews feed reaches you (manual check)

RouteViews' Kafka is a public broadcast feed; whether you actually receive data
depends on your network reaching the *advertised* brokers. Check it in one shot
without running the whole archiver:

```sh
make probe                    # uses the configured broker/topic
# or, more explicitly:
docker compose run --rm --no-deps archiver python -m bmp_archiver.probe
```

The probe resolves the topic regex, lists the brokers and the buffered backlog
(proving the feed is live), then samples a few messages and reports each one's
**topic**, size, Kafka key, whether it carries an OpenBMP header, the parsed
router id, and the first BMP message type. Real output against the live feed:

```
[probe] broker=stream.routeviews.org:9092 topic=^routeviews\..+\..+\.bmp_raw framing=auto
[probe] brokers: 80@stream0.routeviews.org:9092, 81@stream1..., 82@stream2...
[probe] regex '^routeviews\..+\..+\.bmp_raw' matches 1954 topic(s):
[probe]     routeviews.wide.2497.bmp_raw
[probe]     ...
[probe] #1: topic=routeviews.wide.2497.bmp_raw 211B key=b'...' openbmp=True router=... bmp=route-monitoring
[probe] OK: received 6 message(s). The archiver with the same BMP_RV_* settings
        will archive this feed.
```

Troubleshooting a green probe but empty archive, or a failing probe:

| Symptom | Meaning / fix |
|---------|---------------|
| probe **metadata fails** / `kafka error` | can't reach the advertised brokers (`stream0/1/2.routeviews.org:9092`) from your network. Re-run with `BMP_RV_DEBUG=broker,fetch make probe` for librdkafka detail. |
| regex matches **0 topics** | wrong broker/topic — confirm against the broker (see below). |
| probe **OK**, archiver heartbeat still 0 | make sure the archiver used the same env; `docker compose logs archiver` shows the effective `group=`, `offset=`, and assigned partitions. |
| want to replay history too | `BMP_RV_OFFSET_RESET=earliest` (archiver) / `--from-beginning` (probe). |

### RouteViews live BMP access (verified against the live broker)

> **Heads-up — the old CAIDA `caida-bmp` / `bmp.bgpstream.caida.org:9092` feed is
> dead.** That was a 2016 OpenBMP pilot; its broker data ends **Oct 2016** and TCP
> 9092 there is unreachable. Earlier versions of this project pointed at it, which
> is why "Kafka connected but nothing arrived." The settings below are the
> **current** stream, confirmed by querying the CAIDA broker API and by capturing
> from it (see "Requirement verification" below).

RouteViews' current live BMP is its own Kafka cluster (BGPStream project
`routeviews-stream`, discovered via the broker's `data` endpoint):

| Setting | Value |
|---------|-------|
| broker (`BMP_RV_BROKERS`) | `stream.routeviews.org:9092` (advertises `stream0/1/2.routeviews.org:9092`) |
| topics (`BMP_RV_TOPICS`) | `^routeviews\..+\..+\.bmp_raw` — a **librdkafka regex** (leading `^`) matching ~1900 per-collector topics `routeviews.<collector>.<peer-asn>.bmp_raw` |
| wire format | raw BMP wrapped in an **OpenBMP binary header** → `BMP_RV_FRAMING=auto` strips it |
| per-node split | one topic per collector+peer → `BMP_RV_NODE_FROM=topic` files by **collector** (the topic name), e.g. `route-views2`, `bknix`, `amsix.ams` |
| offset | `latest` (live tail); use `earliest` to also pull the backlog |

These are the defaults in `config.yaml` / `docker-compose.yml`. You can
re-confirm the endpoint yourself straight from the broker (no client needed):

```sh
# Ask the broker what the live routeviews-stream resource is (end time 0 = live):
curl -s "https://broker.bgpstream.caida.org/v2/data?projects[]=routeviews-stream&intervals[]=$(date +%s),0"
# -> {"url":"stream.routeviews.org","transport":"kafka","format":"bmp",
#     "attr":{"kafka-topics":"^routeviews\\..+\\..+\\.bmp_raw"}}
```

> Node labels: the OpenBMP header on this feed carries only an opaque router
> **hash** (not a routable IP), so we take the node from the **topic name**
> instead — the collector (and router, where the topic includes one). Files are
> therefore named `bmp.routeviews.<collector>.<date>.<time>.bz2`, e.g.
> `bmp.routeviews.bknix.20260714.0117.bz2`. RIS-Live needs only outbound internet.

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
| `BMP_RV_ENABLED` / `BMP_RV_BROKERS` | RouteViews source | on / `stream.routeviews.org:9092` |
| `BMP_RV_TOPICS` | topic list; leading `^` ⇒ librdkafka regex | `^routeviews\..+\..+\.bmp_raw` |
| `BMP_RV_FRAMING` / `BMP_RV_NODE_FROM` | `auto\|raw_bmp\|openbmp` / `topic\|key\|topic_map\|openbmp\|fixed` | `auto` / `topic` |
| `BMP_RV_TOPIC_NODE_REGEX` | node capture from topic (group `node`) | `^routeviews\.(?P<node>.+)\.[^.]+\.bmp_raw$` |
| `BMP_RV_OFFSET_RESET` | Kafka offset when the group has none | `latest` |
| `BMP_RV_GROUP_ID` | consumer group; **empty ⇒ ephemeral unique group** (recommended for the public feed) | *(empty)* |
| `BMP_RV_DEBUG` | librdkafka debug contexts, e.g. `broker,fetch` (diagnose "no data") | *(off)* |

## Reading the archives with BGPKit

* **BMP files** (`bmp.routeviews.*`): a concatenation of raw RFC 7854 BMP
  messages. Frame by the 5-byte length field and call
  `bgpkit_parser::parse_bmp_msg` (see `verify/bgpkit/src/main.rs`).
* **RIS-Live files** (`bmp.ripe.*`): NDJSON — one RIS-Live frame per line. Feed
  each line to `bgpkit_parser::rislive::parse_ris_live_message`.

Note RIS-Live is JSON, not BMP (despite the task wording); the `bmp.` filename
prefix is kept for a uniform naming scheme.

## Requirement verification (how to prove each one)

Two levels: a fully offline check (no internet, deterministic) and a live check
against the real feeds. Both were run for the settings shipped here.

### A. Offline, deterministic — one command

```sh
make test-bgpkit
```

Brings up Redpanda + mock RouteViews (Kafka) + mock RIS-Live, runs the real
archiver ~25 s, stops it gracefully, then verifies **every** produced file both
structurally and with the authoritative Rust **BGPKit** parser. It asserts:
no `.part` left after shutdown (flush/finalize), files owned by your host uid
(bind-mount perms), per-node split, and `N/N files parsed by BGPKit`.

### B. Live — against the real RouteViews + RIS-Live feeds

```sh
# 1. Confirm the RouteViews feed is reachable and moving (30 s, no capture):
make probe                       # expects "OK: received N message(s)"

# 2. Capture the real feeds briefly with a tiny roll size, then stop:
rm -rf out && mkdir out
docker run -d --name rvlive \
  -e BMP_OUTPUT_DIR=/data -e BMP_ROLL_BYTES=131072 \
  -e PUID=$(id -u) -e PGID=$(id -g) \
  -v "$PWD/out:/data" bmp-archiver:latest         # RIS + RouteViews defaults
sleep 35 && docker stop -t 20 rvlive && docker rm rvlive

# 3. Prove BGPKit can read the REAL captures:
docker build -t bmp-archiver-bgpkit-verify:latest ./verify/bgpkit
docker run --rm -v "$PWD/out:/data" bmp-archiver-bgpkit-verify:latest /data
```

What this last run actually produced here (real `stream.routeviews.org` data):

```
[OK ] bmp.routeviews.bknix.20260714.0117.bz2       bmp   records=...
[OK ] bmp.routeviews.amsix.ams.20260714.0117.bz2   bmp   records=...
[OK ] bmp.routeviews.wide.20260714.0117.bz2        bmp   records=855
314/314 files parsed by BGPKit
```

### Requirement-by-requirement

| # | Requirement | How to see it |
|---|-------------|---------------|
| 1 | RouteViews + RIS-Live live | `make probe` (RV) + files under both `bmp.routeviews.*` and `bmp.ripe.*` |
| 2 | Buffer, few disk writes | `strace -f -e trace=write` shows ~1 write per MiB, not per message; watch `ls -l out/*.part` grow between writes |
| 3 | Raw data | `bmp-archiver:latest python -m bmp_archiver.probe` shows raw BMP; captured bytes are verbatim |
| 4 | Compressed, higher ratio | files are `.bz2` (default); `BMP_COMPRESSION=gz` for the faster/looser option |
| 5 | **BGPKit-readable** | step B.3 above → `314/314 files parsed by BGPKit`; also `make test-bgpkit` |
| 6 | 24/7 stability | `docker compose logs -f` shows reconnect backoff + heartbeats; SIGTERM leaves no `.part` |
| 7 | Docker | `docker compose up -d --build` |
| 8 | Test in Docker, no local pollution | `make test` runs entirely in containers |
| 10 | ≤ 50 MB/file | default `BMP_ROLL_BYTES=52428800`; rolls on record boundaries (see file sizes) |
| 11 | Split by node | one file series per collector / RRC (`ls out/` shows `route-views2`, `bknix`, `rrc00`, …) |
| 12 | `bmp.{org}.{node}.{date}.{time}.{ext}` | e.g. `bmp.routeviews.bknix.20260714.0117.bz2`, `bmp.ripe.rrc21.20260713.0705.bz2` |

## Does the `*.part` file violate the "don't write to disk too often" rule? (No.)

A `*.part` is **not** a scratch file that gets rewritten per message. It is the
*same, final file being built in place* — opened **once** when a node's file
starts, appended to only in batches, then atomically `rename()`d to its final
name when it rolls (at `roll_bytes`) or on shutdown. The `.part` suffix only
means "not yet finalized" so downstream tools ignore half-written files.

Writes stay infrequent because of a two-stage buffer (req 2):

1. each record is fed to a **streaming compressor**; its compressed output
   accumulates in an in-memory buffer;
2. that buffer is `write()`n to the file only when it reaches `flush_bytes`
   (1 MiB) — or, for a quiet node, at most once every `flush_interval` (5 s).

So even at thousands of BMP messages/sec there is roughly **one `write()` per
1 MiB of compressed data**, plus one `rename()` per ~50 MB file — never a syscall
per message. (`os.fsync` is called only once, at finalize.) You can watch a
`*.part` grow with `ls -l data/*.part` — that's expected and correct.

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
  probe.py            one-shot feed reachability check (make probe)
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
