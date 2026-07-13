# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## What this is

libBGPStream is a C library (with a `bgpreader` CLI tool) for accessing historical and
real-time BGP measurement data. It fetches BGP dump files/streams from various sources,
parses them, and exposes a uniform stream of **records** and **elems** to the caller.
See http://bgpstream.caida.org for the project docs and tutorials.

## Build & test

This is a GNU Autotools (autoconf/automake/libtool) project.

```sh
# First-time setup after a git clone (initializes submodules + generates ./configure):
./autogen.sh          # requires autoconf, automake, libtool installed

./configure           # see optional feature flags below
make
sudo make install     # optional

make check            # runs the test suite (test/ TESTS via automake)
```

Requires **libcurl** and **libwandio** (>= 4.2.0, built with HTTP support) installed
before building. libcurl must be installed before wandio is built.

To run a **single test**, build first, then run the test binary directly from `test/`:
```sh
make check                       # builds + runs all
cd test && ./bgpstream-test      # run one test binary (see test/Makefile.am TESTS list)
```
Test binaries are standalone programs (e.g. `bgpstream-test-filters`,
`bgpstream-test-utils-patricia`, `bgpstream-test-rpki`). Each links against the built
`lib/libbgpstream.la` and uses assertion macros in `test/bgpstream_test.h`. Test data
lives in `test/` (`.gz`/`.bz2` MRT dumps, `.json` stream fixtures, `sqlite_test.db`,
`csv_test.csv`).

### Optional configure flags

Data-source support is compiled in conditionally (guarded by `WITH_DATA_INTERFACE_*`
and `WITH_*` defines):
- `--without-kafka` — disable librdkafka (kafka transport + data interface)
- `--with-di-sqlite` / `--with-di-kafka` — enable the sqlite / kafka **data interfaces**
- `--with-rpki` — enable RPKI validation via ROAFetchlib
- `--without-doxygen` — skip API doc generation

## Code formatting

Run `make format` from the repo root to apply clang-format (LLVM base style, 2-space
indent, 80-col limit — see `.clang-format`). It deliberately **excludes** `common/` and
`lib/formats/libparsebgp/` (vendored submodules — never reformat or hand-edit those).

## Submodules

Two git submodules, pulled in by `autogen.sh`:
- `common/` — CAIDA cc-common (shared data structures, khash, etc.). Vendored; do not edit.
- `lib/formats/libparsebgp/` — the actual BGP/MRT/BMP wire-format parser. Vendored.

## Architecture

The core abstraction is a **pull-based pipeline**. A caller drives it with:
`bgpstream_create()` → `bgpstream_add_filter()` → `bgpstream_start()` →
loop `bgpstream_get_next_record()` → per-record loop `bgpstream_record_get_next_elem()`.
The public API is declared in `lib/bgpstream.h` (generated from `bgpstream.h.in` at
`./configure` time — **edit the `.in`, not the generated header**), plus the checked-in
`bgpstream_record.h` and `bgpstream_elem.h`.

Data model, from coarse to fine:
- **resource** (`bgpstream_resource*`) — a locatable chunk of data (one file, or one
  stream endpoint), described by a transport URI + a format + metadata (project,
  collector, type, time range).
- **record** (`bgpstream_record_t`) — one parsed message/entry from a dump.
- **elem** (`bgpstream_elem_t`) — one route-level fact extracted from a record
  (a rib entry, announcement, withdrawal, or peer-state change). Filtering and most
  analysis happen at the elem level.

### The four pluggable layers

Each layer is a plugin registry: a static array of `*_create`/`*_alloc` function
pointers indexed by an enum, with a shared interface header. To add an implementation
you add a source file, register it in the array, and gate it with a `configure.ac`
conditional. Keep the array order in sync with the corresponding enum (there are
`assert()`s that check this).

1. **Data interfaces** (`lib/datainterfaces/`, managed by `bgpstream_di_mgr.c`,
   interface in `bgpstream_di_interface.h`) — decide *what resources exist* for the
   requested filters/time range. Implementations: `broker` (CAIDA's HTTP broker, the
   default), `singlefile`, `csvfile`, `sqlite`, `kafka`. Each `bsdi_*` produces
   resources and pushes them into the resource manager.

2. **Resource manager** (`bgpstream_resource_mgr.c`) — an ordered queue of resources.
   Handles mixing batch (historical files) and streaming (live) sources, and the
   polling cadence between them. Feeds resources to the reader.

3. **Transports** (`lib/transports/`, interface in `bgpstream_transport_interface.h`) —
   *how bytes are obtained* for a resource: `file`, `http`, `cache`, `kafka`.

4. **Formats** (`lib/formats/`, interface in `bgpstream_format_interface.h`) — *how bytes
   are parsed* into records/elems: `mrt` (RouteViews/RIS dumps), `bmp`, `rislive` (RIS
   Live JSON). These wrap the `libparsebgp` submodule; `bgpstream_parsebgp_common.c` is
   the shared glue.

`bgpstream_reader.c` ties transport+format together to turn a resource into records;
`bgpstream_elem_generator.c` turns a record into its elems.

### Filtering

`bgpstream_add_filter()` (typed filters) and a text filter language parsed by
`bgpstream_filter_parser.c` (`bgpstream_filter.c` holds the filter manager). Filters
cover project/collector/record-type/elem-type/peer-ASN/prefix/community/AS-path, etc.
The filter language is documented in the `FILTERING` file at repo root. Filters are
passed *down* to data interfaces (to avoid fetching unneeded resources) and also applied
at the elem level.

### Utilities (`lib/utils/`)

Reusable, independently-tested data types used throughout: IP address / prefix
(`bgpstream_utils_addr`, `bgpstream_utils_pfx`) and their sets, AS path + AS path store,
communities, patricia trie (`bgpstream_utils_patricia`, MIT-licensed), id/str sets,
peer-signature map, IP counter, RPKI helpers. These have the most direct unit tests
(`test/bgpstream-test-utils-*`).

## Conventions

- `*_int.h` headers expose internals to other files in the library; `bgpstream.h`
  (and `_record`/`_elem`) are the public surface. Keep internal-only declarations out
  of the public headers.
- Interface headers ending in `_interface.h` define the plugin contract for a layer;
  concrete implementations include them and fill in the vtable via the provided macros.
- Logging goes through `bgpstream_log.c` / `BGPSTREAM_LOG_*` — don't `fprintf` to stderr
  from library code.
- `bgpstream_bgpdump.c` provides a legacy libbgpdump-compatible output mode
  (`bgpreader -m`); it's a compatibility shim, not the primary elem API.
