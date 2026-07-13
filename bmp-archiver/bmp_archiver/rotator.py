"""Buffered, size-rolled, compressed, per-node record writer.

This module is the heart of the archiver and is intentionally stdlib-only so it
can be unit-tested without installing anything (see tests/test_rotator.py).

Design (maps directly onto the requirements):

* raw data (req 3)      -- records are written byte-for-byte; no decoding.
* buffering (req 2)     -- each record is fed to a streaming compressor, whose
                           *compressed* output is accumulated in memory and
                           written to disk only in large chunks (or on a timer).
                           This decouples per-record CPU work (compression) from
                           disk syscalls, so we never do a write()/fsync() per
                           BGP message even at high message rates.
* compression (req 4)   -- bz2 (default, higher ratio) or gz, streamed.
* 50 MB roll (req 10)   -- we roll on *uncompressed* content: a file never
                           accumulates more than `roll_bytes` of raw content.
                           Rolls happen on record boundaries, so every finished
                           file is independently parseable by BGPKit -- no record
                           is ever split across two files.
* per node (req 11)     -- one NodeWriter per node; WriterRegistry fans out.
* naming (req 12)       -- see naming.build_filename; the timestamp is the UTC
                           instant the file was opened.

Crash behaviour: files are written to a ``.part`` name and atomically renamed to
their final name on clean close/roll.  A hard kill can leave a ``.part`` file
whose bz2/gz tail is incomplete; recover_partials() finalizes any such leftovers
on startup so downstream tooling only ever sees fully-named files.
"""

from __future__ import annotations

import bz2
import datetime
import logging
import os
import threading
import zlib

from . import naming

log = logging.getLogger("bmp_archiver.rotator")

_MiB = 1024 * 1024
PARTIAL_SUFFIX = ".part"


class _Compressor:
    """Uniform streaming-compressor wrapper for bz2 and gzip."""

    def __init__(self, algo: str, level: int):
        self.algo = algo
        if algo == "bz2":
            self._c = bz2.BZ2Compressor(level)
        elif algo == "gz":
            # wbits=31 -> gzip header+trailer (a real .gz stream)
            self._c = zlib.compressobj(level, zlib.DEFLATED, 31)
        else:
            raise ValueError(f"unknown compression algo: {algo!r}")

    def compress(self, data: bytes) -> bytes:
        return self._c.compress(data)

    def flush(self) -> bytes:
        return self._c.flush()


def compression_ext(algo: str) -> str:
    return {"bz2": "bz2", "gz": "gz"}[algo]


class NodeWriter:
    """Owns the current output file for a single node and rolls it on size.

    Thread-safe: all public methods take an internal lock, so a source thread
    and the periodic flush thread can touch the same writer safely.
    """

    def __init__(
        self,
        out_dir: str,
        org: str,
        node: str,
        *,
        compression: str = "bz2",
        level: int = 9,
        roll_bytes: int = 50 * _MiB,
        flush_bytes: int = 1 * _MiB,
        flush_interval: float = 5.0,
        max_seconds: float | None = None,
        filename_template: str = naming.DEFAULT_TEMPLATE,
        clock=None,
    ):
        self.out_dir = out_dir
        self.org = org
        self.node = node
        self.compression = compression
        self.level = level
        self.ext = compression_ext(compression)
        self.roll_bytes = roll_bytes
        self.flush_bytes = flush_bytes
        self.flush_interval = flush_interval
        self.max_seconds = max_seconds
        self.filename_template = filename_template
        # injectable clock for deterministic tests; returns aware-UTC datetime
        self._clock = clock or (lambda: datetime.datetime.now(datetime.timezone.utc))

        self._lock = threading.Lock()
        self._fh = None                 # open binary file object (.part)
        self._comp: _Compressor | None = None
        self._cbuf = bytearray()        # in-memory *compressed* output buffer
        self._raw_written = 0           # uncompressed bytes in current file
        self._opened_at: datetime.datetime | None = None
        self._final_path: str | None = None
        self._part_path: str | None = None
        self._last_flush = 0.0

        # counters (observability for a 24/7 service)
        self.records_written = 0
        self.bytes_written_raw = 0
        self.files_completed = 0

        os.makedirs(self.out_dir, exist_ok=True)

    # -- public API ---------------------------------------------------------

    def write_record(self, record: bytes) -> None:
        """Append one *complete* record (a full BMP message or one JSON line).

        The caller must pass whole records; this class guarantees a record is
        never split across files, which is what keeps every file parseable.
        """
        if not record:
            return
        with self._lock:
            now = self._monotonic()
            # roll before writing if this record would exceed the size cap, or
            # the optional time cap has elapsed.
            if self._fh is not None and self._should_roll(len(record)):
                self._close_locked()
            if self._fh is None:
                self._open_locked()
            self._cbuf += self._comp.compress(record)
            self._raw_written += len(record)
            self.records_written += 1
            self.bytes_written_raw += len(record)
            if len(self._cbuf) >= self.flush_bytes:
                self._flush_cbuf_locked()
            self._last_flush = self._last_flush or now

    def maybe_flush(self) -> None:
        """Flush buffered compressed output if it has been sitting too long.

        Called periodically by the orchestrator so a quiet node still lands its
        buffered bytes on disk within `flush_interval` seconds.
        """
        with self._lock:
            if self._fh is None or not self._cbuf:
                return
            if (self._monotonic() - self._last_flush) >= self.flush_interval:
                self._flush_cbuf_locked()

    def close(self) -> str | None:
        """Finalize the current file (flush, close, rename). Returns final path."""
        with self._lock:
            return self._close_locked()

    # -- internals ----------------------------------------------------------

    def _monotonic(self) -> float:
        import time
        return time.monotonic()

    def _should_roll(self, incoming: int) -> bool:
        if self._raw_written <= 0:
            return False
        if self._raw_written + incoming > self.roll_bytes:
            return True
        if self.max_seconds is not None and self._opened_at is not None:
            age = (self._clock() - self._opened_at).total_seconds()
            if age >= self.max_seconds:
                return True
        return False

    def _open_locked(self) -> None:
        self._opened_at = self._clock()
        fname = naming.build_filename(
            self.org, self.node, self._opened_at, self.ext, self.filename_template
        )
        # Minute-resolution timestamps can collide when volume produces several
        # rolled files within the same minute; disambiguate with a counter so we
        # never overwrite a completed file.
        final = os.path.join(self.out_dir, fname)
        n = 1
        suffix = "." + self.ext
        while os.path.exists(final) or os.path.exists(final + PARTIAL_SUFFIX):
            base = fname[: -len(suffix)] if fname.endswith(suffix) else fname
            final = os.path.join(self.out_dir, f"{base}.{n}{suffix}")
            n += 1
        self._final_path = final
        self._part_path = self._final_path + PARTIAL_SUFFIX
        # Large userspace buffer; combined with our own cbuf this keeps write()
        # syscalls infrequent.
        self._fh = open(self._part_path, "wb", buffering=1024 * 1024)
        self._comp = _Compressor(self.compression, self.level)
        self._cbuf = bytearray()
        self._raw_written = 0
        self._last_flush = self._monotonic()
        log.info("opened %s", self._part_path)

    def _flush_cbuf_locked(self) -> None:
        if self._cbuf:
            self._fh.write(self._cbuf)
            self._fh.flush()  # hand bytes to the OS; fsync is deferred to close
            self._cbuf = bytearray()
        self._last_flush = self._monotonic()

    def _close_locked(self) -> str | None:
        if self._fh is None:
            return None
        # emit compressor tail, flush, fsync, close, then atomic rename.
        self._cbuf += self._comp.flush()
        self._flush_cbuf_locked()
        try:
            os.fsync(self._fh.fileno())
        except OSError:
            pass
        self._fh.close()
        final = self._final_path
        os.replace(self._part_path, final)
        self.files_completed += 1
        log.info(
            "completed %s (%d raw bytes, %d records)",
            final, self._raw_written, self.records_written,
        )
        self._fh = None
        self._comp = None
        self._final_path = None
        self._part_path = None
        self._raw_written = 0
        return final


def recover_partials(out_dir: str) -> list[str]:
    """Finalize leftover ``*.part`` files from a previous hard kill.

    A .part file may have a truncated compression tail, but bz2/gz are framed so
    downstream parsers can still read every complete block/member.  We simply
    rename them to their final name so operators never see .part files.
    """
    if not os.path.isdir(out_dir):
        return []
    recovered = []
    for name in os.listdir(out_dir):
        if not name.endswith(PARTIAL_SUFFIX):
            continue
        part = os.path.join(out_dir, name)
        final = part[: -len(PARTIAL_SUFFIX)]
        if os.path.exists(final):
            final = final + ".recovered"
        try:
            os.replace(part, final)
            recovered.append(final)
            log.warning("recovered partial file %s -> %s", part, final)
        except OSError as e:
            log.error("could not recover %s: %s", part, e)
    return recovered


class WriterRegistry:
    """Lazily creates and owns one NodeWriter per node label."""

    def __init__(self, out_dir: str, **writer_kwargs):
        self.out_dir = out_dir
        self.writer_kwargs = writer_kwargs
        self._writers: dict[tuple[str, str], NodeWriter] = {}
        self._lock = threading.Lock()

    def writer_for(self, org: str, node: str) -> NodeWriter:
        key = (org, node)
        with self._lock:
            w = self._writers.get(key)
            if w is None:
                w = NodeWriter(self.out_dir, org, node, **self.writer_kwargs)
                self._writers[key] = w
            return w

    def flush_all(self) -> None:
        with self._lock:
            writers = list(self._writers.values())
        for w in writers:
            w.maybe_flush()

    def close_all(self) -> None:
        with self._lock:
            writers = list(self._writers.values())
        for w in writers:
            try:
                w.close()
            except Exception:  # noqa: BLE001 - best effort on shutdown
                log.exception("error closing writer for %s/%s", w.org, w.node)

    def stats(self) -> dict:
        with self._lock:
            return {
                f"{w.org}/{w.node}": {
                    "records": w.records_written,
                    "raw_bytes": w.bytes_written_raw,
                    "files": w.files_completed,
                }
                for w in self._writers.values()
            }
