"""Unit tests for the core rotator. Stdlib-only: `python3 -m unittest`."""

import bz2
import datetime
import gzip
import os
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from bmp_archiver import naming, rotator  # noqa: E402


def _decompress(path):
    if path.endswith(".bz2"):
        with bz2.open(path, "rb") as f:
            return f.read()
    if path.endswith(".gz"):
        with gzip.open(path, "rb") as f:
            return f.read()
    raise AssertionError(path)


class SteppingClock:
    """Deterministic clock that advances one minute per call."""

    def __init__(self):
        self.t = datetime.datetime(2026, 7, 13, 0, 0, 0, tzinfo=datetime.timezone.utc)

    def __call__(self):
        cur = self.t
        self.t = self.t + datetime.timedelta(minutes=1)
        return cur


class RotatorTest(unittest.TestCase):
    def test_naming_matches_examples_style(self):
        when = datetime.datetime(2026, 7, 13, 0, 0, tzinfo=datetime.timezone.utc)
        self.assertEqual(
            naming.build_filename("routeviews", "bknix", when, "bz2"),
            "bmp.routeviews.bknix.20260713.0000.bz2",
        )
        when2 = datetime.datetime(2026, 7, 13, 14, 32, tzinfo=datetime.timezone.utc)
        self.assertEqual(
            naming.build_filename("ripe", "rrc00", when2, "gz"),
            "bmp.ripe.rrc00.20260713.1432.gz",
        )

    def test_node_label_is_sanitized(self):
        when = datetime.datetime(2026, 7, 13, 0, 0, tzinfo=datetime.timezone.utc)
        # a path-traversal attempt in a wire label must not escape the dir
        name = naming.build_filename("ripe", "../../etc/passwd", when, "bz2")
        self.assertNotIn("/", name)

    def _roundtrip(self, algo, ext):
        with tempfile.TemporaryDirectory() as d:
            # 10 records of 1000 bytes; roll at 3000 -> whole records only.
            records = [bytes([i % 251]) * 1000 for i in range(10)]
            w = rotator.NodeWriter(
                d, "ripe", "rrc00",
                compression=algo, roll_bytes=3000, flush_bytes=1,
                clock=SteppingClock(),
            )
            for r in records:
                w.write_record(r)
            w.close()

            files = sorted(f for f in os.listdir(d) if f.endswith("." + ext))
            self.assertGreater(len(files), 1, "should have rolled into multiple files")

            merged = b""
            for f in files:
                data = _decompress(os.path.join(d, f))
                # req 10: no file exceeds the uncompressed size cap
                self.assertLessEqual(len(data), 3000)
                # req: records never split -> each file is a whole # of records
                self.assertEqual(len(data) % 1000, 0)
                merged += data
            # nothing lost or reordered
            self.assertEqual(merged, b"".join(records))

    def test_roundtrip_bz2(self):
        self._roundtrip("bz2", "bz2")

    def test_roundtrip_gz(self):
        self._roundtrip("gz", "gz")

    def test_no_partial_files_left_after_close(self):
        with tempfile.TemporaryDirectory() as d:
            w = rotator.NodeWriter(d, "ripe", "rrc00", roll_bytes=10_000_000,
                                   clock=SteppingClock())
            w.write_record(b"hello\n")
            w.close()
            self.assertFalse(any(f.endswith(".part") for f in os.listdir(d)))
            self.assertEqual(len(os.listdir(d)), 1)

    def test_recover_partials(self):
        with tempfile.TemporaryDirectory() as d:
            part = os.path.join(d, "bmp.ripe.rrc00.20260713.0000.bz2.part")
            with open(part, "wb") as f:
                f.write(bz2.compress(b"partial\n"))
            recovered = rotator.recover_partials(d)
            self.assertEqual(len(recovered), 1)
            self.assertFalse(os.path.exists(part))
            self.assertTrue(os.path.exists(recovered[0]))
            self.assertFalse(recovered[0].endswith(".part"))

    def test_same_minute_files_do_not_collide(self):
        with tempfile.TemporaryDirectory() as d:
            # clock frozen to a single minute -> collision-avoidance must kick in
            fixed = datetime.datetime(2026, 7, 13, 0, 0, tzinfo=datetime.timezone.utc)
            w = rotator.NodeWriter(
                d, "ripe", "rrc00", roll_bytes=1000, flush_bytes=1,
                clock=lambda: fixed,
            )
            for _ in range(5):
                w.write_record(b"x" * 800)  # each record forces a new ~800B file
            w.close()
            files = [f for f in os.listdir(d) if not f.endswith(".part")]
            self.assertEqual(len(files), len(set(files)), "filenames must be unique")
            self.assertGreater(len(files), 1)


if __name__ == "__main__":
    unittest.main()
