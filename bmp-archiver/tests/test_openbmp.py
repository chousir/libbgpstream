"""Unit tests for OpenBMP framing + per-router extraction. Stdlib-only."""

import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from bmp_archiver import openbmp  # noqa: E402
from mock import synth  # noqa: E402


class OpenBmpTest(unittest.TestCase):
    def setUp(self):
        self.bmp = synth.bmp_route_monitoring(synth.bgp_update())

    def test_raw_bmp_frames_cleanly(self):
        msgs = list(openbmp.iter_bmp_messages(self.bmp))
        self.assertEqual(msgs, [self.bmp])

    def test_strip_openbmp_roundtrip(self):
        wrapped = synth.openbmp_wrap(self.bmp, router_ip="128.223.51.102")
        self.assertTrue(openbmp.has_openbmp_header(wrapped))
        self.assertEqual(openbmp.strip_openbmp(wrapped), self.bmp)

    def test_router_id_ipv4(self):
        wrapped = synth.openbmp_wrap(self.bmp, router_ip="128.223.51.102")
        self.assertEqual(openbmp.raw_bmp_router_id(wrapped), "128.223.51.102")

    def test_router_id_ipv6(self):
        wrapped = synth.openbmp_wrap(self.bmp, router_ip="2001:468:d01:33::80df:3366")
        self.assertEqual(openbmp.raw_bmp_router_id(wrapped),
                         "2001:468:d01:33::80df:3366")

    def test_router_id_falls_back_to_hash(self):
        # zero router IP -> use the router hash instead of an empty label
        rh = b"\xab" * 16
        wrapped = synth.openbmp_wrap(self.bmp, router_ip="0.0.0.0", router_hash=rh)
        self.assertEqual(openbmp.raw_bmp_router_id(wrapped), rh.hex()[:12])

    def test_router_id_none_for_raw_bmp(self):
        self.assertIsNone(openbmp.raw_bmp_router_id(self.bmp))

    def test_distinct_nodes_distinct_ids(self):
        ids = {
            openbmp.raw_bmp_router_id(synth.openbmp_wrap(self.bmp, router_ip=f"10.0.0.{i}"))
            for i in range(1, 6)
        }
        self.assertEqual(len(ids), 5)


if __name__ == "__main__":
    unittest.main()
