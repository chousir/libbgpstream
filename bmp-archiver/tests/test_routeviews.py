"""Unit tests for RouteViews source logic that needs no live Kafka."""

import os
import unittest

from bmp_archiver.sources.routeviews import RouteViewsSource
from bmp_archiver import probe


class _Msg:
    """Minimal stand-in for a confluent_kafka Message."""

    def __init__(self, value=b"", key=None, topic="t"):
        self._v, self._k, self._t = value, key, topic

    def value(self):
        return self._v

    def key(self):
        return self._k

    def topic(self):
        return self._t


class GroupLogicTest(unittest.TestCase):
    def test_empty_group_is_ephemeral_and_no_commit(self):
        s = RouteViewsSource(brokers="b:9092", topics=["t"], group_id="")
        gid, commit = s._effective_group()
        self.assertFalse(commit)
        self.assertTrue(gid.startswith("bmp-archiver-"))
        self.assertIn(str(os.getpid()), gid)

    def test_explicit_group_commits(self):
        s = RouteViewsSource(brokers="b:9092", topics=["t"], group_id="mygroup")
        gid, commit = s._effective_group()
        self.assertEqual(gid, "mygroup")
        self.assertTrue(commit)


class FramingRoutingTest(unittest.TestCase):
    def test_raw_bmp_framing_passthrough(self):
        s = RouteViewsSource("b", ["t"], framing="raw_bmp")
        self.assertEqual(s._to_raw_bmp(b"\x03\x00\x00\x00\x06\x04"),
                         b"\x03\x00\x00\x00\x06\x04")

    def test_node_from_key(self):
        s = RouteViewsSource("b", ["t"], node_from="key")
        self.assertEqual(s._node_for(_Msg(key=b"route-views2"), b""),
                         "route-views2")

    def test_node_from_fixed(self):
        s = RouteViewsSource("b", ["t"], node_from="fixed", fixed_node="rv")
        self.assertEqual(s._node_for(_Msg(), b""), "rv")

    def test_node_from_topic_collector(self):
        # live RouteViews topic: routeviews.<collector>.<peer-asn>.bmp_raw
        s = RouteViewsSource("b", ["^routeviews\\..+"], node_from="topic")
        self.assertEqual(
            s._node_for(_Msg(topic="routeviews.bknix.4651.bmp_raw"), b""),
            "bknix")

    def test_node_from_topic_collector_router(self):
        # some collectors carry a router token: routeviews.<coll>.<router>.<asn>...
        s = RouteViewsSource("b", ["^routeviews\\..+"], node_from="topic")
        self.assertEqual(
            s._node_for(_Msg(topic="routeviews.amsix.ams.1200.bmp_raw"), b""),
            "amsix.ams")

    def test_node_from_topic_unmatched_falls_back(self):
        s = RouteViewsSource("b", ["t"], node_from="topic", fixed_node="rv")
        self.assertEqual(s._node_for(_Msg(topic="something.else"), b""), "rv")


class ProbeHelpersTest(unittest.TestCase):
    def test_first_bmp_type_route_monitoring(self):
        # BMP v3 header: version=3, len(6), type=0 (route-monitoring)
        self.assertEqual(probe._first_bmp_type(b"\x03\x00\x00\x00\x06\x00"),
                         "route-monitoring")

    def test_first_bmp_type_not_bmp(self):
        self.assertEqual(probe._first_bmp_type(b"{}"), "not-bmp")


if __name__ == "__main__":
    unittest.main()
