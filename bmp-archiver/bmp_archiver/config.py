"""Configuration: YAML file + environment-variable overrides.

Env overrides exist so the Docker/compose setup can point the archiver at the
mock services (or the real feeds) without editing the YAML.  Only the handful of
operationally important keys are overridable by env.
"""

from __future__ import annotations

import dataclasses
import os

_MiB = 1024 * 1024


def _as_bool(v, default=False):
    if v is None:
        return default
    if isinstance(v, bool):
        return v
    return str(v).strip().lower() in ("1", "true", "yes", "on")


def _as_list(v):
    if not v:
        return []
    if isinstance(v, (list, tuple)):
        return list(v)
    return [x.strip() for x in str(v).split(",") if x.strip()]


@dataclasses.dataclass
class OutputConfig:
    dir: str = "/data"
    compression: str = "bz2"          # bz2 | gz
    level: int = 9
    roll_bytes: int = 50 * _MiB       # req 10: 50 MB uncompressed per file
    flush_bytes: int = 1 * _MiB       # req 2: batch disk writes
    flush_interval: float = 5.0
    max_seconds: float | None = None  # optional time-based roll
    filename_template: str = "bmp.{org}.{node}.{date}.{time}.{ext}"


@dataclasses.dataclass
class RisLiveConfig:
    enabled: bool = True
    url: str = "wss://ris-live.ripe.net/v1/ws/"
    hosts: list = dataclasses.field(default_factory=list)
    client_id: str = "bmp-archiver"
    idle_timeout: float = 120.0


@dataclasses.dataclass
class RouteViewsConfig:
    enabled: bool = True
    brokers: str = ""                 # REQUIRED for real use; supply the broker
    topics: list = dataclasses.field(default_factory=list)
    group_id: str = ""                # "" -> ephemeral unique group (live tail)
    framing: str = "auto"             # auto | raw_bmp | openbmp
    node_from: str = "topic"          # topic | key | topic_map | openbmp | fixed
    topic_node_map: dict = dataclasses.field(default_factory=dict)
    topic_node_regex: str = r"^routeviews\.(?P<node>.+)\.[^.]+\.bmp_raw$"
    fixed_node: str = "unknown"
    offset_reset: str = "latest"
    debug: str = ""                   # librdkafka debug contexts, e.g. "broker,fetch"


@dataclasses.dataclass
class SupervisorConfig:
    backoff_initial: float = 1.0
    backoff_max: float = 60.0
    flush_tick: float = 1.0
    stats_interval: float = 60.0


@dataclasses.dataclass
class Config:
    output: OutputConfig = dataclasses.field(default_factory=OutputConfig)
    ris_live: RisLiveConfig = dataclasses.field(default_factory=RisLiveConfig)
    routeviews: RouteViewsConfig = dataclasses.field(default_factory=RouteViewsConfig)
    supervisor: SupervisorConfig = dataclasses.field(default_factory=SupervisorConfig)

    @classmethod
    def load(cls, path: str | None = None) -> "Config":
        data = {}
        if path and os.path.exists(path):
            import yaml
            with open(path) as f:
                data = yaml.safe_load(f) or {}
        cfg = cls(
            output=OutputConfig(**(data.get("output") or {})),
            ris_live=RisLiveConfig(**(data.get("sources", {}).get("ris_live") or {})),
            routeviews=RouteViewsConfig(
                **(data.get("sources", {}).get("routeviews") or {})),
            supervisor=SupervisorConfig(**(data.get("supervisor") or {})),
        )
        cfg._apply_env()
        return cfg

    def _apply_env(self) -> None:
        e = os.environ.get
        # output
        if e("BMP_OUTPUT_DIR"):
            self.output.dir = e("BMP_OUTPUT_DIR")
        if e("BMP_COMPRESSION"):
            self.output.compression = e("BMP_COMPRESSION")
        if e("BMP_ROLL_BYTES"):
            self.output.roll_bytes = int(e("BMP_ROLL_BYTES"))
        # ris-live
        if e("BMP_RIS_ENABLED") is not None:
            self.ris_live.enabled = _as_bool(e("BMP_RIS_ENABLED"),
                                             self.ris_live.enabled)
        if e("BMP_RIS_URL"):
            self.ris_live.url = e("BMP_RIS_URL")
        if e("BMP_RIS_HOSTS") is not None:
            self.ris_live.hosts = _as_list(e("BMP_RIS_HOSTS"))
        # routeviews
        if e("BMP_RV_ENABLED") is not None:
            self.routeviews.enabled = _as_bool(e("BMP_RV_ENABLED"),
                                               self.routeviews.enabled)
        if e("BMP_RV_BROKERS"):
            self.routeviews.brokers = e("BMP_RV_BROKERS")
        if e("BMP_RV_TOPICS") is not None:
            self.routeviews.topics = _as_list(e("BMP_RV_TOPICS"))
        if e("BMP_RV_FRAMING"):
            self.routeviews.framing = e("BMP_RV_FRAMING")
        if e("BMP_RV_NODE_FROM"):
            self.routeviews.node_from = e("BMP_RV_NODE_FROM")
        if e("BMP_RV_TOPIC_NODE_REGEX"):
            self.routeviews.topic_node_regex = e("BMP_RV_TOPIC_NODE_REGEX")
        if e("BMP_RV_OFFSET_RESET"):
            self.routeviews.offset_reset = e("BMP_RV_OFFSET_RESET")
        if e("BMP_RV_GROUP_ID"):
            self.routeviews.group_id = e("BMP_RV_GROUP_ID")
        if e("BMP_RV_DEBUG"):
            self.routeviews.debug = e("BMP_RV_DEBUG")

    def writer_kwargs(self) -> dict:
        o = self.output
        return dict(
            compression=o.compression,
            level=o.level,
            roll_bytes=o.roll_bytes,
            flush_bytes=o.flush_bytes,
            flush_interval=o.flush_interval,
            max_seconds=o.max_seconds,
            filename_template=o.filename_template,
        )
