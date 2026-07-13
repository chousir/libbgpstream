"""RIPE RIS-Live source.

RIS-Live is a JSON-over-WebSocket feed (NOT BMP, despite the task wording):
https://ris-live.ripe.net/ .  Each frame is a JSON object; we keep the frames of
type ``ris_message`` and store them verbatim, one JSON object per line (NDJSON).

* raw (req 3):   the exact bytes of each frame are stored; we only parse enough
                 JSON to read ``type`` and ``data.host`` for routing.
* per node (req 11): node = ``data.host`` (the RRC, e.g. "rrc00").
* BGPKit (req 5): BGPKit's ris-live support parses these messages; the verifier
                 reads each NDJSON line back.

We store the full frame (envelope + data) rather than just ``data`` so the
archive is a faithful capture; the verifier extracts ``.data`` when handing a
line to BGPKit.
"""

from __future__ import annotations

import json
import logging
import threading
import time

from .base import Source
from ..rotator import WriterRegistry

log = logging.getLogger("bmp_archiver.ris_live")

DEFAULT_URL = "wss://ris-live.ripe.net/v1/ws/"


class RisLiveSource(Source):
    name = "ris-live"
    org = "ripe"

    def __init__(
        self,
        url: str = DEFAULT_URL,
        hosts: list[str] | None = None,
        client_id: str = "bmp-archiver",
        read_timeout: float = 1.0,
        idle_timeout: float = 120.0,
        heartbeat_interval: float = 30.0,
    ):
        self.url = url
        # empty -> subscribe to all collectors
        self.hosts = hosts or []
        self.client_id = client_id
        self.read_timeout = read_timeout
        self.idle_timeout = idle_timeout
        self.heartbeat_interval = heartbeat_interval

    def _subscriptions(self) -> list[str]:
        if self.hosts:
            return [
                json.dumps({"type": "ris_subscribe", "data": {"host": h}})
                for h in self.hosts
            ]
        return [json.dumps({"type": "ris_subscribe", "data": {}})]

    def connect_and_consume(
        self, registry: WriterRegistry, stop: threading.Event
    ) -> None:
        import websocket  # lazy: keeps the package importable without the dep

        url = self.url
        if "?" not in url:
            url = f"{url}?client={self.client_id}"
        log.info("connecting to %s", url)
        ws = websocket.create_connection(url, timeout=self.read_timeout,
                                         enable_multithread=True)
        try:
            for sub in self._subscriptions():
                ws.send(sub)
            ws.settimeout(self.read_timeout)
            started = last_msg = last_beat = time.monotonic()
            msgs = 0
            while not stop.is_set():
                now = time.monotonic()
                if now - last_beat >= self.heartbeat_interval:
                    if msgs == 0:
                        log.warning("[%s] connected %.0fs but 0 ris_messages yet "
                                    "(subscribed hosts=%s)", self.name,
                                    now - started, self.hosts or "all")
                    else:
                        log.info("[%s] heartbeat: %d ris_messages in %.0fs",
                                 self.name, msgs, now - started)
                    last_beat = now
                try:
                    frame = ws.recv()
                except websocket.WebSocketTimeoutException:
                    if (time.monotonic() - last_msg) > self.idle_timeout:
                        raise ConnectionError(
                            f"no RIS-Live data for {self.idle_timeout}s")
                    continue
                if frame is None or frame == "":
                    continue
                last_msg = time.monotonic()
                if self._handle_frame(frame, registry):
                    if msgs == 0:
                        log.info("[%s] first ris_message received", self.name)
                    msgs += 1
        finally:
            try:
                ws.close()
            except Exception:  # noqa: BLE001
                pass

    def _handle_frame(self, frame, registry: WriterRegistry) -> bool:
        """Store one frame if it is a data message. Returns True if stored."""
        if isinstance(frame, bytes):
            text = frame.decode("utf-8", "replace")
            raw = frame
        else:
            text = frame
            raw = frame.encode("utf-8")
        try:
            obj = json.loads(text)
        except ValueError:
            log.debug("dropping non-JSON frame")
            return False
        if obj.get("type") != "ris_message":
            return False  # ris_error / pong / rrc_list etc. are control, not data
        host = (obj.get("data") or {}).get("host") or "unknown"
        w = registry.writer_for(self.org, host)
        w.write_record(raw + b"\n")  # NDJSON: one full frame per line
        return True
