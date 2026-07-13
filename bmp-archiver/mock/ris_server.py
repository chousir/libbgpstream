"""Mock RIS-Live WebSocket server for offline testing.

Speaks enough of the RIS-Live protocol for the archiver's client: accepts a
``ris_subscribe`` and then streams ``ris_message`` frames for a rotating set of
hosts (RRCs), so per-node splitting (req 11) is exercised.
"""

from __future__ import annotations

import asyncio
import itertools
import json
import os

import websockets

from .synth import ris_message

HOSTS = (os.environ.get("MOCK_RIS_HOSTS", "rrc00,rrc21,rrc23").split(","))
RATE = float(os.environ.get("MOCK_RIS_RATE", "200"))     # frames/sec
PORT = int(os.environ.get("MOCK_RIS_PORT", "9000"))


async def handler(websocket):
    # best-effort: read the subscription frame(s) but don't require them
    try:
        await asyncio.wait_for(websocket.recv(), timeout=0.5)
    except (asyncio.TimeoutError, Exception):  # noqa: BLE001
        pass
    hosts = itertools.cycle(HOSTS)
    delay = 1.0 / RATE if RATE > 0 else 0
    n = 0
    while True:
        host = next(hosts)
        frame = ris_message(
            host=host,
            prefix=f"192.0.{n % 256}.0/24",
            as_path=(64500, 64500 + (n % 50)),
        )
        await websocket.send(json.dumps(frame))
        n += 1
        if delay:
            await asyncio.sleep(delay)


async def main():
    print(f"mock RIS-Live on ws://0.0.0.0:{PORT} hosts={HOSTS} rate={RATE}/s",
          flush=True)
    async with websockets.serve(handler, "0.0.0.0", PORT):
        await asyncio.Future()  # run forever


if __name__ == "__main__":
    asyncio.run(main())
