"""Optional current-3m OPEN mirror; no unfinished K-line database writes."""
import asyncio
import logging
import math
from pathlib import Path
import time

from v9711_live.contracts import atomic_write_json

LOG = logging.getLogger('binance_futures_3m_ws.open')


class OpenSnapshot:
    def __init__(self, path):
        self.path = Path(path)
        self.bar_ms = 0
        self.opens = {}
        self.revision = self.written = 0

    def observe(self, row):
        stamp, price = int(row.open_time), float(row.open_price)
        if stamp % 180000 or stamp < self.bar_ms or not math.isfinite(price) or price <= 0:
            return
        if stamp > self.bar_ms:
            self.bar_ms, self.opens = stamp, {}
        if self.opens.get(row.symbol) != price:
            self.opens[row.symbol] = price
            self.revision += 1

    async def publish(self):
        if self.written == self.revision:
            return
        revision = self.revision
        payload = dict(schema_version=1, bar_open_ms=self.bar_ms,
                       updated_at_epoch=time.time(), opens=dict(self.opens))
        await asyncio.to_thread(atomic_write_json, self.path, payload)
        self.written = revision

    async def run(self, stop):
        while not stop.is_set():
            try:
                await self.publish()
            except Exception:
                LOG.exception('current-open mirror failed; closed-bar collector continues')
            try:
                await asyncio.wait_for(stop.wait(), timeout=.2)
            except asyncio.TimeoutError:
                pass
        await self.publish()
