""
from __future__ import annotations

import asyncio
import logging
import threading
import time

import pandas as pd

log = logging.getLogger(__name__)

_ISO = {
    "1m": "PT1M", "5m": "PT5M", "15m": "PT15M", "30m": "PT30M",
    "1h": "PT1H", "2h": "PT2H", "4h": "PT4H", "1d": "P1D",
}
_TF_MS = {
    "1m": 60_000, "5m": 300_000, "15m": 900_000, "30m": 1_800_000,
    "1h": 3_600_000, "2h": 7_200_000, "4h": 14_400_000, "1d": 86_400_000,
}

class WsCandleFeed:
    def __init__(self, coin_market_map, intervals, stream_url, store_bars: int = 320):

        self._coin_market = dict(coin_market_map)
        self._intervals = [iv for iv in dict.fromkeys(intervals) if iv in _ISO]
        self._subs = [(c, mkt, i) for c, mkt in self._coin_market.items()
                      for i in self._intervals]
        self._stream_url = stream_url
        self._store_bars = int(store_bars)

        self._bars: dict[tuple, dict] = {}
        self._final: dict[tuple, set] = {}
        self._lock = threading.RLock()
        self._stop = False
        self._loop = None
        self._connected_subs = set()
        self._last_msg_ts = 0.0
        self._sub_count = 0

    def start(self):
        threading.Thread(target=self._run_loop, name="ws-candle", daemon=True).start()

    def stop(self):
        self._stop = True
        loop = self._loop
        if loop is not None:
            try:
                loop.call_soon_threadsafe(loop.stop)
            except Exception:
                pass

    def _run_loop(self):
        loop = asyncio.new_event_loop()
        self._loop = loop
        asyncio.set_event_loop(loop)
        for (coin, mkt, iv) in self._subs:
            loop.create_task(self._sub_task(coin, mkt, iv))
        try:
            loop.run_forever()
        except Exception as e:
            log.warning("ws-candle loop error: %s", e)

    async def _sub_task(self, coin, market_name, interval):
        from x10.perpetual.stream_client.stream_client import PerpetualStreamClient
        sc = PerpetualStreamClient(api_url=self._stream_url)
        iso = _ISO[interval]
        backoff = 1.0
        first = True
        while not self._stop:
            stream = None
            try:

                stream = await sc.subscribe_to_candles(market_name, "trades", iso)
                if first:
                    self._connected_subs.add((coin, interval))
                    self._sub_count = len(self._connected_subs)
                    if self._sub_count == len(self._subs):
                        log.info("ws-candle connected, subscribed %d (coin,interval) pairs",
                                 self._sub_count)
                    first = False
                backoff = 1.0
                async for ev in stream:
                    if self._stop:
                        break
                    self._ingest(coin, interval, ev)
            except Exception as e:
                log.debug("ws-candle sub %s %s err: %s", coin, interval, e)
            finally:
                if stream is not None:
                    try:
                        await stream.close()
                    except Exception:
                        pass
            if self._stop:
                break
            await asyncio.sleep(min(backoff, 30.0))
            backoff = min(backoff * 2.0, 30.0)

    def _ingest(self, coin, interval, ev):
        self._last_msg_ts = time.time()
        data = getattr(ev, "data", None)
        if not data:
            return
        bar_ms = _TF_MS[interval]
        key = (coin, interval)
        now_ms = time.time() * 1000.0
        with self._lock:
            store = self._bars.setdefault(key, {})
            fin = self._final.setdefault(key, set())
            for c in data:
                try:
                    t = int(c.timestamp)
                    bar = [t, float(c.open), float(c.high), float(c.low),
                           float(c.close), float(c.volume or 0.0)]
                except (AttributeError, ValueError, TypeError):
                    continue
                store[t] = bar

                if now_ms >= t + bar_ms:
                    fin.add(t)

            if store:
                newest = max(store)
                for t in store:
                    if t < newest:
                        fin.add(t)
            if len(store) > self._store_bars * 2:
                keep = set(sorted(store)[-self._store_bars:])
                for old in [k for k in store if k not in keep]:
                    store.pop(old, None)
                    fin.discard(old)

    def seed(self, coin, interval, df_full):
        ""
        if interval not in self._intervals:
            return
        key = (coin, interval)
        try:
            rows = []
            for _, r in df_full.iterrows():
                t = int(pd.Timestamp(r["time"]).value // 10**6)
                rows.append((t, [t, float(r["Open"]), float(r["High"]), float(r["Low"]),
                                 float(r["Close"]), float(r["Volume"])]))
            if not rows:
                return
            last_t = rows[-1][0]
            with self._lock:
                store = self._bars.setdefault(key, {})
                fin = self._final.setdefault(key, set())
                for t, bar in rows:
                    store.setdefault(t, bar)
                    if t != last_t:
                        fin.add(t)
                if len(store) > self._store_bars * 2:
                    keep = set(sorted(store)[-self._store_bars:])
                    for old in [k for k in store if k not in keep]:
                        store.pop(old, None)
                        fin.discard(old)
        except Exception as e:
            log.debug("ws-candle seed %s %s failed: %s", coin, interval, e)

    def get_df(self, coin, interval, limit):
        ""
        bar_ms = _TF_MS.get(interval)
        if bar_ms is None:
            return None
        key = (coin, interval)
        now_ms = int(time.time() * 1000)
        last_closed = (now_ms // bar_ms) * bar_ms - bar_ms
        with self._lock:
            store = self._bars.get(key)
            fin = self._final.get(key)
            if not store:
                return None
            keys = sorted(store)
            if last_closed not in store:
                return None
            confirmed = (fin is not None and last_closed in fin) or (keys[-1] > last_closed)
            if not confirmed:
                return None

            usable = [t for t in keys if t <= last_closed + bar_ms]
            closed = [t for t in usable if t <= last_closed]
            if not closed or closed[-1] != last_closed:
                return None
            if len(closed) < min(limit, 100):
                return None
            bars = [store[t] for t in usable]
        df = pd.DataFrame(bars, columns=["t", "Open", "High", "Low", "Close", "Volume"])
        df["time"] = pd.to_datetime(df["t"], unit="ms", utc=True)
        df = df[["time", "Open", "High", "Low", "Close", "Volume"]]

        if limit and len(df) > limit + 1:
            df = df.iloc[-(limit + 1):]
        return df.reset_index(drop=True)

    def stats(self):
        with self._lock:
            pairs = len(self._bars)
            total = sum(len(v) for v in self._bars.values())
            finals = sum(len(v) for v in self._final.values())
        age = round(time.time() - self._last_msg_ts, 1) if self._last_msg_ts else None
        return {"subs": self._sub_count, "pairs": pairs, "bars": total,
                "final": finals, "last_msg_age": age}
