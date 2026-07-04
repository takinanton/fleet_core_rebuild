""
from __future__ import annotations

import asyncio
import json
import logging
import ssl
import threading
import time

import pandas as pd

log = logging.getLogger(__name__)

WS_URL = "wss://gateway.prod.nado.xyz/v1/subscribe"

X18 = 10 ** 18

_TF_SEC = {
    "1m": 60, "5m": 300, "15m": 900, "1h": 3600,
    "2h": 7200, "4h": 14400, "1d": 86400, "1w": 604800,
}
_TF_MS = {k: v * 1000 for k, v in _TF_SEC.items()}

def _x18(s) -> float:
    if s is None:
        return 0.0
    try:
        return int(s) / X18
    except (TypeError, ValueError):
        try:
            return float(s)
        except (TypeError, ValueError):
            return 0.0

class WsCandleFeed:
    def __init__(self, pid_map: dict, intervals, store_bars: int = 320, ping_sec: float = 20.0):

        self._pid_map = dict(pid_map)
        self._coins = list(dict.fromkeys(pid_map.keys()))
        self._intervals = [iv for iv in dict.fromkeys(intervals) if iv in _TF_SEC]
        self._subs = []
        self._key_to_coin = {}
        for c in self._coins:
            pid = self._pid_map.get(c)
            if pid is None:
                continue
            for iv in self._intervals:
                gran = _TF_SEC[iv]
                self._subs.append((c, iv, int(pid), gran))
                self._key_to_coin[(int(pid), gran)] = (c, iv)
        self._store_bars = int(store_bars)
        self._ping_sec = float(ping_sec)

        self._bars: dict[tuple, dict] = {}
        self._lock = threading.RLock()
        self._stop = False
        self._connected = False
        self._last_msg_ts = 0.0
        self._sub_count = 0

    def start(self):
        threading.Thread(target=self._thread_main, name="ws-candle", daemon=True).start()

    def stop(self):
        self._stop = True

    def _thread_main(self):
        try:
            asyncio.run(self._run())
        except Exception as e:
            log.warning("ws-candle thread exited: %s", e)

    async def _run(self):
        import websockets
        ssl_ctx = ssl.create_default_context()
        backoff = 1.0
        while not self._stop:
            try:
                async with websockets.connect(
                    WS_URL, ssl=ssl_ctx, open_timeout=15,
                    ping_interval=self._ping_sec, ping_timeout=10,
                    max_size=2 ** 22,
                ) as ws:
                    await self._on_open(ws)
                    backoff = 1.0
                    while not self._stop:
                        try:
                            msg = await asyncio.wait_for(ws.recv(), timeout=60)
                        except asyncio.TimeoutError:
                            continue
                        self._on_message(msg)
            except Exception as e:
                log.warning("ws-candle connect/recv error: %s", e)
            self._connected = False
            if self._stop:
                break
            await asyncio.sleep(min(backoff, 30.0))
            backoff = min(backoff * 2.0, 30.0)

    async def _on_open(self, ws):
        n = 0
        for (c, iv, pid, gran) in self._subs:
            try:
                await ws.send(json.dumps({
                    "method": "subscribe",
                    "stream": {"type": "latest_candlestick",
                               "product_id": pid, "granularity": gran},
                    "id": n + 1,
                }))
                n += 1
            except Exception as e:
                log.warning("ws-candle subscribe %s %s failed: %s", c, iv, e)
        self._sub_count = n
        self._connected = True
        log.info("ws-candle connected, subscribed %d (coin,interval) pairs", n)

    def _on_message(self, msg):
        self._last_msg_ts = time.time()
        try:
            o = json.loads(msg)
        except Exception:
            return
        if o.get("type") != "latest_candlestick":
            return
        try:
            pid = int(o["product_id"])
            gran = int(o["granularity"])
            t = int(o["timestamp"]) * 1000
            bar = [t, _x18(o["open_x18"]), _x18(o["high_x18"]),
                   _x18(o["low_x18"]), _x18(o["close_x18"]), _x18(o.get("volume"))]
        except (KeyError, ValueError, TypeError):
            return
        ci = self._key_to_coin.get((pid, gran))
        if ci is None:
            return
        with self._lock:
            store = self._bars.setdefault(ci, {})
            store[t] = bar
            if len(store) > self._store_bars * 2:
                keep = set(sorted(store)[-self._store_bars:])
                for old in [k for k in store if k not in keep]:
                    store.pop(old, None)

    def seed(self, coin, interval, df_full):
        ""
        if interval not in self._intervals:
            return
        key = (coin, interval)
        try:
            rows = []
            for _, r in df_full.iterrows():
                t = int(pd.Timestamp(r["time"]).value // 10 ** 6)
                rows.append((t, [t, float(r["Open"]), float(r["High"]), float(r["Low"]),
                                 float(r["Close"]), float(r["Volume"])]))
            if not rows:
                return
            with self._lock:
                store = self._bars.setdefault(key, {})
                for t, bar in rows:
                    store.setdefault(t, bar)
                if len(store) > self._store_bars * 2:
                    keep = set(sorted(store)[-self._store_bars:])
                    for old in [k for k in store if k not in keep]:
                        store.pop(old, None)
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
            if not store:
                return None
            keys = sorted(store)
            if last_closed not in store:
                return None

            confirmed = (now_ms >= last_closed + bar_ms) or (keys[-1] > last_closed)
            if not confirmed:
                return None
            closed = [t for t in keys if t <= last_closed]
            if not closed or closed[-1] != last_closed:
                return None
            if len(closed) < min(limit, 100):
                return None
            bars = [store[t] for t in closed]
        df = pd.DataFrame(bars, columns=["t", "Open", "High", "Low", "Close", "Volume"])
        df["time"] = pd.to_datetime(df["t"], unit="ms", utc=True)
        df = df[["time", "Open", "High", "Low", "Close", "Volume"]]
        if limit and len(df) > limit:
            df = df.iloc[-limit:]
        return df.reset_index(drop=True)

    def stats(self):
        with self._lock:
            pairs = len(self._bars)
            total = sum(len(v) for v in self._bars.values())
        age = round(time.time() - self._last_msg_ts, 1) if self._last_msg_ts else None
        return {"connected": self._connected, "subs": self._sub_count,
                "pairs": pairs, "bars": total, "last_msg_age": age}
