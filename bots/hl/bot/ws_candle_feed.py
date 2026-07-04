""
from __future__ import annotations

import json
import logging
import threading
import time

import pandas as pd

log = logging.getLogger(__name__)

WS_URL = "wss://api.hyperliquid.xyz/ws"
_TF_MS = {
    "1m": 60_000, "3m": 180_000, "5m": 300_000, "15m": 900_000, "30m": 1_800_000,
    "1h": 3_600_000, "2h": 7_200_000, "4h": 14_400_000, "8h": 28_800_000,
    "12h": 43_200_000, "1d": 86_400_000,
}

_SLOW_TF_FROM_4H = {"8h", "1d"}

class WsCandleFeed:
    def __init__(self, coins, intervals, store_bars: int = 320, ping_sec: float = 20.0):
        self._coins = list(dict.fromkeys(coins))
        self._intervals = [iv for iv in dict.fromkeys(intervals) if iv in _TF_MS]
        self._subs = [(c, i) for c in self._coins for i in self._intervals]
        self._store_bars = int(store_bars)
        self._ping_sec = float(ping_sec)
        self._bars: dict[tuple, dict] = {}
        self._final: dict[tuple, set] = {}
        self._lock = threading.RLock()
        self._ws = None
        self._stop = False
        self._connected = False
        self._last_msg_ts = 0.0
        self._sub_count = 0

        self._stale_after = 3.0 * self._ping_sec
        self._degraded = False

    def start(self):
        threading.Thread(target=self._run, name="ws-candle", daemon=True).start()
        threading.Thread(target=self._ping_loop, name="ws-candle-ping", daemon=True).start()

    def stop(self):
        self._stop = True
        try:
            if self._ws:
                self._ws.close()
        except Exception:
            pass

    def _run(self):
        import websocket
        backoff = 1.0
        while not self._stop:
            try:
                self._ws = websocket.WebSocketApp(
                    WS_URL,
                    on_open=self._on_open,
                    on_message=self._on_message,
                    on_close=self._on_close,
                    on_error=self._on_error,
                )
                self._ws.run_forever(ping_interval=0)
                backoff = 1.0
            except Exception as e:
                log.warning("ws-candle run_forever error: %s", e)
            self._connected = False
            if self._stop:
                break
            time.sleep(min(backoff, 30.0))
            backoff = min(backoff * 2.0, 30.0)

    def _ping_loop(self):
        while not self._stop:
            time.sleep(self._ping_sec)
            try:
                if self._ws and self._connected:
                    self._ws.send(json.dumps({"method": "ping"}))
            except Exception as e:

                log.warning("ws-candle ping send failed: %s — forcing reconnect", e)
                self._force_reconnect()
                continue

            if self._connected and self._last_msg_ts > 0:
                age = time.time() - self._last_msg_ts
                if age >= self._stale_after:
                    self._degraded = True
                    log.warning(
                        "ws-candle STALE: no WS message for %.0fs (>= %.0fs) — feed "
                        "degraded, scans fall back to throttled REST; forcing reconnect",
                        age, self._stale_after,
                    )
                    self._force_reconnect()

    def _force_reconnect(self):
        ""
        self._connected = False
        try:
            if self._ws:
                self._ws.close()
        except Exception as e:
            log.warning("ws-candle force-reconnect close failed: %s", e)

    def _on_open(self, ws):
        self._connected = True

        self._last_msg_ts = time.time()
        n = 0
        for (c, i) in self._subs:
            try:
                ws.send(json.dumps({"method": "subscribe",
                                    "subscription": {"type": "candle", "coin": c, "interval": i}}))
                n += 1
            except Exception as e:
                log.warning("ws-candle subscribe %s %s failed: %s", c, i, e)
        self._sub_count = n
        log.info("ws-candle connected, subscribed %d (coin,interval) pairs", n)

    def _on_close(self, ws, *a):
        self._connected = False

    def _on_error(self, ws, err):
        log.warning("ws-candle error: %s", err)

    def _on_message(self, ws, msg):
        self._last_msg_ts = time.time()
        if self._degraded:
            self._degraded = False
            log.info("ws-candle RECOVERED: WS messages flowing again after stale period")
        try:
            o = json.loads(msg)
        except Exception:
            return
        if o.get("channel") != "candle":
            return
        d = o.get("data") or {}
        try:
            s = d["s"]; i = d["i"]; t = int(d["t"]); t_end = int(d["T"])
            bar = [t, float(d["o"]), float(d["h"]), float(d["l"]), float(d["c"]), float(d["v"])]
        except (KeyError, ValueError, TypeError):
            return
        key = (s, i)
        now_ms = time.time() * 1000.0
        with self._lock:
            store = self._bars.setdefault(key, {})
            fin = self._final.setdefault(key, set())
            store[t] = bar
            if now_ms >= t_end:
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

            synth = None
            if last_closed not in store and interval in _SLOW_TF_FROM_4H:
                synth = self._agg_from_4h(coin, last_closed, bar_ms)
            if last_closed not in store and synth is None:
                return None
            keys = sorted(store) if synth is None else sorted(set(store) | {last_closed})

            confirmed = (now_ms >= last_closed + bar_ms) \
                or (fin is not None and last_closed in fin) or (keys[-1] > last_closed)
            if not confirmed:
                return None
            closed = [t for t in keys if t <= last_closed]
            if not closed or closed[-1] != last_closed:
                return None
            if len(closed) < min(limit, 100):
                return None
            bars = [(synth if (synth is not None and t == last_closed and t not in store)
                     else store[t]) for t in closed]
        df = pd.DataFrame(bars, columns=["t", "Open", "High", "Low", "Close", "Volume"])
        df["time"] = pd.to_datetime(df["t"], unit="ms", utc=True)
        df = df[["time", "Open", "High", "Low", "Close", "Volume"]]
        if limit and len(df) > limit:
            df = df.iloc[-limit:]
        return df.reset_index(drop=True)

    def _agg_from_4h(self, coin, slow_open_ts, bar_ms):
        ""
        step = _TF_MS.get("4h")
        if not step or bar_ms % step != 0:
            return None
        n = bar_ms // step
        store4 = self._bars.get((coin, "4h"))
        fin4 = self._final.get((coin, "4h"))
        if not store4 or not fin4:
            return None
        ts = [slow_open_ts + k * step for k in range(n)]
        for t in ts:
            if t not in store4 or t not in fin4:
                return None
        b = [store4[t] for t in ts]
        return [slow_open_ts, b[0][1], max(x[2] for x in b), min(x[3] for x in b),
                b[-1][4], sum(x[5] for x in b)]

    def stats(self):
        with self._lock:
            pairs = len(self._bars)
            total = sum(len(v) for v in self._bars.values())
            finals = sum(len(v) for v in self._final.values())
        age = round(time.time() - self._last_msg_ts, 1) if self._last_msg_ts else None
        return {"connected": self._connected, "subs": self._sub_count, "pairs": pairs,
                "bars": total, "final": finals, "last_msg_age": age,
                "degraded": self._degraded}
