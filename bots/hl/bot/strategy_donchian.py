""
from __future__ import annotations

import logging
import math
from dataclasses import dataclass
from typing import Optional

import numpy as np
import pandas as pd

log = logging.getLogger(__name__)

DONCHIAN_N = 15
SL_BUFFER_PCT = 0.010

MIN_SL_DIST_PCT = 0.005
MAX_SL_DIST_PCT = 0.10
TP_R_MULTIPLE = 999.0

MAX_HOLD_BARS = 120
ATR_LEN = 14
CHANDELIER_ATR_MULT = 3.0

TRAIL_PIVOT_WINDOW = 2
TRAIL_VSTOP_BUFFER = 0.005

WARMUP_BARS = DONCHIAN_N + 5

import os as _os_tf
DONCHIAN_TFS: frozenset = frozenset(
    t.strip() for t in _os_tf.getenv("DONCHIAN_TFS", "8h").split(",") if t.strip()
) or frozenset({"8h"})

@dataclass
class Signal:

    coin: str
    tf: str
    side: str
    trigger_price: float
    entry_price: float
    sl_price: float
    tp1_price: float
    sl_dist_pct: float
    pivot_high: float
    pivot_low: float
    bar_ts: int
    atr14: float
    ema20: float
    f1_dist: float

@dataclass
class Position:

    coin: str
    tf: str
    entry_price: float
    sl_initial: float
    sl_current: float
    tp1_price: float
    size: float
    bar_entry_idx: int
    side: str = "long"
    tp1_hit: bool = False
    trail_sl: Optional[float] = None
    tp1_partial_done: bool = False

def compute_indicators(df: pd.DataFrame) -> pd.DataFrame:
    ""
    df = df.copy()
    close = df["Close"]
    high = df["High"]
    low = df["Low"]

    df["ema20"] = close.ewm(span=20, adjust=False).mean()
    df["ema50"] = close.ewm(span=50, adjust=False).mean()

    prev_close = close.shift(1)
    tr = pd.concat([
        high - low,
        (high - prev_close).abs(),
        (low - prev_close).abs(),
    ], axis=1).max(axis=1)
    df["atr14"] = tr.ewm(span=14, adjust=False).mean()

    return df

def _estimate_tick(price: float) -> float:
    ""
    if price <= 0:
        return 0.0001
    magnitude = 10 ** math.floor(math.log10(price))
    tick = magnitude * 0.0001
    return max(0.0001, min(tick, 0.01 * price))

def _wilder_atr(high: np.ndarray, low: np.ndarray, close: np.ndarray,
                length: int = ATR_LEN) -> np.ndarray:
    ""
    high = np.asarray(high, dtype=float)
    low = np.asarray(low, dtype=float)
    close = np.asarray(close, dtype=float)
    n = high.shape[0]
    atr = np.full(n, np.nan, dtype=float)
    if n == 0:
        return atr
    tr = np.empty(n, dtype=float)
    tr[0] = high[0] - low[0]
    for i in range(1, n):
        tr[i] = max(
            high[i] - low[i],
            abs(high[i] - close[i - 1]),
            abs(low[i] - close[i - 1]),
        )
    if n < length:
        return atr
    atr[length - 1] = float(np.mean(tr[0:length]))
    for i in range(length, n):
        atr[i] = (atr[i - 1] * (length - 1) + tr[i]) / length
    return atr

def _signal_bar_atr14(df: pd.DataFrame) -> float:
    ""
    if df is None or len(df) == 0:
        return 0.0
    h = df["High"].to_numpy(dtype=float)
    l = df["Low"].to_numpy(dtype=float)
    c = df["Close"].to_numpy(dtype=float)
    atr = _wilder_atr(h, l, c)
    last = float(atr[-1])
    if np.isfinite(last) and last > 0:
        return last
    tail = atr[-21:]
    med = float(np.nanmedian(tail)) if tail.size else np.nan
    if np.isfinite(med) and med > 0:
        return med
    return 0.0

def _bar_ts_ms(df: pd.DataFrame, i: int) -> int:
    try:
        return int(pd.Timestamp(df["time"].iloc[i]).value // 10**6)
    except Exception:
        return 0

def _trail_long_sl(
    lows: np.ndarray,
    up_to_idx: int,
    window: int,
    buffer_pct: float,
    current_sl: float,
) -> float:
    ""
    if up_to_idx < 2 * window:
        return current_sl
    max_pivot_idx = up_to_idx - window
    for k in range(max_pivot_idx, window - 1, -1):
        val = float(lows[k])
        is_piv = True
        for j in range(1, window + 1):
            if lows[k - j] <= val or lows[k + j] <= val:
                is_piv = False
                break
        if is_piv:
            proposed = val * (1.0 - buffer_pct)
            return max(proposed, current_sl)
    return current_sl

def scan_for_signal(
    df: pd.DataFrame,
    coin: str,
    tf: str,
    donchian_k: int,
    raw_rr_target: float,
    require_ema50_up: bool,
    f1_min_dist_ema20_atr: float,
    tf_max_sl: dict,
    min_sl_dist_pct: float,
    f2_min_rsi14: float = 0.0,
    f3_max_dollar_vol_usd: float = 0.0,
) -> Optional[Signal]:
    ""

    if tf not in DONCHIAN_TFS:
        return None
    n = int(donchian_k) if donchian_k and int(donchian_k) > 0 else DONCHIAN_N
    if df is None or len(df) < max(WARMUP_BARS, n + 3):
        return None

    high = df["High"].to_numpy(dtype=float)
    low = df["Low"].to_numpy(dtype=float)
    close = df["Close"].to_numpy(dtype=float)
    nb = close.shape[0]
    j = nb - 1
    if j - n < 0:
        return None

    h_window = high[j - n: j]
    l_window = low[j - n: j]
    if h_window.size == 0 or l_window.size == 0:
        return None
    h_n = float(np.nanmax(h_window))
    l_n = float(np.nanmin(l_window))
    entry = float(close[j])
    if not np.isfinite(h_n) or not np.isfinite(l_n) or not np.isfinite(entry) or entry <= 0:
        return None

    if entry <= h_n:
        return None

    sl_price = l_n * (1.0 - SL_BUFFER_PCT)
    if sl_price >= entry or sl_price <= 0:
        return None
    sl_dist_pct = (entry - sl_price) / entry
    if sl_dist_pct < MIN_SL_DIST_PCT:
        return None
    if sl_dist_pct > MAX_SL_DIST_PCT:
        return None

    sl_dist = entry - sl_price
    tp1 = entry + TP_R_MULTIPLE * sl_dist

    atr_e = _signal_bar_atr14(df)
    e20 = float(df["ema20"].iloc[j]) if "ema20" in df.columns else entry
    score = (entry - e20) / atr_e if atr_e and atr_e > 0 else 0.0

    sig = Signal(
        coin=coin,
        tf=tf,
        side="long",
        trigger_price=entry,
        entry_price=entry,
        sl_price=float(sl_price),
        tp1_price=float(tp1),
        sl_dist_pct=float(sl_dist_pct),
        pivot_high=h_n,
        pivot_low=l_n,
        bar_ts=_bar_ts_ms(df, j),
        atr14=float(atr_e),
        ema20=float(e20),
        f1_dist=float(score),
    )
    log.info(
        "DONCHIAN LONG %s %s: close=%.6f > upper=%.6f sl=%.6f (%.2f%%) tp=%.6f atr=%.6f",
        coin, tf, entry, h_n, sl_price, sl_dist_pct * 100, tp1, atr_e,
    )
    return sig

def scan_for_short_signal(
    df: pd.DataFrame,
    coin: str,
    tf: str,
    donchian_k: int,
    raw_rr_target: float,
    require_ema50_down: bool,
    f1_min_dist_ema20_atr: float,
    tf_max_sl: dict,
    min_sl_dist_pct: float,
    f2_max_rsi14: float = 0.0,
    f3_max_dollar_vol_usd: float = 0.0,
) -> Optional[Signal]:
    ""
    return None

class PositionManager:
    ""

    def __init__(
        self,
        be_buffer_pct: float,
        vstop_pivot_window: int,
        max_run_r: float,
        vstop_buffer_pct: float,
        tp1_partial_frac: float = 0.5,
    ):
        self._be_buffer = be_buffer_pct
        self._vstop_window = vstop_pivot_window
        self._vstop_buffer = vstop_buffer_pct
        self._max_run_r = max_run_r
        self._tp1_frac = tp1_partial_frac
        self._chandelier_mult = float(CHANDELIER_ATR_MULT)
        self._max_hold_bars = int(MAX_HOLD_BARS)
        self._tp_r_multiple = float(TP_R_MULTIPLE)

        self._trail_pivot_window = int(TRAIL_PIVOT_WINDOW)
        self._trail_vstop_buffer = float(TRAIL_VSTOP_BUFFER)

    @staticmethod
    def _bar_ts_ms(df: pd.DataFrame, i: int) -> int:
        try:
            return int(pd.Timestamp(df["time"].iloc[i]).value // 10**6)
        except Exception:
            return 0

    def _ensure_state(self, pos: "Position", df: pd.DataFrame) -> None:
        ""
        if not hasattr(pos, "_donch_atr_e") or getattr(pos, "_donch_atr_e", None) is None \
                or float(getattr(pos, "_donch_atr_e", 0.0) or 0.0) <= 0:
            atr_e = _signal_bar_atr14(df) if df is not None and not df.empty else 0.0
            if not atr_e or atr_e <= 0:
                atr_e = max(pos.entry_price - pos.sl_initial, 0.0)
            pos._donch_atr_e = float(atr_e)
        if not hasattr(pos, "_donch_hh") or getattr(pos, "_donch_hh", None) is None:
            pos._donch_hh = float(pos.entry_price)
        if not hasattr(pos, "_donch_bars") or getattr(pos, "_donch_bars", None) is None:
            pos._donch_bars = 0
        if not hasattr(pos, "_donch_entry_ts") or getattr(pos, "_donch_entry_ts", None) is None:
            pos._donch_entry_ts = 0
        if not hasattr(pos, "_donch_last_bar_ts"):
            pos._donch_last_bar_ts = 0

        if not hasattr(pos, "_donch_sl_staged"):
            pos._donch_sl_staged = None

    def is_entry_bar(self, pos: "Position", df: pd.DataFrame) -> bool:
        ""
        if df is None or df.empty:
            return False
        entry_ts = int(getattr(pos, "_donch_entry_ts", 0) or 0)
        if entry_ts <= 0:
            return False
        cur_bar_ts = self._bar_ts_ms(df, len(df) - 1)
        return cur_bar_ts == entry_ts

    def update_sl_on_new_bar(
        self,
        pos: Position,
        df: pd.DataFrame,
        enable_trail_after_tp: bool = True,
    ) -> tuple[Optional[float], Optional[str]]:
        ""
        if df is None or df.empty or pos.side != "long":
            return None, None
        i = len(df) - 1
        self._ensure_state(pos, df)

        cur_bar_ts = self._bar_ts_ms(df, i)
        last_folded = int(getattr(pos, "_donch_last_bar_ts", 0) or 0)
        new_bar = cur_bar_ts > last_folded

        entry_ts_guard = int(getattr(pos, "_donch_entry_ts", 0) or 0)
        if entry_ts_guard > 0 and cur_bar_ts == entry_ts_guard:
            if new_bar:
                pos._donch_last_bar_ts = cur_bar_ts
            return None, None

        close_i = float(df["Close"].iloc[i])
        high_i = float(df["High"].iloc[i])

        if new_bar:
            pos._donch_bars = int(getattr(pos, "_donch_bars", 0) or 0) + 1
        bars_held = int(getattr(pos, "_donch_bars", 0) or 0)
        entry_ts = int(getattr(pos, "_donch_entry_ts", 0) or 0)
        if entry_ts > 0 and "time" in df and len(df) > 0:
            try:
                ts = df["time"].to_numpy().astype("datetime64[ns]").astype("int64") // 10**6

                ts_held = int(((ts > entry_ts) & (ts <= cur_bar_ts)).sum())
                bars_held = max(bars_held, ts_held)
            except Exception:
                pass

        if bars_held - 1 >= self._max_hold_bars:
            return None, "time_stop"

        sl_dist = pos.entry_price - pos.sl_initial
        if sl_dist > 0:
            tp = pos.entry_price + self._tp_r_multiple * sl_dist
            if high_i >= tp:
                return None, "tp"

        new_sl = None

        if new_bar:
            staged = pos.__dict__.get("_donch_sl_staged")
            if staged is not None and float(staged) > float(pos.sl_current):
                pos.sl_current = float(staged)
                pos.trail_sl = float(staged)
                new_sl = float(staged)

        try:
            lows = df["Low"].to_numpy(dtype=float)
            cand = _trail_long_sl(
                lows,
                i - 1,
                self._trail_pivot_window,
                self._trail_vstop_buffer,
                float(pos.sl_current),
            )
            if np.isfinite(cand):
                prev_staged = pos.__dict__.get("_donch_sl_staged")

                stage_val = float(cand)
                if prev_staged is not None:
                    stage_val = max(stage_val, float(prev_staged))
                stage_val = max(stage_val, float(pos.sl_current))
                pos._donch_sl_staged = stage_val
        except Exception:
            pass

        if new_bar:
            pos._donch_last_bar_ts = cur_bar_ts
        return new_sl, None

    def apply_partial_be(self, pos: "Position") -> Optional[float]:
        ""
        if pos.side == "long":
            be = pos.entry_price * (1.0 - self._be_buffer)
            if be > pos.sl_current:
                pos.sl_current = be
                pos.trail_sl = be
                return be
        else:
            be = pos.entry_price * (1.0 + self._be_buffer)
            if be < pos.sl_current:
                pos.sl_current = be
                pos.trail_sl = be
                return be
        return None

    def check_sl_hit(
        self,
        pos: Position,
        df: pd.DataFrame,
        vstop_wick_check: bool,
    ) -> Optional[tuple[float, str]]:
        ""
        if df is None or df.empty:
            return None

        bar = df.iloc[-1]
        o = float(bar["Open"])
        h = float(bar["High"])
        l = float(bar["Low"])
        sl = pos.sl_current

        if pos.side == "long":
            if o < sl:
                return (o, "gap_through_sl")
            if vstop_wick_check and l <= sl:
                return (sl, "wick_sl")
        else:
            if o > sl:
                return (o, "gap_through_sl")
            if vstop_wick_check and h >= sl:
                return (sl, "wick_sl")

        return None
