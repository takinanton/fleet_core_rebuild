""
from __future__ import annotations

import logging
import math
from dataclasses import dataclass
from typing import Optional

import numpy as np
import pandas as pd

from bot import us29_core

log = logging.getLogger(__name__)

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

_US29_BASE: dict = {
    "ems": us29_core.EMA_SLOW,
    "sl_lookback": us29_core.SWING_LB,
    "chandelier_mult": us29_core.CHANDELIER_ATR_MULT,
    "raw_rr_target": 1.618,
    "allow_long": True,
    "allow_short": False,
}

US29_TF_CONFIG: dict = {
    "1d": {**_US29_BASE},
    "4h": {**_US29_BASE},
}

def _bar_ts_ms(df: pd.DataFrame, i: int) -> int:
    try:
        return int(df["time"].iloc[i].value // 10**6)
    except Exception:
        try:
            return int(pd.Timestamp(df["time"].iloc[i]).value // 10**6)
        except Exception:
            return 0

def _build_signal(df: pd.DataFrame, coin: str, tf: str, cfg: dict, res: dict) -> Signal:
    i = res["signal_idx"]
    k = int(cfg["sl_lookback"])
    entry = float(res["entry_price"])
    sl = float(res["sl_price"])
    side = res["side"]
    sl_dist = abs(entry - sl)
    rr = float(cfg.get("raw_rr_target", 1.618) or 1.618)
    tp1 = entry + rr * sl_dist
    meta = res.get("meta", {})
    return Signal(
        coin=coin,
        tf=tf,
        side=side,
        trigger_price=entry,
        entry_price=entry,
        sl_price=sl,
        tp1_price=tp1,
        sl_dist_pct=sl_dist / entry if entry > 0 else 0.0,
        pivot_high=float(df["High"].iloc[max(0, i - (k - 1)):i + 1].max()),
        pivot_low=float(df["Low"].iloc[max(0, i - (k - 1)):i + 1].min()),
        bar_ts=_bar_ts_ms(df, i),
        atr14=float(meta.get("atr14", 0.0)),
        ema20=float(meta.get("ema_fast_i", 0.0)),
        f1_dist=float(meta.get("score", 0.0)),
    )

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
    cfg = US29_TF_CONFIG.get(tf)
    if cfg is None or not cfg.get("allow_long", True):
        return None
    if df is None or len(df) < int(cfg["ems"]) + 3:
        return None
    res = us29_core.scan_signal(df, {**cfg, "allow_short": False})
    if res is None:
        return None
    sig = _build_signal(df, coin, tf, cfg, res)
    log.info("US29 LONG %s %s: close=%.6f sl=%.6f (%.2f%%) score=%.4f atr=%.6f",
             coin, tf, sig.entry_price, sig.sl_price, sig.sl_dist_pct * 100,
             sig.f1_dist, sig.atr14)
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
        self._chandelier_mult = float(us29_core.CHANDELIER_ATR_MULT)

    @staticmethod
    def _bar_ts_ms(df: pd.DataFrame, i: int) -> int:
        try:
            return int(pd.Timestamp(df["time"].iloc[i]).value // 10**6)
        except Exception:
            return 0

    def _ensure_chandelier_state(self, pos: "Position", df: pd.DataFrame) -> None:
        ""
        if not hasattr(pos, "_us29_atr_e") or getattr(pos, "_us29_atr_e", None) is None \
                or float(getattr(pos, "_us29_atr_e", 0.0) or 0.0) <= 0:
            atr_e = us29_core.signal_bar_atr14(df) if df is not None and not df.empty else 0.0
            if not atr_e or atr_e <= 0:

                atr_e = max(pos.entry_price - pos.sl_initial, 0.0)
            pos._us29_atr_e = float(atr_e)
        if not hasattr(pos, "_us29_hh") or getattr(pos, "_us29_hh", None) is None:
            pos._us29_hh = float(pos.entry_price)

    def update_sl_on_new_bar(
        self,
        pos: Position,
        df: pd.DataFrame,
        enable_trail_after_tp: bool = True,
    ) -> tuple[Optional[float], Optional[str]]:
        ""
        if df is None or df.empty:
            return None, None
        i = len(df) - 1
        self._ensure_chandelier_state(pos, df)

        sl_dist = pos.entry_price - pos.sl_initial
        if sl_dist > 0:
            close_i = float(df["Close"].iloc[i])
            cur_r = (close_i - pos.entry_price) / sl_dist
            if cur_r >= self._max_run_r:
                log.info("MAX_RUN_R %s %s long @ %.6f", pos.coin, pos.tf, close_i)
                return None, "max_run_cap"

        cur_bar_ts = self._bar_ts_ms(df, i)
        entry_ts = int(getattr(pos, "_us29_entry_ts", 0) or 0)
        running_hh = float(getattr(pos, "_us29_hh", pos.entry_price) or pos.entry_price)

        hh_prior = running_hh
        if "High" in df and "time" in df and len(df) > 1:
            try:
                high = df["High"].to_numpy(dtype=float)

                ts = df["time"].to_numpy().astype("datetime64[ns]").astype("int64") // 10**6

                mask = ts < cur_bar_ts
                if entry_ts > 0:
                    mask = mask & (ts >= entry_ts)
                prior_highs = high[mask]
                prior_highs = prior_highs[np.isfinite(prior_highs)]
                if prior_highs.size:
                    hh_prior = max(hh_prior, float(np.nanmax(prior_highs)))
            except Exception:
                pass
        hh_prior = max(hh_prior, float(pos.entry_price))

        cand = us29_core.trail_stop(
            df, i, self._chandelier_mult, float(pos._us29_atr_e),
            side=pos.side, current_sl=pos.sl_current, hh=hh_prior,
        )
        new_sl = None
        if cand is not None and pos.side == "long" and cand > pos.sl_current:
            pos.sl_current = cand
            pos.trail_sl = cand
            new_sl = cand

        pos._us29_hh = max(running_hh, hh_prior)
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
