""
from __future__ import annotations

import logging
import os
import time
from typing import Dict, Optional

import pandas as pd
from bot.warmup_backfill import backfill_warmup

from bot.config import Settings, TF_MS, settings as global_settings

from bot import strategy_us29 as _strat_us29
from bot import strategy_donchian as _strat_donchian

from bot.strategy_us29 import Signal, compute_indicators
from bot.universe import AssetTier, REGIME_COINS

def _is_xyz(sym: str) -> bool:
    return isinstance(sym, str) and sym.startswith("xyz_")

def _strat_for(sym: str):
    ""
    return _strat_us29 if _is_xyz(sym) else _strat_donchian

def _min_signal_bars_for(sym: str) -> int:
    ""
    if _is_xyz(sym):
        return int(os.getenv("MIN_SIGNAL_BARS", "210"))
    return int(os.getenv("DONCHIAN_MIN_SIGNAL_BARS", str(_strat_donchian.WARMUP_BARS)))

SCAN_CANDLES_LIMIT = int(os.getenv("SCAN_CANDLES_LIMIT", "300"))

log = logging.getLogger(__name__)

class Scanner:
    ""

    def __init__(self, cfg: Settings):
        self.cfg = cfg
        self._last_bar_ts: Dict[str, int] = {}

    def _current_bar_start_ms(self, tf: str) -> int:
        ms = TF_MS.get(tf, 3_600_000)
        now_ms = int(time.time() * 1000)
        return (now_ms // ms) * ms

    def _prev_bar_start_ms(self, tf: str) -> int:
        ms = TF_MS.get(tf, 3_600_000)
        now_ms = int(time.time() * 1000)
        current_bar = (now_ms // ms) * ms
        return current_bar - ms

    def new_bar_closed(self, tf: str) -> bool:
        ""
        prev_bar = self._prev_bar_start_ms(tf)
        last_seen = self._last_bar_ts.get(tf, 0)
        if prev_bar > last_seen:
            self._last_bar_ts[tf] = prev_bar
            log.debug("New bar closed: tf=%s bar_start_ms=%d", tf, prev_bar)
            return True
        return False

    def _new_bar_available(self, tf: str) -> bool:
        ""
        return self._prev_bar_start_ms(tf) > self._last_bar_ts.get(tf, 0)

    def _commit_bar(self, tf: str) -> None:
        ""
        self._last_bar_ts[tf] = self._prev_bar_start_ms(tf)

    @staticmethod
    def _df_last_ts_ms(df) -> int:
        ""
        try:
            return int(pd.Timestamp(df["time"].iloc[-1]).value // 10**6)
        except Exception:
            return 0

    def bar_age_sec(self, tf: str) -> float:
        ""
        ms = TF_MS.get(tf, 3_600_000)
        now_ms = int(time.time() * 1000)
        current_bar_start = (now_ms // ms) * ms
        return (now_ms - current_bar_start) / 1000.0

    def scan_all_coins(
        self,
        coins: list[AssetTier],
        client,
        open_positions: dict,
        account_coins: Optional[set] = None,
        no_long_symbols: set | None = None,
        tfs: set | None = None,
        on_crypto_signal=None,
    ) -> list[Signal]:
        ""
        signals: list[Signal] = []
        s = self.cfg
        account_coins = account_coins or set()
        no_long = no_long_symbols or set()
        signaled_coins: set = set()

        all_scan_tfs = sorted(
            set(s.working_tfs) | set(s.short_enabled_tfs),
            key=lambda t: TF_MS.get(t, 0),
        )
        if tfs is not None:
            all_scan_tfs = [t for t in all_scan_tfs if t in tfs]

        for tf in all_scan_tfs:
            if not self._new_bar_available(tf):
                continue

            age_sec = self.bar_age_sec(tf)

            _delay = int(os.getenv("SCAN_BAR_DELAY_SEC", "0"))
            if _delay > 0 and age_sec < _delay:
                continue

            self._commit_bar(tf)

            gate = s.bar_age_gate_for(tf)
            if age_sec > gate:
                log.warning(
                    "Bar too stale for %s: age=%.0fs > gate=%ds — skipping scan",
                    tf, age_sec, gate,
                )
                continue

            _dropped_fail: list[str] = []

            do_long = tf in s.working_tfs
            do_short = s.short_enabled_for(tf)
            if not (do_long or do_short):
                continue

            lf = s.get_tf_filters(tf)
            sf = s.get_tf_short_filters(tf)
            log.info(
                "Scanning %d coins tf=%s (age=%.0fs) "
                "long=%s filt_thr[mindist_ema20=%.2f minRSI=%.1f volcap_usd=%.0f|0=off,NOT counts] short=%s filt_thr[mindist_ema20=%.2f maxRSI=%.1f volcap_usd=%.0f|0=off,NOT counts]",
                len(coins), tf, age_sec,
                do_long, lf.f1, lf.f2, lf.f3,
                do_short, sf.f1, sf.f2, sf.f3,
            )

            for asset in coins:
                sym = asset.symbol

                if getattr(asset, "note", "") in ("regime_indicator", "regime_indicator_forced") \
                        or sym in REGIME_COINS:
                    continue

                if sym in open_positions or sym in account_coins or sym in signaled_coins:
                    continue

                if not do_short:
                    if _is_xyz(sym):
                        if _strat_us29.US29_TF_CONFIG.get(tf) is None:
                            continue
                    elif tf not in _strat_donchian.DONCHIAN_TFS:
                        continue

                try:

                    _use_binance = (
                        not _is_xyz(sym)
                        and tf in ("8h",)
                        and hasattr(client, "binance_candles")
                    )
                    df = None
                    if _use_binance:
                        try:
                            df = client.binance_candles(sym, tf, limit=SCAN_CANDLES_LIMIT)
                        except Exception as _be:
                            log.debug("binance_candles(%s, %s) failed (%s) — falling back to HL", sym, tf, _be)
                            df = None
                    if df is None:
                        df = client.candles(sym, tf, limit=SCAN_CANDLES_LIMIT)
                except Exception as e:
                    log.warning("candles(%s, %s) failed: %s", sym, tf, e)
                    continue

                _pre_floor = min(100, _min_signal_bars_for(sym))
                if df is None or len(df) < _pre_floor:

                    if hasattr(client, "candles_in_fail_cache") and client.candles_in_fail_cache(sym, tf):
                        _dropped_fail.append(sym)
                        if not hasattr(self, "_scan_drop_logged"):
                            self._scan_drop_logged = set()
                        if (sym, tf) not in self._scan_drop_logged:
                            self._scan_drop_logged.add((sym, tf))
                            log.warning(
                                "SCAN-DROP %s %s: candles empty (429/fetch-exhausted, "
                                "fail-cached) — coin INVISIBLE to scan until cache clears",
                                sym, tf,
                            )
                    continue

                _min_sig_bars = _min_signal_bars_for(sym)
                df = backfill_warmup(df, sym, tf, _min_sig_bars)
                if len(df) < _min_sig_bars:
                    if not hasattr(self, "_parity_skipped"):
                        self._parity_skipped = set()
                    if (sym, tf) not in self._parity_skipped:
                        self._parity_skipped.add((sym, tf))
                        log.warning(
                            "PARITY SKIP %s %s: %d bars < %d (per-leg warmup floor) — "
                            "insufficient history; skipping until bars accrue (signal != bt "
                            "otherwise)",
                            sym, tf, len(df), _min_sig_bars,
                        )
                    continue

                _expected_ts = self._last_bar_ts.get(tf, 0)
                _last_ts = self._df_last_ts_ms(df)
                if _expected_ts and _last_ts and _last_ts < _expected_ts:
                    if hasattr(client, "invalidate_candles_cache"):
                        client.invalidate_candles_cache(sym, tf)
                        try:

                            _use_binance_rf = (
                                not _is_xyz(sym)
                                and tf in ("8h",)
                                and hasattr(client, "binance_candles")
                            )
                            df = None
                            if _use_binance_rf:
                                try:
                                    df = client.binance_candles(sym, tf, limit=SCAN_CANDLES_LIMIT)
                                except Exception as _be2:
                                    log.debug("binance_candles refetch(%s, %s) failed (%s) — HL fallback", sym, tf, _be2)
                                    df = None
                            if df is None:
                                df = client.candles(sym, tf, limit=SCAN_CANDLES_LIMIT)
                        except Exception as e:
                            log.warning("fresh refetch candles(%s, %s) failed: %s", sym, tf, e)
                            continue
                        _last_ts = self._df_last_ts_ms(df)

                    _refetch_floor = min(100, _min_signal_bars_for(sym))
                    if df is None or len(df) < _refetch_floor or (_last_ts and _last_ts < _expected_ts):
                        log.warning(
                            "STALE candles %s %s: last closed bar %s < expected %s "
                            "after forced refetch — skipping this bar (parity guard)",
                            sym, tf, _last_ts, _expected_ts,
                        )
                        continue

                strat = _strat_for(sym)

                try:
                    df = strat.compute_indicators(df)
                except Exception as e:
                    log.warning("compute_indicators(%s, %s) failed: %s", sym, tf, e)
                    continue

                signal = None
                if do_long and sym not in no_long:
                    signal = strat.scan_for_signal(
                        df=df, coin=sym, tf=tf,
                        donchian_k=lf.donchian_k,
                        raw_rr_target=s.raw_rr_target,
                        require_ema50_up=s.require_ema50_up,
                        f1_min_dist_ema20_atr=lf.f1,
                        f2_min_rsi14=lf.f2,
                        f3_max_dollar_vol_usd=lf.f3,
                        tf_max_sl=s.tf_max_sl,
                        min_sl_dist_pct=s.min_sl_dist_pct,
                    )
                if signal is None and do_short:
                    signal = strat.scan_for_short_signal(
                        df=df, coin=sym, tf=tf,
                        donchian_k=sf.donchian_k,
                        raw_rr_target=s.raw_rr_target,
                        require_ema50_down=s.require_ema50_down,
                        f1_min_dist_ema20_atr=sf.f1,
                        f2_max_rsi14=sf.f2,
                        f3_max_dollar_vol_usd=sf.f3,
                        tf_max_sl=s.tf_max_sl,
                        min_sl_dist_pct=s.min_sl_dist_pct,
                    )

                if signal is not None:
                    log.info(
                        "SIGNAL %s %s %s: trigger=%.6f sl=%.6f tp1=%.6f f1_val=%.2f",
                        sym, tf, signal.side, signal.trigger_price,
                        signal.sl_price, signal.tp1_price, signal.f1_dist,
                    )
                    signals.append(signal)
                    signaled_coins.add(sym)

                    if on_crypto_signal is not None and not _is_xyz(sym):
                        try:
                            on_crypto_signal(signal)
                        except Exception as _cbe:
                            log.error("on_crypto_signal(%s) callback error (entry may be lost): %s", sym, _cbe, exc_info=True)

            if _dropped_fail:
                log.error(
                    "SCAN COVERAGE GAP tf=%s: %d/%d coins dropped on candles fetch-failure "
                    "(429/exhausted) — NOT scanned this bar: %s",
                    tf, len(_dropped_fail), len(coins),
                    ",".join(sorted(_dropped_fail)[:20]) + ("…" if len(_dropped_fail) > 20 else ""),
                )

        return signals
