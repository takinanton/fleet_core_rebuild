""
from __future__ import annotations

import json
import logging
import os
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Dict, List, Optional, Set, Tuple

import pandas as pd

from bot.config import PROJECT_ROOT, Settings

from bot.strategy_us29 import _estimate_tick, compute_indicators

log = logging.getLogger(__name__)

RestingKey = Tuple[str, str, str]

@dataclass
class RestingOrder:
    oid: int
    trigger_px: float
    limit_px: float
    placed_at: float = field(default_factory=time.time)

    sl_price: float = 0.0
    tp1_price: float = 0.0
    pivot_high: float = 0.0
    pivot_low: float = 0.0
    f1_dist: float = 0.0
    atr14: float = 0.0
    size: float = 0.0
    sl_dist_abs: float = 0.0

class RestingOrderManager:
    ""

    def __init__(self, registry_path: Optional[Path] = None):

        self._orders: Dict[RestingKey, RestingOrder] = {}
        self.dry_run: bool = False

        self._registry_path: Path = (
            registry_path
            if registry_path is not None
            else (PROJECT_ROOT / "data" / "resting_oids.json")
        )
        self._placed_oids: Set[int] = self._load_registry()

    def _load_registry(self) -> Set[int]:
        try:
            if self._registry_path.exists():
                raw = json.loads(self._registry_path.read_text(encoding="utf-8"))
                oids = {int(o) for o in (raw.get("oids", []) or [])}
                log.info(
                    "resting registry: loaded %d bot-own oid(s) from %s",
                    len(oids), self._registry_path,
                )
                return oids
        except Exception as e:

            log.warning("resting registry: load failed (%s) — starting empty", e)
        return set()

    def _save_registry(self) -> None:
        if getattr(self, "dry_run", False):
            return
        try:
            self._registry_path.parent.mkdir(parents=True, exist_ok=True)
            tmp = self._registry_path.with_suffix(".json.tmp")
            tmp.write_text(
                json.dumps({"oids": sorted(self._placed_oids)}), encoding="utf-8"
            )
            os.replace(tmp, self._registry_path)
        except Exception as e:
            log.warning("resting registry: save failed (%s) — in-memory only", e)

    def _register_oid(self, oid: int) -> None:
        try:
            oid_i = int(oid)
        except (TypeError, ValueError):
            return
        if oid_i not in self._placed_oids:
            self._placed_oids.add(oid_i)
            self._save_registry()

    def _unregister_oid(self, oid: int) -> None:
        try:
            oid_i = int(oid)
        except (TypeError, ValueError):
            return
        if oid_i in self._placed_oids:
            self._placed_oids.discard(oid_i)
            self._save_registry()

    def active_keys(self) -> set:
        return set(self._orders.keys())

    def get(self, key: RestingKey) -> Optional[RestingOrder]:
        return self._orders.get(key)

    def tracked_coins(self) -> set:
        ""
        return {k[0] for k in self._orders}

    def _compute_size(
        self,
        client,
        coin: str,
        trigger_px: float,
        sl_px: float,
        equity: float,
        snapshot_holder,
        settings: Settings,
    ) -> Tuple[float, float]:
        ""
        from bot.risk import compute_size

        if equity <= 0:
            return 0.0, 0.0

        try:
            meta = client.asset(coin)
            sz_decimals = meta.sz_decimals
            min_size = meta.min_size
        except Exception as e:
            log.debug("resting size: asset(%s) failed: %s", coin, e)
            return 0.0, 0.0

        liq_cap = None
        if snapshot_holder is not None:
            try:
                snap = snapshot_holder.current()
                if snap is not None:
                    profile = snap.get(coin)
                    if profile is not None:
                        liq_cap = settings.liq_size_cap_pct * profile.avg_1h_vol_usd
            except Exception:
                pass

        result = compute_size(
            entry_price=trigger_px,
            sl_price=sl_px,
            account_value=equity,
            settings=settings,
            sz_decimals=sz_decimals,
            liquidity_cap_notional=liq_cap,
        )
        if result is None or result.size < min_size:
            return 0.0, 0.0

        return result.size, result.risk_dollars

    def _place_resting(
        self,
        client,
        coin: str,
        tf: str,
        side: str,
        trigger_px: float,
        limit_px: float,
        sl_price: float,
        tp1_price: float,
        pivot_high: float,
        pivot_low: float,
        f1_dist: float,
        atr14: float,
        equity: float,
        snapshot_holder,
        settings: Settings,
    ) -> Optional[RestingOrder]:
        ""
        sz, risk_dollars = self._compute_size(
            client=client, coin=coin,
            trigger_px=trigger_px, sl_px=sl_price,
            equity=equity, snapshot_holder=snapshot_holder,
            settings=settings,
        )
        if sz <= 0:
            log.debug(
                "resting_place(%s %s %s): size=0 after compute — skip",
                coin, tf, side,
            )
            return None

        if getattr(self, "dry_run", False):
            log.info("[DRY-RUN] would PLACE resting %s %s %s sz=%.4f trig=%.6f lim=%.6f sl=%.6f", coin, tf, side, sz, trigger_px, limit_px, sl_price)
            return None
        is_buy = (side == "long")
        try:
            resp = client.resting_stop_limit(
                coin=coin,
                is_buy=is_buy,
                sz=sz,
                trigger_px=trigger_px,
                limit_px=limit_px,
            )
        except Exception as e:
            log.warning("resting_stop_limit(%s %s %s) failed: %s", coin, tf, side, e)
            return None
        try:
            sts = resp["response"]["data"]["statuses"]
            if sts and "resting" in sts[0]:
                oid = sts[0]["resting"].get("oid")
                if oid:
                    sl_dist_abs = abs(trigger_px - sl_price)

                    self._register_oid(int(oid))
                    return RestingOrder(
                        oid=int(oid),
                        trigger_px=trigger_px,
                        limit_px=limit_px,
                        sl_price=sl_price,
                        tp1_price=tp1_price,
                        pivot_high=pivot_high,
                        pivot_low=pivot_low,
                        f1_dist=f1_dist,
                        atr14=atr14,
                        size=sz,
                        sl_dist_abs=sl_dist_abs,
                    )
            if sts and "error" in sts[0]:
                log.warning("resting_stop_limit(%s) error: %s", coin, sts[0]["error"])
        except Exception as e:
            log.warning("resting_stop_limit(%s) response parse failed: %s", coin, e)
        return None

    def _cancel(self, client, coin: str, oid: int) -> None:
        if getattr(self, "dry_run", False):
            log.info("[DRY-RUN] would CANCEL resting %s oid=%s", coin, oid)
            return
        try:
            client.cancel_sl_order(coin, oid)
        except Exception as e:
            log.warning("cancel resting order %s oid=%s failed (harmless): %s", coin, oid, e)
        finally:

            self._unregister_oid(oid)

    def cancel_all_for_coin(self, client, coin: str) -> None:
        ""
        to_remove = [k for k in self._orders if k[0] == coin]
        for k in to_remove:
            ro = self._orders.pop(k)
            self._cancel(client, coin, ro.oid)
            log.debug("Cancelled resting order %s %s %s oid=%s", coin, k[1], k[2], ro.oid)

    def cancel_all(self, client) -> None:
        ""
        for k, ro in list(self._orders.items()):
            self._cancel(client, k[0], ro.oid)
        self._orders.clear()

    def startup_orphan_sweep(self, client, open_positions: dict) -> None:
        ""
        if not hasattr(client, "list_open_entry_trigger_orders"):
            log.debug("startup_orphan_sweep: client has no list_open_entry_trigger_orders — skip")
            return
        try:
            orphan_candidates = client.list_open_entry_trigger_orders()
        except Exception as e:
            log.warning("startup_orphan_sweep: list_open_entry_trigger_orders failed: %s", e)
            return

        if not orphan_candidates:
            log.info("startup_orphan_sweep: no open entry triggers on exchange")
            return

        try:
            exchange_positions = client.open_positions()
        except Exception as e:
            log.warning("startup_orphan_sweep: open_positions failed — aborting sweep: %s", e)
            return

        try:
            from bot.config import MANUAL_POSITION_PREFIXES, FOREIGN_SKIP_PREFIXES
        except Exception as _ce:

            log.error(
                "startup_orphan_sweep: prefix-fence import FAILED (%s) — skipping sweep "
                "(fail-safe: never cancel a possibly-manual entry trigger)", _ce,
            )
            return

        def _fenced_entry(_coin: str) -> bool:
            base = str(_coin).upper().replace("-PERP", "").replace("-USD", "")
            for _p in (MANUAL_POSITION_PREFIXES or ()):
                if _p and base.startswith(str(_p).upper()):
                    return True
            for _p in (FOREIGN_SKIP_PREFIXES or ()):
                if _p and base.startswith(str(_p).upper()):
                    return True
            return False

        cancelled = 0
        kept = 0
        fenced = 0
        for entry in orphan_candidates:
            coin = entry.get("coin", "")
            oid = entry.get("oid")
            if not coin or not oid:
                continue

            _is_bot_own = False
            try:
                _is_bot_own = int(oid) in self._placed_oids
            except (TypeError, ValueError):
                _is_bot_own = False
            if _is_bot_own:
                log.info(
                    "startup_orphan_sweep: cancelling BOT-OWN orphan entry trigger oid=%s %s "
                    "(in persisted registry — in-memory state lost on restart)", oid, coin,
                )
                self._cancel(client, coin, oid)
                cancelled += 1
                continue

            if _fenced_entry(coin):
                fenced += 1
                log.info(
                    "startup_orphan_sweep: keep oid=%s %s (manual/foreign prefix — fenced)", oid, coin,
                )
                continue

            if coin in exchange_positions or f"{coin}-USD" in exchange_positions:
                kept += 1
                log.debug(
                    "startup_orphan_sweep: keep oid=%d %s (position exists)", oid, coin,
                )
                continue

            log.info(
                "startup_orphan_sweep: cancelling orphan entry trigger oid=%d %s", oid, coin,
            )
            self._cancel(client, coin, oid)
            cancelled += 1

        log.info(
            "startup_orphan_sweep done: cancelled=%d kept=%d fenced=%d (from %d candidates)",
            cancelled, kept, fenced, len(orphan_candidates),
        )

    def refresh(
        self,
        coins: list,
        client,
        open_positions: dict,
        account_coins: set,
        settings: Settings,
        n_open: int,
        equity: float = 0.0,
        snapshot_holder=None,
    ) -> None:
        ""
        universe_symbols = {a.symbol for a in coins}

        from bot.config import TF_MS
        all_tfs = sorted(
            set(settings.working_tfs) | set(settings.short_enabled_tfs),
            key=lambda t: TF_MS.get(t, 0),
        )

        for key in list(self._orders.keys()):
            coin, tf, side = key
            ro = self._orders[key]
            should_cancel = (
                coin not in universe_symbols
                or coin in account_coins
                or coin in open_positions
                or n_open >= settings.max_concurrent
            )
            if should_cancel:
                self._cancel(client, coin, ro.oid)
                del self._orders[key]
                log.debug(
                    "Cancelled resting %s %s %s oid=%s (position/universe/cap)",
                    coin, tf, side, ro.oid,
                )

        if equity <= 0:
            log.debug("resting refresh: equity=%.2f — skip placement", equity)
            return

        for tf in all_tfs:
            do_long = tf in settings.working_tfs
            do_short = settings.short_enabled_for(tf)
            if not (do_long or do_short):
                continue

            lf = settings.get_tf_filters(tf)
            sf = settings.get_tf_short_filters(tf)

            for asset in coins:
                coin = asset.symbol

                if coin in account_coins or coin in open_positions:
                    continue
                if n_open >= settings.max_concurrent:
                    break

                try:
                    df = client.candles(coin, tf, limit=300)
                except Exception as e:
                    log.debug("resting candles(%s, %s) failed: %s", coin, tf, e)
                    continue
                min_k_required = max(lf.donchian_k, sf.donchian_k) + 2
                if df is None or len(df) < min_k_required:
                    continue
                try:
                    df = compute_indicators(df)
                except Exception:
                    continue

                i = len(df) - 1
                close_i = float(df["Close"].iloc[i])
                ema50_i = float(df["ema50"].iloc[i])
                ema20_i = float(df["ema20"].iloc[i])
                atr14_i = float(df["atr14"].iloc[i])
                tick = _estimate_tick(close_i)

                if do_long:
                    key: RestingKey = (coin, tf, "long")

                    if settings.require_ema50_up and close_i <= ema50_i:
                        if key in self._orders:
                            self._cancel(client, coin, self._orders[key].oid)
                            del self._orders[key]
                        continue

                    hh = float(df["High"].iloc[i - lf.donchian_k:i].max())
                    forming_trigger = hh + tick
                    limit_px = client.round_price(
                        coin, forming_trigger * (1 + settings.entry_limit_cap_pct)
                    )
                    forming_trigger = client.round_price(coin, forming_trigger)

                    if close_i > limit_px:
                        if key in self._orders:
                            self._cancel(client, coin, self._orders[key].oid)
                            del self._orders[key]
                        continue

                    existing = self._orders.get(key)
                    if existing is None:

                        if lf.f1 > 0 and atr14_i > 0:
                            f1_dist = (forming_trigger - ema20_i) / atr14_i
                            if f1_dist < lf.f1:
                                continue
                        else:
                            f1_dist = 0.0

                        ll = float(df["Low"].iloc[i - lf.donchian_k:i].min())
                        sl_px = client.round_price(coin, ll - tick)
                        if sl_px >= forming_trigger:
                            continue
                        sl_dist = forming_trigger - sl_px
                        sl_dist_pct = sl_dist / forming_trigger
                        max_sl = settings.tf_max_sl.get(tf, 0.10)
                        if sl_dist_pct < settings.min_sl_dist_pct or sl_dist_pct > max_sl:
                            continue
                        tp1 = forming_trigger + settings.raw_rr_target * sl_dist

                        ro = self._place_resting(
                            client, coin, tf, "long",
                            trigger_px=forming_trigger, limit_px=limit_px,
                            sl_price=sl_px, tp1_price=tp1,
                            pivot_high=hh, pivot_low=ll,
                            f1_dist=f1_dist, atr14=atr14_i,
                            equity=equity, snapshot_holder=snapshot_holder,
                            settings=settings,
                        )
                        if ro is not None:
                            self._orders[key] = ro
                            log.info(
                                "RESTING LONG %s %s: trigger=%.6f limit=%.6f sl=%.6f sz=%.4f oid=%s",
                                coin, tf, forming_trigger, limit_px, sl_px, ro.size, ro.oid,
                            )
                    else:

                        trigger_moved = abs(forming_trigger - existing.trigger_px) > tick * 0.5
                        if trigger_moved and forming_trigger > existing.trigger_px:

                            self._cancel(client, coin, existing.oid)
                            del self._orders[key]

                            ll = float(df["Low"].iloc[i - lf.donchian_k:i].min())
                            sl_px = client.round_price(coin, ll - tick)
                            if sl_px >= forming_trigger:
                                continue
                            sl_dist = forming_trigger - sl_px
                            sl_dist_pct = sl_dist / forming_trigger
                            if sl_dist_pct < settings.min_sl_dist_pct or sl_dist_pct > settings.tf_max_sl.get(tf, 0.10):
                                continue
                            tp1 = forming_trigger + settings.raw_rr_target * sl_dist
                            f1_dist = (forming_trigger - ema20_i) / atr14_i if atr14_i > 0 else 0.0

                            ro = self._place_resting(
                                client, coin, tf, "long",
                                trigger_px=forming_trigger, limit_px=limit_px,
                                sl_price=sl_px, tp1_price=tp1,
                                pivot_high=hh, pivot_low=ll,
                                f1_dist=f1_dist, atr14=atr14_i,
                                equity=equity, snapshot_holder=snapshot_holder,
                                settings=settings,
                            )
                            if ro is not None:
                                self._orders[key] = ro
                                log.info(
                                    "RESTING LONG re-price %s %s: trigger %.6f→%.6f sz=%.4f oid=%s",
                                    coin, tf, existing.trigger_px, forming_trigger, ro.size, ro.oid,
                                )

                if do_short:
                    key_s: RestingKey = (coin, tf, "short")
                    if settings.require_ema50_down and close_i >= ema50_i:
                        if key_s in self._orders:
                            self._cancel(client, coin, self._orders[key_s].oid)
                            del self._orders[key_s]
                        continue

                    ll_s = float(df["Low"].iloc[i - sf.donchian_k:i].min())
                    forming_trigger_s = ll_s - tick
                    limit_px_s = client.round_price(
                        coin, forming_trigger_s * (1 - settings.entry_limit_cap_pct)
                    )
                    forming_trigger_s = client.round_price(coin, forming_trigger_s)

                    if close_i < limit_px_s:
                        if key_s in self._orders:
                            self._cancel(client, coin, self._orders[key_s].oid)
                            del self._orders[key_s]
                        continue

                    existing_s = self._orders.get(key_s)
                    if existing_s is None:
                        if sf.f1 > 0 and atr14_i > 0:
                            f1_dist_s = (ema20_i - forming_trigger_s) / atr14_i
                            if f1_dist_s < sf.f1:
                                continue
                        else:
                            f1_dist_s = 0.0

                        hh_s = float(df["High"].iloc[i - sf.donchian_k:i].max())
                        sl_px_s = client.round_price(coin, hh_s + tick)
                        if sl_px_s <= forming_trigger_s:
                            continue
                        sl_dist_s = sl_px_s - forming_trigger_s
                        sl_dist_pct_s = sl_dist_s / abs(forming_trigger_s)
                        if sl_dist_pct_s < settings.min_sl_dist_pct or sl_dist_pct_s > settings.tf_max_sl.get(tf, 0.10):
                            continue
                        tp1_s = forming_trigger_s - settings.raw_rr_target * sl_dist_s

                        ro_s = self._place_resting(
                            client, coin, tf, "short",
                            trigger_px=forming_trigger_s, limit_px=limit_px_s,
                            sl_price=sl_px_s, tp1_price=tp1_s,
                            pivot_high=hh_s, pivot_low=ll_s,
                            f1_dist=f1_dist_s, atr14=atr14_i,
                            equity=equity, snapshot_holder=snapshot_holder,
                            settings=settings,
                        )
                        if ro_s is not None:
                            self._orders[key_s] = ro_s
                            log.info(
                                "RESTING SHORT %s %s: trigger=%.6f limit=%.6f sl=%.6f sz=%.4f oid=%s",
                                coin, tf, forming_trigger_s, limit_px_s, sl_px_s, ro_s.size, ro_s.oid,
                            )
                    else:

                        trigger_moved_s = abs(forming_trigger_s - existing_s.trigger_px) > tick * 0.5
                        if trigger_moved_s and forming_trigger_s < existing_s.trigger_px:
                            self._cancel(client, coin, existing_s.oid)
                            del self._orders[key_s]

                            hh_s = float(df["High"].iloc[i - sf.donchian_k:i].max())
                            sl_px_s = client.round_price(coin, hh_s + tick)
                            if sl_px_s <= forming_trigger_s:
                                continue
                            sl_dist_s = sl_px_s - forming_trigger_s
                            sl_dist_pct_s = sl_dist_s / abs(forming_trigger_s)
                            if sl_dist_pct_s < settings.min_sl_dist_pct or sl_dist_pct_s > settings.tf_max_sl.get(tf, 0.10):
                                continue
                            tp1_s = forming_trigger_s - settings.raw_rr_target * sl_dist_s
                            f1_dist_s = (ema20_i - forming_trigger_s) / atr14_i if atr14_i > 0 else 0.0

                            ro_s = self._place_resting(
                                client, coin, tf, "short",
                                trigger_px=forming_trigger_s, limit_px=limit_px_s,
                                sl_price=sl_px_s, tp1_price=tp1_s,
                                pivot_high=hh_s, pivot_low=ll_s,
                                f1_dist=f1_dist_s, atr14=atr14_i,
                                equity=equity, snapshot_holder=snapshot_holder,
                                settings=settings,
                            )
                            if ro_s is not None:
                                self._orders[key_s] = ro_s
                                log.info(
                                    "RESTING SHORT re-price %s %s: trigger %.6f→%.6f sz=%.4f oid=%s",
                                    coin, tf, existing_s.trigger_px, forming_trigger_s, ro_s.size, ro_s.oid,
                                )

    def detect_resting_fills(
        self,
        account_positions: dict,
        open_positions: dict,
    ) -> list:
        ""
        filled = []
        for key in list(self._orders.keys()):
            coin, tf, side = key

            pos_data = account_positions.get(coin) or account_positions.get(f"{coin}-USD")
            if pos_data is not None and coin not in open_positions:
                try:
                    szi = float(pos_data.get("szi", 0) or 0)
                    entry_px = float(pos_data.get("entryPx", 0) or 0)
                    if abs(szi) > 0 and entry_px > 0:

                        expected_long = (side == "long")
                        actual_long = (szi > 0)
                        if expected_long == actual_long:
                            filled.append((key, entry_px, abs(szi)))
                except Exception as e:
                    log.warning("detect_resting_fills parse error %s: %s", coin, e)
        return filled

    def consume_fill(self, key: RestingKey) -> Optional[RestingOrder]:
        ""
        return self._orders.pop(key, None)
