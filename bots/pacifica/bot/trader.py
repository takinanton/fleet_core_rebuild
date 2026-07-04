""
from __future__ import annotations

import logging
import math
import time
from typing import Optional

from bot.config import FOREIGN_SKIP_PREFIXES, Settings
from bot.config import settings as _global_settings
from bot.journal import (
    close_trade,
    delete_pending,
    insert_pending,
    insert_rejected,
    insert_trade,
    mark_tp1_partial,
    open_trades,
    promote_pending,
    update_trade_sl,
    update_trade_sl_order,
    update_trade_tp_order,
)
from bot.liquidity import LiquiditySnapshot, SnapshotHolder
from bot.risk import SizeResult, check_concurrent_cap, check_mm_cap, compute_size
from bot.strategy_xnn import Position, PositionManager, Signal

log = logging.getLogger(__name__)

def _dry_block(what: str) -> bool:
    ""
    if _global_settings.dry_run:
        log.warning("[DRY-RUN] BLOCKED %s — no order sent", what)
        return True
    return False

_ENTRY_ABORT_COOLDOWN: dict = {}
ENTRY_ABORT_COOLDOWN_SEC = 900.0

_PHANTOM_MISS: dict = {}
PHANTOM_MISS_CLOSE_K = 3

def _register_entry_abort(coin: str) -> None:
    try:
        _ENTRY_ABORT_COOLDOWN[coin] = time.time() + ENTRY_ABORT_COOLDOWN_SEC
    except Exception:
        pass

def _in_entry_cooldown(coin: str) -> bool:
    until = _ENTRY_ABORT_COOLDOWN.get(coin, 0.0)
    if until and time.time() < until:
        return True
    if until:
        _ENTRY_ABORT_COOLDOWN.pop(coin, None)
    return False

def attempt_entry(
    signal: Signal,
    client,
    settings: Settings,
    universe_tiers: dict,
    bar_age_sec: float,
    snapshot_holder: SnapshotHolder,
) -> Optional[Position]:
    ""

    if _dry_block(f"attempt_entry({signal.coin} {signal.tf} {signal.side})"):
        return None

    bar_age_gate = settings.bar_age_gate_for(signal.tf)
    if bar_age_sec > bar_age_gate:
        reason = f"stale_signal: bar_age={bar_age_sec:.0f}s > {bar_age_gate}s (tf={signal.tf})"
        log.info("REJECT %s %s %s: %s", signal.coin, signal.tf, signal.side, reason)
        insert_rejected(
            coin=signal.coin, tf=signal.tf,
            trigger_price=signal.trigger_price,
            entry_price=signal.entry_price,
            sl_price=signal.sl_price,
            reason=reason,
            direction=signal.side,
        )
        return None

    tier = universe_tiers.get(signal.coin, 2)
    if tier not in (1, 2):
        reason = f"tier_excluded: TIER {tier}"
        _reject_and_log(signal, reason)
        return None

    try:
        equity = client.account_value()
    except Exception as e:
        log.error("account_value() failed: %s — skipping entry", e)
        return None

    if equity <= 0:
        _reject_and_log(signal, "equity_zero_or_negative")
        return None

    try:
        open_positions_exchange = client.open_positions()
        n_open = len(open_positions_exchange)
    except Exception as e:
        log.error("open_positions() failed: %s — skipping entry", e)
        return None

    allowed, reason = check_concurrent_cap(n_open, settings.max_concurrent)
    if not allowed:
        _reject_and_log(signal, reason)
        return None

    if FOREIGN_SKIP_PREFIXES and signal.coin.startswith(FOREIGN_SKIP_PREFIXES):
        _reject_and_log(signal, "foreign_prefix_skip: FOREIGN_SKIP_PREFIXES match")
        return None
    if (signal.coin in open_positions_exchange
            or f"{signal.coin}-USD" in open_positions_exchange):
        _reject_and_log(
            signal,
            "foreign_position_collision: exchange holds an untracked position on "
            "this coin (netted account) — refusing to enter",
        )
        return None

    try:
        meta = client.asset(signal.coin)
    except KeyError:
        _reject_and_log(signal, f"asset_not_found: {signal.coin}")
        return None

    _meta_max_lev = int(getattr(meta, "max_leverage", 0) or 0)
    eff_lev = min(settings.leverage, _meta_max_lev) if _meta_max_lev > 0 else settings.leverage
    if eff_lev < settings.leverage:
        log.info("%s: asset max_leverage=%dx < LEVERAGE=%dx — using %dx",
                 signal.coin, _meta_max_lev, settings.leverage, eff_lev)

    size_result = compute_size(
        entry_price=signal.entry_price,
        sl_price=signal.sl_price,
        account_value=equity,
        settings=settings,
        sz_decimals=meta.sz_decimals,
        leverage_eff=eff_lev,
    )
    if size_result is None:
        _reject_and_log(signal, "size_compute_failed: risk too small for min_size")
        return None

    target_notional = size_result.notional

    snapshot = snapshot_holder.current()
    liq_profile = snapshot.get(signal.coin) if snapshot is not None else None
    if liq_profile is None:

        from bot import liquidity_snapshot as _liq_snap_mod
        from bot.liquidity_snapshot import fetch_one
        liq_profile = snapshot_holder.fetch_inline(
            signal.coin, lambda: fetch_one(client, signal.coin),
        )
        if liq_profile is None:

            reason = getattr(_liq_snap_mod, "last_fetch_one_reject_reason", None) \
                or "liq_inline_fetch_failed"
            log.warning(
                "%s missing from snapshot and inline fetch failed — rejecting (%s)",
                signal.coin, reason,
            )
            _reject_and_log(signal, reason)
            return None
        log.info("%s patched into snapshot via inline fetch", signal.coin)

    liq_cap_notional = settings.liq_size_cap_pct * liq_profile.avg_1h_vol_usd
    final_notional = min(target_notional, liq_cap_notional)

    if final_notional < settings.liq_min_trade_usd:
        reason = (
            f"liq_below_min_trade: cap=${liq_cap_notional:.2f} < "
            f"min=${settings.liq_min_trade_usd:.2f} (1h_vol=${liq_profile.avg_1h_vol_usd:.0f})"
        )
        log.info("REJECT %s %s: %s", signal.coin, signal.tf, reason)
        _reject_and_log(signal, reason)
        return None

    if final_notional < target_notional:
        pct = 100.0 * final_notional / target_notional if target_notional > 0 else 0.0
        log.info(
            "%s liq-capped to %.1f%% of target ($%.0f/$%.0f, 1h_vol=$%.0f)",
            signal.coin, pct, final_notional, target_notional, liq_profile.avg_1h_vol_usd,
        )
        size_result = compute_size(
            entry_price=signal.entry_price,
            sl_price=signal.sl_price,
            account_value=equity,
            settings=settings,
            sz_decimals=meta.sz_decimals,
            liquidity_cap_notional=final_notional,
            leverage_eff=eff_lev,
        )
        if size_result is None:
            _reject_and_log(signal, "size_after_liq_cap_zero")
            return None

    _entry_px_ref = float(getattr(signal, "trigger_price", 0) or 0)
    _notional_usd = size_result.size * _entry_px_ref
    if _notional_usd < meta.min_size:
        reason = (
            f"below_min_notional: ${_notional_usd:.2f} (size={size_result.size}) < "
            f"venue_min=${meta.min_size} for {signal.coin}"
        )
        _reject_and_log(signal, reason)
        return None

    try:
        existing_margin_usd = client.margin_used_usd()
    except Exception as e:
        if open_positions_exchange:
            log.warning(
                "MM-cap fail-closed: margin_used_usd() failed with %d open position(s); "
                "refusing entry for %s: %s",
                len(open_positions_exchange), signal.coin, e,
            )
            _reject_and_log(signal, f"mm_cap_margin_read_failed: {e}")
            return None

        log.warning("margin_used_usd() failed but no open positions; treating existing margin as $0: %s", e)
        existing_margin_usd = 0.0
    mm_allowed, mm_reason = check_mm_cap(
        new_notional=size_result.notional,
        eff_lev=eff_lev,
        existing_margin_usd=existing_margin_usd,
        account_value=equity,
        mm_cap_pct=settings.mm_cap_pct,
    )
    if not mm_allowed:
        _reject_and_log(signal, mm_reason)
        return None

    if hasattr(client, "update_leverage"):
        _lev_resp = client.update_leverage(signal.coin, eff_lev)
        _lev_ok = _lev_resp is not None and (
            not isinstance(_lev_resp, dict) or _lev_resp.get("status") in (None, "ok")
        )
        if not _lev_ok:
            _reject_and_log(signal, f"leverage_set_failed: {eff_lev}x resp={_lev_resp}")
            return None

    _cap = settings.entry_limit_cap_pct
    if signal.side == "long":
        limit_px = signal.entry_price * (1 + _cap)
    else:
        limit_px = signal.entry_price * (1 - _cap)
    limit_px = client.round_price(signal.coin, limit_px)

    log.info(
        "ENTRY %s %s: trigger=%.6f entry=%.6f limit=%.6f sl=%.6f tp1=%.6f size=%s",
        signal.coin, signal.tf,
        signal.trigger_price, signal.entry_price, limit_px,
        signal.sl_price, signal.tp1_price, size_result.size,
    )

    is_long = (signal.side == "long")

    _is_crypto_leg = not signal.coin.startswith("xyz_")

    if _is_crypto_leg:

        if _in_entry_cooldown(signal.coin):
            log.info("Entry cooldown active for %s — skipping (recent post-fill abort)", signal.coin)
            insert_rejected(
                coin=signal.coin, tf=signal.tf,
                trigger_price=signal.trigger_price,
                entry_price=signal.entry_price,
                sl_price=signal.sl_price,
                reason="entry_cooldown_active",
                direction=signal.side,
            )
            return None

        _cap_g = settings.entry_limit_cap_pct
        _mk_g = client.mark_price(signal.coin) or 0.0
        if _mk_g > 0:
            _lo_g = signal.entry_price * (1 - _cap_g)
            _hi_g = signal.entry_price * (1 + _cap_g)
            if (is_long and _mk_g < _lo_g) or ((not is_long) and _mk_g > _hi_g):
                log.info("REJECT %s %s %s: breakout_invalidated mark=%.6f outside band [%.6f,%.6f]", signal.coin, signal.tf, signal.side, _mk_g, _lo_g, _hi_g)
                insert_rejected(coin=signal.coin, tf=signal.tf, trigger_price=signal.trigger_price, entry_price=signal.entry_price, sl_price=signal.sl_price, reason="breakout_invalidated", direction=signal.side)
                return None

        pending_id = insert_pending(
            coin=signal.coin, tf=signal.tf, direction=signal.side,
            entry_intended=signal.entry_price, sl_initial=signal.sl_price,
            tp1=signal.tp1_price, size=size_result.size,
            risk_dollars=size_result.risk_dollars, notional=size_result.notional,
        )
        log.info(
            "CRYPTO-MARKET-ENTRY %s %s: close=%.6f sl=%.6f tp1=%.6f size=%s slippage_cap=%.4f",
            signal.coin, signal.tf,
            signal.entry_price, signal.sl_price, signal.tp1_price,
            size_result.size, settings.entry_limit_cap_pct,
        )
        fill_result = _market_fill_crypto(
            client=client,
            coin=signal.coin,
            is_buy=is_long,
            size=size_result.size,
            limit_px=limit_px,
            min_fill_ratio=settings.min_fill_ratio,
        )
    else:

        try:
            _mark_now = client.mark_price(signal.coin)
        except Exception:
            _mark_now = 0.0
        if _mark_now and _mark_now > 0 and (
            (is_long and _mark_now > limit_px)
            or ((not is_long) and _mark_now < limit_px)
        ):
            log.info(
                "PRICE-GATE skip %s %s: mark %.6f past cap-limit %.6f (%s) — not chasing",
                signal.coin, signal.tf, _mark_now, limit_px, signal.side,
            )
            insert_rejected(
                coin=signal.coin, tf=signal.tf,
                trigger_price=signal.trigger_price,
                entry_price=signal.entry_price,
                sl_price=signal.sl_price,
                reason=f"price_gate_skip: mark {_mark_now:.6f} past cap-limit {limit_px:.6f} ({signal.side})",
                direction=signal.side,
            )
            return None

        pending_id = insert_pending(
            coin=signal.coin, tf=signal.tf, direction=signal.side,
            entry_intended=signal.entry_price, sl_initial=signal.sl_price,
            tp1=signal.tp1_price, size=size_result.size,
            risk_dollars=size_result.risk_dollars, notional=size_result.notional,
        )
        fill_result = _place_and_wait_fill(
            client=client,
            coin=signal.coin,
            is_buy=is_long,
            size=size_result.size,
            limit_px=limit_px,
            ttl_sec=settings.entry_limit_ttl_sec,
            min_fill_ratio=settings.min_fill_ratio,
            meta=meta,
        )

    if fill_result is None:
        delete_pending(pending_id)
        insert_rejected(
            coin=signal.coin, tf=signal.tf,
            trigger_price=signal.trigger_price,
            entry_price=signal.entry_price,
            sl_price=signal.sl_price,
            reason="entry_limit_unfilled: TTL expired or emergency close" if not _is_crypto_leg else "crypto_market_fill_failed: no fill or cap-breach",
            direction=signal.side,
        )
        return None

    actual_entry, filled_size = fill_result

    _slip = ((actual_entry - signal.entry_price) / signal.entry_price) if is_long \
        else ((signal.entry_price - actual_entry) / signal.entry_price)

    sl_to_place, _liq_action = ensure_sl_inside_liq(
        client=client, coin=signal.coin, side=signal.side,
        sl_px=signal.sl_price, size=filled_size,
    )
    if _liq_action not in ("no_position", "cross_account_safe", "already_safe", "dry_skip"):
        log.warning("SL liq-guard %s %s: action=%s sl %.6f→%.6f",
                    signal.coin, signal.tf, _liq_action, signal.sl_price, sl_to_place)

    sl_order_id = _place_sl_with_retry(
        client=client,
        coin=signal.coin,
        size=filled_size,
        sl_price=sl_to_place,
        side=signal.side,
    )

    if sl_order_id is not None and not _sl_inside_liq_ok(client, signal.coin, signal.side, sl_to_place):
        log.critical(
            "INVARIANT FAIL %s %s: SL %.6f still OUTSIDE liquidation after guard — "
            "emergency closing rather than hold an unprotected position",
            signal.coin, signal.tf, sl_to_place,
        )
        try:
            client.cancel_sl_order(signal.coin, sl_order_id)
        except Exception as e:
            log.warning("cancel SL after invariant-fail %s: %s", signal.coin, e)

        if _ensure_flat(client, signal.coin, is_buy_open=is_long, known_filled_sz=filled_size):
            delete_pending(pending_id)
        else:
            log.critical(
                "EMERGENCY CLOSE/PROTECT FAILED after invariant-fail %s — residual live; "
                "pending row id=%s KEPT (restart reconcile promotes it; untracked-protect "
                "sweep keeps re-protecting) — MANUAL REVIEW",
                signal.coin, pending_id,
            )
        insert_rejected(
            coin=signal.coin, tf=signal.tf,
            trigger_price=signal.trigger_price,
            entry_price=signal.entry_price,
            sl_price=signal.sl_price,
            reason=f"sl_outside_liquidation_invariant_fail (action={_liq_action})",
            direction=signal.side,
        )
        return None
    if sl_order_id is None:
        log.error(
            "SL placement FAILED 3x for %s %s — emergency closing naked position",
            signal.coin, signal.tf,
        )

        if _ensure_flat(client, signal.coin, is_buy_open=is_long, known_filled_sz=filled_size):
            delete_pending(pending_id)
        else:
            log.critical(
                "EMERGENCY CLOSE/PROTECT FAILED for %s — residual live after SL-fail abort; "
                "pending row id=%s KEPT (restart reconcile promotes it; untracked-protect "
                "sweep keeps re-protecting) — MANUAL INTERVENTION REQUIRED",
                signal.coin, pending_id,
            )
        insert_rejected(
            coin=signal.coin, tf=signal.tf,
            trigger_price=signal.trigger_price,
            entry_price=signal.entry_price,
            sl_price=signal.sl_price,
            reason="sl_placement_failed_3x_naked_position_closed",
            direction=signal.side,
        )
        return None

    promote_pending(
        pending_id,
        entry=actual_entry,
        size=filled_size,
        risk_dollars=size_result.risk_dollars,
        notional=filled_size * actual_entry,
        walk_slip_pct=_slip,
        notes=(
            f"f1_dist={signal.f1_dist:.2f} pivot_h={signal.pivot_high:.6f} "
            f"pivot_l={signal.pivot_low:.6f} liq_1h_vol=${liq_profile.avg_1h_vol_usd:.0f}"
        ),
    )
    trade_id = pending_id
    if sl_order_id:
        update_trade_sl_order(trade_id, sl_order_id)

    pos = Position(
        coin=signal.coin,
        tf=signal.tf,
        entry_price=actual_entry,
        sl_initial=signal.sl_price,
        sl_current=sl_to_place,
        tp1_price=signal.tp1_price,
        size=filled_size,
        bar_entry_idx=0,
        side=signal.side,
    )
    pos.__dict__["_trade_id"] = trade_id
    pos.__dict__["_sl_order_id"] = sl_order_id
    pos.__dict__["_orig_size"] = filled_size
    pos.__dict__["_tp1_frac"] = settings.tp1_partial_frac

    tp1_order_id = _place_tp1_partial(client, signal, filled_size, settings, meta)
    pos.__dict__["_tp1_order_id"] = tp1_order_id
    if tp1_order_id is not None and trade_id:
        update_trade_tp_order(trade_id, str(tp1_order_id))

    return pos

def ensure_sl_inside_liq(client, coin: str, side: str, sl_px: float, size: float):
    ""
    buf = getattr(_global_settings, "liq_sl_buffer_pct", 0.02)
    is_long = (side == "long")

    def _inside(sl: float, liq: float) -> bool:
        if liq is None or liq <= 0:
            return True
        return (sl > liq * (1.0 + buf)) if is_long else (sl < liq * (1.0 - buf))

    def _target_sl_edge(liq: float) -> float:

        return liq * (1.0 + buf) if is_long else liq * (1.0 - buf)

    if _dry_block(f"ensure_sl_inside_liq({coin} {side} sl={sl_px})"):
        return sl_px, "dry_skip"

    liq_info = None
    if hasattr(client, "position_liquidation"):
        try:
            liq_info = client.position_liquidation(coin)
        except Exception as e:
            log.warning("ensure_sl_inside_liq: position_liquidation(%s) threw: %s", coin, e)
            liq_info = None
    if liq_info is None:

        return sl_px, "no_position"

    liq_px = liq_info.get("liq_px")
    margin_mode = str(liq_info.get("margin_mode", "cross")).lower()

    if liq_px is None or liq_px <= 0:
        return sl_px, "cross_account_safe"

    if _inside(sl_px, liq_px):
        return sl_px, "already_safe"

    action_parts = []

    if margin_mode == "isolated" and hasattr(client, "add_isolated_margin"):
        for it in range(3):

            need_px = _target_sl_edge(liq_px)
            delta_px = abs(need_px - liq_px)

            add_usd = max(1.0, size * delta_px * 1.25)
            log.warning(
                "ensure_sl_inside_liq REMEDY-A %s %s iter=%d: liqPx=%.6f vs SL=%.6f "
                "(buf=%.4f) → add isolated margin $%.2f",
                coin, side, it + 1, liq_px, sl_px, buf, add_usd,
            )
            resp = client.add_isolated_margin(coin, add_usd)
            if resp is None:
                log.warning("ensure_sl_inside_liq REMEDY-A %s: add_isolated_margin failed "
                            "→ falling back to REMEDY-B clamp", coin)
                break
            action_parts.append("add_margin")

            try:
                liq_info = client.position_liquidation(coin)
            except Exception:
                liq_info = None
            if not liq_info:
                break
            new_liq = liq_info.get("liq_px")
            if new_liq is None or new_liq <= 0:

                return sl_px, "+".join(action_parts) or "cross_account_safe"
            liq_px = new_liq
            if _inside(sl_px, liq_px):
                log.info("ensure_sl_inside_liq REMEDY-A %s: SL %.6f now inside liqPx %.6f "
                         "(buf=%.4f) after %d top-up(s)", coin, sl_px, liq_px, buf, it + 1)
                return sl_px, "+".join(action_parts)

    edge = _target_sl_edge(liq_px)
    new_sl = max(sl_px, edge) if is_long else min(sl_px, edge)
    try:
        new_sl = client.round_price(coin, new_sl)
    except Exception:
        pass

    if not _inside(new_sl, liq_px):
        bump = liq_px * buf * 0.5
        new_sl = (new_sl + bump) if is_long else (new_sl - bump)
        try:
            new_sl = client.round_price(coin, new_sl)
        except Exception:
            pass
    action_parts.append("clamp")
    log.warning(
        "ensure_sl_inside_liq REMEDY-B CLAMP %s %s: liqPx=%.6f buf=%.4f "
        "old_sl=%.6f → new_sl=%.6f (SL was OUTSIDE liquidation)",
        coin, side, liq_px, buf, sl_px, new_sl,
    )
    return new_sl, "+".join(action_parts)

def _sl_inside_liq_ok(client, coin: str, side: str, sl_px: float) -> bool:
    ""
    if _global_settings.dry_run:
        return True
    buf = getattr(_global_settings, "liq_sl_buffer_pct", 0.02)
    if not hasattr(client, "position_liquidation"):
        return True
    try:
        info = client.position_liquidation(coin)
    except Exception:
        return True
    if not info:
        return True
    liq = info.get("liq_px")
    if liq is None or liq <= 0:
        return True
    return (sl_px > liq * (1.0 + buf)) if side == "long" else (sl_px < liq * (1.0 - buf))

def _place_sl_with_retry(
    client,
    coin: str,
    size: float,
    sl_price: float,
    attempts: int = 3,
    side: str = "long",
) -> Optional[int]:
    ""
    if _dry_block(f"trigger_sl({coin} sz={size} px={sl_price})"):
        return None
    is_buy_to_close = (side == "short")
    for attempt in range(attempts):
        try:
            resp = client.trigger_sl(coin=coin, is_buy=is_buy_to_close, sz=size, trigger_px=sl_price)
        except Exception as e:
            log.warning("SL placement attempt %d/%d exception for %s: %s",
                        attempt + 1, attempts, coin, e)
            time.sleep(0.5 * (attempt + 1))
            continue
        if resp.get("status") == "ok":
            try:
                statuses = resp["response"]["data"]["statuses"]
                if statuses and "resting" in statuses[0]:
                    return statuses[0]["resting"].get("oid")
            except Exception:
                pass
        log.warning("SL placement attempt %d/%d failed for %s: %s",
                    attempt + 1, attempts, coin, resp)
        time.sleep(0.5 * (attempt + 1))
    return None

def _sl_confirmed_live(client, coin: str, sl_order_id) -> bool:
    ""
    if not sl_order_id:
        return False
    try:
        resp = client._signed_request("GET", "/orders", "get_orders", {})
    except Exception as e:
        log.warning("SL-liveness GET threw for %s: %s — assuming live (stored oid=%s)", coin, e, sl_order_id)
        return True
    if not resp.get("success"):
        log.warning("SL-liveness GET not-ok for %s: %s — assuming live (stored oid=%s)",
                    coin, str(resp.get("error", resp))[:120], sl_order_id)
        return True
    for o in resp.get("data") or []:
        if o.get("symbol") != coin:
            continue
        if not o.get("reduce_only"):
            continue
        if "stop" not in (o.get("order_type") or "").lower():
            continue
        if str(o.get("order_id") or o.get("id")) == str(sl_order_id):
            return True
    return False

def _confirm_sl_live_poll(client, coin: str, sl_order_id, attempts: int = 4) -> bool:
    ""
    for i in range(attempts):
        if _sl_confirmed_live(client, coin, sl_order_id):
            return True
        time.sleep(0.75 * (i + 1))
    return False

def _parse_resting_oid(resp) -> Optional[int]:
    ""
    try:
        sts = resp["response"]["data"]["statuses"]
        if sts and "resting" in sts[0]:
            return sts[0]["resting"].get("oid")
    except Exception:
        pass
    return None

def _round_down_size(sz: float, sz_decimals: int) -> float:
    q = 10 ** int(sz_decimals)
    return math.floor(sz * q) / q

def _place_tp1_partial(client, signal: Signal, filled_size: float,
                       settings: Settings, meta) -> Optional[int]:
    ""
    frac = getattr(settings, "tp1_partial_frac", 0.5)
    if frac <= 0:
        return None
    try:
        tp_sz = _round_down_size(filled_size * frac, meta.sz_decimals)

        _tp_px_ref = float(getattr(signal, "tp1_price", 0) or 0)
        if tp_sz * _tp_px_ref < meta.min_size:
            log.info("TP1 partial %s: notional $%.2f (size %.8f) < venue_min $%s — trail-only",
                     signal.coin, tp_sz * _tp_px_ref, tp_sz, meta.min_size)
            return None
        tp_px = client.round_price(signal.coin, signal.tp1_price)
        resp = client.limit_reduce_only(
            coin=signal.coin,
            is_buy=(signal.side == "short"),
            sz=tp_sz, px=tp_px,
        )
        oid = _parse_resting_oid(resp)
        if oid is None:
            log.warning("TP1 partial %s not resting (%s) — trail-only",
                        signal.coin, str(resp)[:160])
        else:
            log.info("TP1 partial %s: %.8f @ %.6f oid=%s", signal.coin, tp_sz, tp_px, oid)
        return oid
    except Exception as e:
        log.warning("TP1 partial placement failed %s: %s — trail-only", signal.coin, e)
        return None

def _cancel_tp_if_any(client, pos: Position) -> None:
    ""
    tp_oid = pos.__dict__.get("_tp1_order_id")
    if not tp_oid:
        return
    try:
        client.cancel_sl_order(pos.coin, tp_oid)
    except Exception as e:
        log.warning("cancel TP1 limit failed %s oid=%s: %s", pos.coin, tp_oid, e)
    pos.__dict__["_tp1_order_id"] = None

def _handle_tp1_partial(client, pos: Position, remaining_size: float,
                        settings: Settings, trade_id) -> bool:
    ""
    is_long = (getattr(pos, "side", "long") == "long")
    be_buffer = settings.trail_after_tp_buffer_pct
    if is_long:
        new_sl = max(pos.sl_current, pos.entry_price * (1.0 - be_buffer))
    else:
        new_sl = min(pos.sl_current, pos.entry_price * (1.0 + be_buffer))

    log.info("TP1 PARTIAL filled %s %s (%s): size %.8f→%.8f, SL %.6f→BE %.6f",
             pos.coin, pos.tf, pos.side, pos.size, remaining_size, pos.sl_current, new_sl)

    pos.tp1_partial_done = True
    pos.tp1_hit = True
    pos.size = remaining_size
    pos.sl_current = new_sl
    pos.__dict__["_tp1_order_id"] = None

    old_sl_oid = pos.__dict__.get("_sl_order_id")
    if old_sl_oid:
        try:
            client.cancel_sl_order(pos.coin, old_sl_oid)
        except Exception as e:
            log.warning("cancel old SL after partial failed %s: %s", pos.coin, e)
    new_oid = _place_sl_with_retry(
        client=client, coin=pos.coin, size=remaining_size,
        sl_price=new_sl, side=getattr(pos, "side", "long"),
    )
    pos.__dict__["_sl_order_id"] = new_oid
    if trade_id:
        mark_tp1_partial(trade_id, pos.tp1_price, remaining_size, new_sl)
        if new_oid:
            update_trade_sl_order(trade_id, new_oid)
    if new_oid is None:
        log.error("Post-partial SL re-place FAILED %s %s — emergency closing remainder",
                  pos.coin, pos.tf)
        exit_px = client.mark_price(pos.coin) or new_sl
        _emergency_close(client, pos, exit_px, "post_partial_sl_failed", trade_id, None)
        return True
    return False

def _ensure_flat(client, coin: str, is_buy_open: bool, known_filled_sz: float = 0.0) -> bool:
    ""
    if _dry_block(f"_ensure_flat({coin})"):
        return True
    if known_filled_sz and known_filled_sz > 0:

        for _ in range(6):
            try:
                client.invalidate_positions_cache()
                _p = client.open_positions().get(coin)
            except Exception:
                _p = None
            if _p:
                break
            time.sleep(1.0)
    for _ in range(3):
        try:
            client.invalidate_positions_cache()
            pos = client.open_positions().get(coin)
        except Exception:
            pos = "?"
        if pos is None:
            return True
        client.market_close(coin)
        time.sleep(1.0)
    try:
        client.invalidate_positions_cache()
        pos = client.open_positions().get(coin)
    except Exception as e:

        log.error("_ensure_flat %s: final position read FAILED (%s) — cannot confirm flat", coin, e)
        return False
    if not pos:
        return True
    try:
        sz = abs(float(pos.get("szi", 0)))
        mark = client.mark_price(coin)
        if sz > 0 and mark > 0:
            trig = mark * 0.975 if is_buy_open else mark * 1.025
            client.trigger_sl(coin, is_buy=(not is_buy_open), sz=sz, trigger_px=trig)
            log.error("ABORTED ENTRY %s left residual %.6f after 3x market_close - placed protective SL @ ~%.4f", coin, sz, trig)
    except Exception as e:
        log.error("ABORTED ENTRY %s: FAILED to place protective SL on residual: %s", coin, e)
    return False

def _market_fill_crypto(
    client,
    coin: str,
    is_buy: bool,
    size: float,
    limit_px: float,
    min_fill_ratio: float,
) -> tuple | None:
    ""
    try:
        resp = client.market_open(coin=coin, is_buy=is_buy, sz=size)
    except Exception as e:
        log.error("CRYPTO-MARKET market_open(%s) exception: %s", coin, e)
        return None

    try:
        statuses = resp["response"]["data"]["statuses"]
        s = statuses[0] if statuses else {}
        if "error" in s:
            log.warning("CRYPTO-MARKET market_open(%s) error in status: %s", coin, s["error"])
            return None
        if "filled" in s:
            avg_px_str = s["filled"].get("avgPx", "0")
            avg_px = float(avg_px_str) if avg_px_str else 0.0
            total_sz_str = s["filled"].get("totalSz", "0")
            filled_sz = float(total_sz_str) if total_sz_str else size

            _breach = (avg_px > limit_px * 1.001) if is_buy else (avg_px < limit_px * 0.999)
            if avg_px > 0 and _breach:
                log.warning(
                    "CRYPTO-MARKET fill %.6f exceeds limit_px %.6f (cap breach) "
                    "for %s — treating as rejected, emergency-close",
                    avg_px, limit_px, coin,
                )
                _register_entry_abort(coin)
                _ensure_flat(client, coin, is_buy, known_filled_sz=filled_sz)
                return None

            fill_ratio = filled_sz / size if size > 0 else 0.0
            if fill_ratio < min_fill_ratio:
                log.warning(
                    "CRYPTO-MARKET partial fill %s: %.4f/%.4f (%.1f%% < %.0f%%) "
                    "— emergency close",
                    coin, filled_sz, size, fill_ratio * 100, min_fill_ratio * 100,
                )
                _register_entry_abort(coin)
                _ensure_flat(client, coin, is_buy, known_filled_sz=filled_sz)
                return None

            actual_px = avg_px if avg_px > 0 else limit_px
            slip_pct = 100.0 * (actual_px - limit_px) / limit_px if limit_px > 0 else 0.0
            log.info(
                "CRYPTO-MARKET fill %s: avg=%.6f sz=%.6f ratio=%.1f%% slip_vs_close_est=%.4f%%",
                coin, actual_px, filled_sz, fill_ratio * 100, slip_pct,
            )
            return actual_px, filled_sz
    except Exception as e:
        log.warning("CRYPTO-MARKET fill parse error for %s: %s — attempting phantom-fill confirm", coin, e)

    _confirmed_sz = 0.0
    _confirmed_entry_px = 0.0
    for _ in range(4):
        try:
            client.invalidate_positions_cache()
            _p = client.open_positions().get(coin)
        except Exception as _e2:
            log.warning("CRYPTO-MARKET open_positions() confirm failed for %s: %s", coin, _e2)
            _p = None
        if _p:
            _confirmed_sz = abs(float(_p.get("szi", 0) or 0))
            if _confirmed_sz > 0:
                try:
                    _confirmed_entry_px = float(_p.get("entryPx", 0) or 0)
                except (TypeError, ValueError):
                    _confirmed_entry_px = 0.0
                break
        time.sleep(1.0)
    if _confirmed_sz > 0:

        mark = client.mark_price(coin)
        px = mark if mark and mark > 0 else (
            _confirmed_entry_px if _confirmed_entry_px > 0 else limit_px)
        if not mark or mark <= 0:
            log.error(
                "CRYPTO-MARKET %s: mark_price unreadable (%.6f) after CONFIRMED fill — "
                "using %s=%.6f (position IS live, never treating as unfilled)",
                coin, mark or 0.0,
                "entryPx" if _confirmed_entry_px > 0 else "limit_px", px,
            )
        log.info(
            "CRYPTO-MARKET fill CONFIRMED via open_positions for %s: szi=%.6f @~%.6f "
            "(order response was unparseable — phantom-fill guard passed)",
            coin, _confirmed_sz, px,
        )
        return px, _confirmed_sz
    log.warning(
        "CRYPTO-MARKET no confirmed position for %s after unparseable response "
        "— treating as UNFILLED (phantom-fill avoided)",
        coin,
    )
    return None

def _place_and_wait_fill(
    client,
    coin: str,
    is_buy: bool,
    size: float,
    limit_px: float,
    ttl_sec: int,
    min_fill_ratio: float,
    meta,
) -> Optional[tuple[float, float]]:
    ""

    if _in_entry_cooldown(coin):
        log.info("Entry cooldown active for %s — skipping (recent post-fill abort)", coin)
        return None

    t_start = time.time()
    try:
        resp = client.market_open(coin=coin, is_buy=is_buy, sz=size)
    except Exception as e:
        log.error("market_open(%s) exception: %s", coin, e)
        return None

    try:
        statuses = resp["response"]["data"]["statuses"]
        s = statuses[0] if statuses else {}
        if "error" in s:
            log.warning("market_open(%s) error: %s", coin, s["error"])
            return None
        if "filled" in s:
            avg_px_str = s["filled"].get("avgPx", "0")
            avg_px = float(avg_px_str) if avg_px_str else 0.0
            total_sz_str = s["filled"].get("totalSz", "0")
            filled_sz = float(total_sz_str) if total_sz_str else size

            _breach = (avg_px > limit_px * 1.001) if is_buy else (avg_px < limit_px * 0.999)
            if avg_px > 0 and _breach:
                log.warning(
                    "Fill price %.6f exceeds limit_px %.6f (cap breach) — treating as rejected",
                    avg_px, limit_px,
                )
                _register_entry_abort(coin)
                _ensure_flat(client, coin, is_buy, known_filled_sz=filled_sz)
                return None

            fill_ratio = filled_sz / size if size > 0 else 0
            if fill_ratio < min_fill_ratio:
                log.warning(
                    "Partial fill %s: filled %.4f / %.4f (%.1f%% < %.0f%%) — emergency close",
                    coin, filled_sz, size, fill_ratio * 100, min_fill_ratio * 100,
                )
                _register_entry_abort(coin)
                _ensure_flat(client, coin, is_buy, known_filled_sz=filled_sz)
                return None

            actual_px = avg_px if avg_px > 0 else limit_px
            return actual_px, filled_sz
    except Exception as e:
        log.warning("Fill parse error for %s: %s", coin, e)

    _confirmed_sz = 0.0
    _confirmed_entry_px = 0.0
    for _ in range(4):
        try:
            client.invalidate_positions_cache()
            _p = client.open_positions().get(coin)
        except Exception as _e2:
            log.warning("open_positions() confirm failed for %s: %s", coin, _e2)
            _p = None
        if _p:
            _confirmed_sz = abs(float(_p.get("szi", 0) or 0))
            if _confirmed_sz > 0:
                try:
                    _confirmed_entry_px = float(_p.get("entryPx", 0) or 0)
                except (TypeError, ValueError):
                    _confirmed_entry_px = 0.0
                break
        time.sleep(1.0)
    if _confirmed_sz > 0:

        mark = client.mark_price(coin)
        px = mark if mark and mark > 0 else (
            _confirmed_entry_px if _confirmed_entry_px > 0 else limit_px)
        if not mark or mark <= 0:
            log.error(
                "%s: mark_price unreadable (%.6f) after CONFIRMED fill — using %s=%.6f "
                "(position IS live, never treating as unfilled)",
                coin, mark or 0.0,
                "entryPx" if _confirmed_entry_px > 0 else "limit_px", px,
            )
        log.info(
            "Fill CONFIRMED via open_positions for %s: szi=%.6f @~%.6f (order response was unparseable)",
            coin, _confirmed_sz, px,
        )
        return px, _confirmed_sz
    log.warning(
        "No confirmed position for %s after unparseable response — treating as UNFILLED (phantom-fill avoided)",
        coin,
    )
    return None

def manage_open_position(
    pos: Position,
    client,
    settings: Settings,
    position_manager: PositionManager,
    df_latest: dict,
) -> Optional[str]:
    ""

    if _dry_block(f"manage_open_position({pos.coin} {pos.tf})"):
        return None
    trade_id = pos.__dict__.get("_trade_id")
    sl_order_id = pos.__dict__.get("_sl_order_id")

    try:
        exchange_positions = client.open_positions()
        _live_read_ok = True
        _live_present = (pos.coin in exchange_positions
                         or f"{pos.coin}-USD" in exchange_positions)
    except Exception as e:
        log.warning("open_positions() read failed for %s: %s — presence UNKNOWN (no phantom decision)",
                    pos.coin, e)
        exchange_positions = {}
        _live_read_ok = False
        _live_present = None

    if _live_read_ok and not _live_present:
        _miss = _PHANTOM_MISS.get(pos.coin, 0) + 1
        _PHANTOM_MISS[pos.coin] = _miss
        if _miss < PHANTOM_MISS_CLOSE_K:
            log.info("phantom-guard: %s absent from live open_positions (miss %d/%d) — NOT healing, deferring",
                     pos.coin, _miss, PHANTOM_MISS_CLOSE_K)
            return None

        try:
            client.invalidate_positions_cache()
        except Exception:
            pass
        try:
            _final = client.open_positions()
        except Exception as e:
            log.warning("phantom-guard: %s final re-read failed (%s) — deferring auto-close", pos.coin, e)
            return None
        if pos.coin in _final or f"{pos.coin}-USD" in _final:
            log.info("phantom-guard: %s reappeared on final re-read — aborting auto-close, managing", pos.coin)
            exchange_positions = _final
            _live_present = True
            _PHANTOM_MISS.pop(pos.coin, None)
        else:
            log.error("phantom-guard: %s absent from live open_positions for %d consecutive ticks (and on "
                      "final re-read) — auto-closing stale DB row + cancelling orphan triggers (no position)",
                      pos.coin, PHANTOM_MISS_CLOSE_K)
            _real = _lookup_real_close_px(client, pos)
            if _real is not None:
                _cancel_tp_if_any(client, pos)
                _cancel_orphan_triggers(client, pos.coin)
                _record_close(trade_id=trade_id, pos=pos, exit_price=_real[0], exit_reason=_real[1])
                _PHANTOM_MISS.pop(pos.coin, None)
                log.warning("phantom-guard: %s REAL close via fills @%.6f (%s) — recorded TRUE exit, not phantom@mark",
                            pos.coin, _real[0], _real[1])
                return _real[1]
            _cancel_tp_if_any(client, pos)
            _cancel_orphan_triggers(client, pos.coin)
            exit_px = client.mark_price(pos.coin) or pos.sl_current
            _record_close(trade_id=trade_id, pos=pos, exit_price=exit_px,
                          exit_reason="phantom_no_exchange_position")
            _PHANTOM_MISS.pop(pos.coin, None)
            return "phantom_no_exchange_position"

    if _live_present:
        _PHANTOM_MISS.pop(pos.coin, None)

    tf = pos.tf
    df = df_latest.get(tf)
    if df is None or df.empty:
        return None

    if not _sl_confirmed_live(client, pos.coin, sl_order_id):

        heal_size = pos.size
        try:

            _ex = exchange_positions.get(pos.coin) or exchange_positions.get(f"{pos.coin}-USD")
            if _ex is not None:
                _live_sz = abs(float(_ex.get("szi", 0) or 0))
                if _live_sz > 0:
                    heal_size = _live_sz
        except Exception:
            pass

        _heal_side = getattr(pos, "side", "long")
        heal_sl, _heal_action = ensure_sl_inside_liq(
            client=client, coin=pos.coin, side=_heal_side,
            sl_px=pos.sl_current, size=heal_size,
        )
        log.warning(
            "Position %s %s (%s) has NO confirmed-live SL (stored oid=%s) — re-placing sz=%s at sl=%.6f (liq-guard=%s)",
            pos.coin, pos.tf, _heal_side, sl_order_id, heal_size, heal_sl, _heal_action,
        )
        if _heal_action == "no_position":
            log.info("SL-heal skip %s: liq-guard=no_position (gone) — defer to phantom-guard, NOT churning triggers", pos.coin)
            return None
        sl_order_id = _place_sl_with_retry(
            client=client,
            coin=pos.coin,
            size=heal_size,
            sl_price=heal_sl,
            side=_heal_side,
        )

        if sl_order_id is None or not _confirm_sl_live_poll(client, pos.coin, sl_order_id):
            log.error(
                "Position %s %s NAKED — SL re-place/confirm FAILED — emergency closing",
                pos.coin, pos.tf,
            )
            exit_px = client.mark_price(pos.coin) or pos.sl_current
            _emergency_close(client, pos, exit_px, "sl_replace_failed_naked", trade_id, sl_order_id)
            return "sl_replace_failed_naked"
        pos.__dict__["_sl_order_id"] = sl_order_id
        pos.sl_current = heal_sl
        if trade_id:
            update_trade_sl_order(trade_id, sl_order_id)
        log.info("Healed NAKED %s %s — SL oid=%s confirmed live on exchange", pos.coin, pos.tf, sl_order_id)

    if _live_read_ok and _live_present:
        try:
            ex = exchange_positions.get(pos.coin) or exchange_positions.get(f"{pos.coin}-USD")
            if ex is not None and not getattr(pos, "tp1_partial_done", False):
                cur_sz = abs(float(ex.get("szi", 0) or 0))
                orig_sz = pos.__dict__.get("_orig_size", pos.size)
                if cur_sz > 0 and orig_sz > 0 and cur_sz < orig_sz * 0.9:
                    if _handle_tp1_partial(client, pos, cur_sz, settings, trade_id):
                        return "post_partial_sl_failed"
        except Exception as e:
            log.warning("partial-fill check failed for %s: %s", pos.coin, e)

    sl_order_id = pos.__dict__.get("_sl_order_id")

    _STRAT_EXIT_PRECEDENCE = ("death_cross", "tp", "time_stop")

    new_sl, exit_reason = position_manager.update_sl_on_new_bar(
        pos=pos,
        df=df,
        enable_trail_after_tp=settings.enable_trail_after_tp,
    )

    def _close_on_reason(_reason: str) -> str:
        ""
        _side = getattr(pos, "side", "long")
        sl_dist_abs = abs(pos.entry_price - pos.sl_initial)
        if _reason == "max_run_cap":
            _exit_px = (pos.entry_price + settings.max_run_r * sl_dist_abs if _side == "long"
                        else pos.entry_price - settings.max_run_r * sl_dist_abs)
        elif _reason == "tp":
            _tp = float(getattr(pos, "tp1_price", 0.0) or 0.0)
            _exit_px = _tp if (_side == "long" and _tp > 0.0) else (
                pos.entry_price + settings.max_run_r * sl_dist_abs if _side == "long"
                else pos.entry_price - settings.max_run_r * sl_dist_abs)
        else:

            _exit_px = client.mark_price(pos.coin) or pos.sl_current
        _emergency_close(client, pos, _exit_px, _reason, trade_id, sl_order_id)
        return _reason

    if exit_reason in _STRAT_EXIT_PRECEDENCE:
        return _close_on_reason(exit_reason)

    sl_hit = position_manager.check_sl_hit(pos, df, settings.vstop_wick_check)
    if sl_hit is not None:
        exit_px, reason = sl_hit

        if reason == "wick_sl" and _wick_is_phantom(client, pos):
            log.warning(
                "wick_sl PHANTOM %s %s: bar-low pierced SL %.6f but live mark back inside -- "
                "NOT closing (exchange reduce-only SL rests; real breach caught next tick)",
                pos.coin, tf, pos.sl_current,
            )
        else:
            log.info("SL hit %s %s: reason=%s exit=%.6f", pos.coin, tf, reason, exit_px)
            _emergency_close(client, pos, exit_px, reason, trade_id, sl_order_id)
            return reason

    if exit_reason == "max_run_cap":
        return _close_on_reason("max_run_cap")

    is_long = (getattr(pos, "side", "long") == "long")

    sl_improved = new_sl is not None
    if sl_improved:
        _prev_sl = pos.sl_current

        target_sl, _trail_action = ensure_sl_inside_liq(
            client=client, coin=pos.coin, side=("long" if is_long else "short"),
            sl_px=new_sl, size=pos.size,
        )
        if _trail_action not in ("no_position", "cross_account_safe", "already_safe", "dry_skip"):
            log.warning("SL trail liq-guard %s %s: action=%s new_sl=%.6f → place=%.6f",
                        pos.coin, tf, _trail_action, new_sl, target_sl)

        if sl_order_id:
            client.cancel_sl_order(pos.coin, sl_order_id)

        new_sl_resp = client.trigger_sl(
            coin=pos.coin,
            is_buy=(not is_long),
            sz=pos.size,
            trigger_px=target_sl,
        )
        new_sl_oid = None
        try:
            sts = new_sl_resp["response"]["data"]["statuses"]
            if sts and "resting" in sts[0]:
                new_sl_oid = sts[0]["resting"].get("oid")
        except Exception:
            pass

        if new_sl_oid is not None and not _sl_inside_liq_ok(client, pos.coin, ("long" if is_long else "short"), target_sl):
            log.critical(
                "INVARIANT FAIL (trail) %s %s: SL %.6f OUTSIDE liquidation after guard — emergency closing",
                pos.coin, tf, target_sl,
            )
            try:
                client.cancel_sl_order(pos.coin, new_sl_oid)
            except Exception as e:
                log.warning("cancel SL after trail invariant-fail %s: %s", pos.coin, e)
            exit_px = client.mark_price(pos.coin) or target_sl
            _emergency_close(client, pos, exit_px, "sl_outside_liquidation_trail", trade_id, sl_order_id)
            return "sl_outside_liquidation_trail"

        pos.__dict__["_sl_order_id"] = new_sl_oid
        pos.sl_current = target_sl
        if trade_id:
            update_trade_sl(trade_id, target_sl)
            if new_sl_oid:
                update_trade_sl_order(trade_id, new_sl_oid)

        log.info("SL updated %s %s: %.6f → %.6f", pos.coin, tf, _prev_sl, target_sl)

    return None

def _wick_is_phantom(client, pos) -> bool:
    ""
    try:
        mk = client.mark_price(pos.coin)
    except Exception:
        return False
    if mk is None or float(mk) <= 0:
        return False
    mk = float(mk)
    sl = float(pos.sl_current)
    if getattr(pos, "side", "long") == "long":
        return mk > sl
    return mk < sl

def _emergency_close(client, pos: Position, exit_px: float, reason: str, trade_id, sl_order_id) -> None:
    ""
    if _dry_block(f"_emergency_close({pos.coin} reason={reason})"):
        return
    log.info("EMERGENCY CLOSE %s %s: reason=%s exit=%.6f", pos.coin, pos.tf, reason, exit_px)

    _cancel_tp_if_any(client, pos)

    flat = _ensure_flat(client, pos.coin, is_buy_open=(getattr(pos, "side", "long") == "long"))

    if sl_order_id:
        try:
            client.cancel_sl_order(pos.coin, sl_order_id)
        except Exception as e:
            log.warning("cancel_sl_order failed: %s", e)

    if flat:

        _real = _lookup_real_close_px(client, pos)
        _exit = _real[0] if _real is not None else exit_px
        if _real is not None and abs(_exit - exit_px) / max(abs(exit_px), 1e-9) > 0.01:
            log.warning(
                "EMERGENCY CLOSE %s: recorded REAL fill @%.6f (trigger ref was %.6f, reason=%s) "
                "-- DB exit/pnl/R from actual fill, not SL ref", pos.coin, _exit, exit_px, reason,
            )
        _record_close(trade_id, pos, _exit, reason)
    else:
        log.critical(
            "EMERGENCY CLOSE %s left residual after retries — protective SL placed; "
            "trade kept DB-open for restart recovery", pos.coin,
        )

def _cancel_orphan_triggers(client, coin: str) -> int:
    ""
    n = 0
    try:
        oids = client.list_open_sl_orders(coin) or []
    except Exception as e:
        log.warning("phantom-guard: orphan-trigger list failed for %s (%s) — skip cancel", coin, e)
        return 0
    for oid in oids:
        try:
            client.cancel_sl_order(coin, oid)
            n += 1
            log.warning("phantom-guard: cancelled orphan reduce-only trigger %s for %s (no live position)",
                        oid, coin)
        except Exception as e:
            log.warning("phantom-guard: cancel orphan trigger %s for %s failed: %s", oid, coin, e)
    return n

def _lookup_real_close_px(client, pos, sl_oid=None, tp_oid=None):
    ""
    try:
        fills = client.user_fills() or []
    except Exception:
        return None
    api = pos.coin.replace("xyz_", "xyz:") if str(pos.coin).startswith("xyz_") else pos.coin
    cl = [f for f in fills if str(f.get("coin", "")) == api and str(f.get("dir", "")).startswith("Close")]
    if not cl:
        return None
    cl.sort(key=lambda f: int(f.get("time", 0) or 0), reverse=True)
    target = abs(float(pos.size)); acc = 0.0; num = 0.0
    used_oids = set()
    for f in cl:
        sz = abs(float(f.get("sz", 0) or 0)); px = float(f.get("px", 0) or 0)
        if sz <= 0 or px <= 0:
            continue
        acc += sz; num += sz * px
        _o = f.get("oid")
        if _o not in (None, ""):
            used_oids.add(str(_o))
        if acc >= target * 0.95:
            break
    if acc <= 0:
        return None
    exit_px = num / acc
    sl_cur = float(getattr(pos, "sl_current", 0) or 0)
    sl_ini = float(getattr(pos, "sl_initial", 0) or 0)
    tp = float(getattr(pos, "tp1_price", 0) or 0)
    def _norm(x):
        return str(x) if x not in (None, "") else None
    slo = _norm(sl_oid) or _norm(pos.__dict__.get("_sl_order_id"))
    tpo = _norm(tp_oid) or _norm(pos.__dict__.get("_tp1_order_id"))
    reason = None
    if slo and slo in used_oids:
        reason = "trail_sl" if (sl_cur > 0 and sl_ini > 0 and abs(sl_cur - sl_ini) / sl_ini > 1e-6) else "sl"
    elif tpo and tpo in used_oids:
        reason = "tp"
    if reason is None:
        if sl_cur > 0 and abs(exit_px - sl_cur) / sl_cur < 0.01:
            reason = "trail_sl"
        elif sl_ini > 0 and abs(exit_px - sl_ini) / sl_ini < 0.01:
            reason = "sl"
        elif tp > 0 and abs(exit_px - tp) / tp < 0.01:
            reason = "tp"
    if reason is None:

        reason = "unknown_investigate"
        log.error("phantom-guard: %s close UNATTRIBUTED to our SL/TP (exit %.6f sl_cur %.6f "
                  "sl_ini %.6f tp %.6f oids %s) -- NOT labeling manual; keep root-causing",
                  pos.coin, exit_px, sl_cur, sl_ini, tp, sorted(used_oids))
    return (exit_px, reason)

def _record_close(trade_id, pos: Position, exit_price: float, exit_reason: str) -> None:
    if trade_id is None:
        return
    is_long = (getattr(pos, "side", "long") == "long")
    sl_dist = (pos.entry_price - pos.sl_initial) if is_long else (pos.sl_initial - pos.entry_price)

    def _r(px: float) -> float:
        if sl_dist <= 0:
            return 0.0
        return ((px - pos.entry_price) if is_long else (pos.entry_price - px)) / sl_dist

    def _pnl(px: float, sz: float) -> float:
        return ((px - pos.entry_price) if is_long else (pos.entry_price - px)) * sz

    if getattr(pos, "tp1_partial_done", False):

        frac = pos.__dict__.get("_tp1_frac", 0.5)
        rem_size = pos.size
        orig_size = rem_size / (1.0 - frac) if frac < 1.0 else rem_size
        booked_size = max(orig_size - rem_size, 0.0)
        pnl = _pnl(pos.tp1_price, booked_size) + _pnl(exit_price, rem_size)
        realized_r = frac * _r(pos.tp1_price) + (1.0 - frac) * _r(exit_price)
    else:
        pnl = _pnl(exit_price, pos.size)
        realized_r = _r(exit_price)

    close_trade(
        trade_id=trade_id,
        exit_price=exit_price,
        exit_reason=exit_reason,
        pnl_dollars=pnl,
        realized_r=realized_r,
    )

def _reject_and_log(signal: Signal, reason: str) -> None:
    log.info("REJECT %s %s %s: %s", signal.coin, signal.tf, signal.side, reason)
    insert_rejected(
        coin=signal.coin, tf=signal.tf,
        trigger_price=signal.trigger_price,
        entry_price=signal.entry_price,
        sl_price=signal.sl_price,
        reason=reason,
        direction=signal.side,
    )
