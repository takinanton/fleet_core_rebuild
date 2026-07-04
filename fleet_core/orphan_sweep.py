""

import logging
import time

try:
    from bot.exchange_nado import TriggerClientUnavailable
except ImportError:
    TriggerClientUnavailable = None

_log = logging.getLogger(__name__)

DEBOUNCE_SEC = 180.0

def _variants(coin) -> set:
    ""
    if coin is None:
        return set()
    c = str(coin).upper()
    base = c.replace("-PERP", "").replace("-USD", "")
    return {c, base, f"{base}-USD", f"{base}-PERP"}

def _coin_present(coin, keys) -> bool:
    v = _variants(coin)
    for k in keys:
        if _variants(k) & v:
            return True
    return False

def _fenced(coin, db_open=None, bot_owned=None, oid=None, placed_oids=None) -> bool:
    ""
    v = _variants(coin)
    up = {str(x).upper() for x in v}

    try:
        from bot.config import FX_EXCLUDE
        if up & {str(x).upper() for x in FX_EXCLUDE}:
            return True
    except ImportError:
        pass
    except Exception as e:
        _log.critical("orphan-sweep: FX_EXCLUDE fence check BROKEN for %s (%s) — "
                      "fail-closed, treating as FENCED", coin, e)
        return True

    try:
        from bot.universe import UNIVERSE_SYMBOL_EXCLUDE
        if up & {str(x).upper() for x in UNIVERSE_SYMBOL_EXCLUDE}:
            return True
    except ImportError:
        pass
    except Exception as e:
        _log.critical("orphan-sweep: UNIVERSE_SYMBOL_EXCLUDE fence check BROKEN for %s (%s) — "
                      "fail-closed, treating as FENCED", coin, e)
        return True

    try:
        from bot.universe import _is_fx
        if _is_fx(coin):
            return True
    except ImportError:
        pass
    except Exception as e:
        _log.critical("orphan-sweep: _is_fx fence check BROKEN for %s (%s) — "
                      "fail-closed, treating as FENCED", coin, e)
        return True

    try:
        from bot.config import MANUAL_POSITION_PREFIXES
        if MANUAL_POSITION_PREFIXES:
            base = str(coin).upper().replace("-PERP", "").replace("-USD", "")
            _prefix_match = any(p and base.startswith(str(p).upper())
                                for p in MANUAL_POSITION_PREFIXES)
            if _prefix_match:
                if oid is not None and placed_oids is not None:

                    if str(oid) not in {str(x) for x in placed_oids}:
                        return True
                else:

                    _has_open_row = db_open is not None and _coin_present(coin, db_open)
                    _has_any_row = bot_owned is not None and _coin_present(coin, bot_owned)
                    if not (_has_open_row or _has_any_row):
                        return True
    except ImportError:
        pass
    except Exception as e:
        _log.error(
            "orphan-sweep MANUAL_POSITION_PREFIXES fence FAILED for %s (%s) — treating as "
            "FENCED (fail-safe); dead-fence guard, investigate import", coin, e,
        )
        return True

    try:
        from bot.config import FOREIGN_SKIP_PREFIXES
        if FOREIGN_SKIP_PREFIXES:
            base = str(coin).upper().replace("-PERP", "").replace("-USD", "")
            for p in FOREIGN_SKIP_PREFIXES:
                if p and base.startswith(str(p).upper()):
                    return True
    except ImportError:
        pass
    except Exception as e:
        _log.critical("orphan-sweep: FOREIGN_SKIP_PREFIXES fence check BROKEN for %s (%s) — "
                      "fail-closed, treating as FENCED", coin, e)
        return True
    return False

def sweep_orphan_triggers(client, open_positions, seen_state, log):
    ""

    if TriggerClientUnavailable is not None:
        try:
            triggers = client.list_reduce_only_triggers()
            client._orphan_enum_fail_streak = 0
        except TriggerClientUnavailable as e:

            n = getattr(client, "_orphan_enum_fail_streak", 0) + 1
            client._orphan_enum_fail_streak = n
            emit = log.critical if n >= 3 else log.error
            emit("orphan-sweep: trigger client STRUCTURALLY UNAVAILABLE (%d consec cycle(s)) — "
                 "SL/orphan safety sweep DISABLED and SL placement likely broken too: %s", n, e)
            return []
        except Exception as e:

            n = getattr(client, "_orphan_enum_fail_streak", 0) + 1
            client._orphan_enum_fail_streak = n
            if n >= 10:
                log.error("orphan-sweep: trigger enumeration FAILED %d consecutive cycles — safety "
                          "sweep effectively disabled (escalated from WARNING): %s", n, e)
            else:
                log.warning("orphan-sweep: trigger enumeration failed — skip cycle (%d): %s", n, e)
            return []
    else:
        try:
            triggers = client.list_reduce_only_triggers()
        except Exception as e:
            log.warning("orphan-sweep: trigger enumeration failed — skip cycle: %s", e)
            return []
    if not triggers:
        seen_state.clear()
        return []

    try:
        live_pos = client.open_positions()
    except Exception as e:
        log.warning("orphan-sweep: open_positions failed — skip cycle (fail-safe): %s", e)
        return []
    pos_keys = set(live_pos.keys())

    try:
        from bot.config import MANUAL_POSITION_PREFIXES as _manual_fence_defined
        _journal_history = True
    except ImportError:
        _journal_history = False
    if _journal_history:
        try:
            from bot.journal import coins_ever_traded, open_trades, oids_ever_placed
            db_open = {r["coin"] for r in open_trades()}
            bot_owned = coins_ever_traded()
            placed_oids = oids_ever_placed()
        except Exception as e:
            log.warning("orphan-sweep: open_trades read failed — skip cycle (fail-safe): %s", e)
            return []
    else:
        bot_owned = None
        placed_oids = None
        try:
            from bot.journal import open_trades
            db_open = {r["coin"] for r in open_trades()}
        except Exception as e:
            log.warning("orphan-sweep: open_trades read failed — skip cycle (fail-safe): %s", e)
            return []

    if not pos_keys and db_open:
        log.warning(
            "orphan-sweep: open_positions empty but %d DB-open row(s) — indeterminate, "
            "skip cycle (fail-safe)", len(db_open),
        )
        return []

    now = time.time()
    cancelled = []
    live_candidate_keys = set()
    for t in triggers:
        coin = t.get("coin")
        oid = t.get("oid")
        if coin is None or oid is None:
            continue
        if not (t.get("is_trigger") and t.get("reduce_only")):
            continue
        if _fenced(coin, db_open=db_open, bot_owned=bot_owned, oid=oid, placed_oids=placed_oids):
            continue
        if _coin_present(coin, pos_keys):
            continue
        if _coin_present(coin, open_positions.keys()):
            continue
        if _coin_present(coin, db_open):
            continue

        key = (str(coin).upper(), str(oid))
        live_candidate_keys.add(key)
        first = seen_state.get(key)
        if first is None:
            seen_state[key] = now
            log.info(
                "orphan-sweep: %s reduce-only trigger %s has NO position — defer %ds to confirm",
                coin, oid, int(DEBOUNCE_SEC),
            )
            continue
        if now - first < DEBOUNCE_SEC:
            continue

        log.warning(
            "ORPHAN-TRIGGER-SWEEP: cancelling reduce-only trigger coin=%s oid=%s "
            "(no position, sustained %ds)", coin, oid, int(now - first),
        )
        try:
            res = client.cancel_sl_order(coin, oid)
        except Exception as e:
            log.error("orphan-sweep: cancel_sl_order(%s,%s) raised: %s", coin, oid, e)
            continue

        gone = None
        try:
            after = client.list_reduce_only_triggers()
            gone = not any(str(x.get("oid")) == str(oid) for x in after)
        except Exception as e:
            log.warning("orphan-sweep: post-cancel verify failed for oid=%s: %s", oid, e)
        if gone is False:
            log.error(
                "ORPHAN-TRIGGER-SWEEP: cancel_sl_order(%s,%s) returned but trigger STILL "
                "resting — investigate (res=%s)", coin, oid, res,
            )
        else:
            log.warning("ORPHAN-TRIGGER-SWEEP: confirmed cancelled coin=%s oid=%s", coin, oid)
            cancelled.append((coin, oid))
            seen_state.pop(key, None)

    for k in list(seen_state.keys()):
        if k not in live_candidate_keys:
            seen_state.pop(k, None)
    return cancelled
