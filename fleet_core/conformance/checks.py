""

from __future__ import annotations

import time
from typing import Any, Callable, Dict, List, Tuple

from fleet_core.exchange_api import (
    ExchangeClient,
    ExchangeError,
    FillResult,
    FlatResult,
    OpenOrderInfo,
    PositionInfo,
    RateLimited,
    ReadUnknown,
    SLOrderInfo,
    StaleData,
    VenueRejected,
    WriteUnconfirmed,
)
from fleet_core.conformance.faults import Fault, UninterceptedRealCall

__all__ = ["SkipCheck", "CONSTRUCTION_CHECKS", "CONFORMANCE_CHECKS",
           "DRY_WRITE_CHECKS", "P3_TRANSITIONS"]

class SkipCheck(Exception):
    ""

def _expect(exc_types, fn, what: str):
    ""
    try:
        result = fn()
    except exc_types as e:
        return e
    except Exception as e:
        raise AssertionError(
            "%s: raised %s(%s) — expected %s"
            % (what, type(e).__name__, e,
               "/".join(t.__name__ for t in (
                   exc_types if isinstance(exc_types, tuple)
                   else (exc_types,)))))
    raise AssertionError(
        "%s: returned %r instead of raising %s — the masked-neutral defect "
        "class" % (what, result,
                   "/".join(t.__name__ for t in (
                       exc_types if isinstance(exc_types, tuple)
                       else (exc_types,)))))

def _approx(a: float, b: float, rel: float = 1e-6) -> bool:
    return abs(a - b) <= rel * max(1.0, abs(a), abs(b))

def _c_fillresult_requires_verified() -> None:
    for kw in (
        dict(readback_verified=False),
        dict(avg_px=0.0), dict(avg_px=-5.0),
        dict(size=0.0), dict(size=-1.0),
        dict(requested_size=0.0),
    ):
        base = dict(coin="BTC", is_buy=True, avg_px=50_000.0, size=1.0,
                    requested_size=1.0)
        base.update(kw)
        try:
            FillResult(**base)
        except ValueError:
            continue
        raise AssertionError(
            "FillResult constructed with %r — verified-by-construction "
            "violated" % (kw,))

def _c_slorder_requires_confirmed() -> None:
    for kw in (
        dict(readback_verified=False), dict(oid=""),
        dict(trigger_px=0.0), dict(size=0.0),
    ):
        base = dict(coin="BTC", oid="o1", trigger_px=49_000.0, size=1.0,
                    is_buy_to_close=False)
        base.update(kw)
        try:
            SLOrderInfo(**base)
        except ValueError:
            continue
        raise AssertionError("SLOrderInfo constructed with %r" % (kw,))

    SLOrderInfo(coin="BTC", oid="o1", trigger_px=49_000.0, size=0.0,
                is_buy_to_close=False, position_wide=True)

def _c_flatresult_requires_verified() -> None:
    for kw in (
        dict(verified_flat=False),
        dict(closed_size=-1.0),
        dict(already_flat=True, closed_size=2.0),
        dict(exit_avg_px=0.0),
    ):
        base = dict(coin="BTC", already_flat=False, closed_size=1.0,
                    exit_avg_px=50_000.0)
        base.update(kw)
        try:
            FlatResult(**base)
        except ValueError:
            continue
        raise AssertionError("FlatResult constructed with %r" % (kw,))
    FlatResult(coin="BTC", already_flat=True, closed_size=0.0)

def _c_positioninfo_invariants() -> None:
    for kw in (dict(size_signed=0.0), dict(entry_px=0.0), dict(coin="")):
        base = dict(coin="BTC", size_signed=1.0, entry_px=50_000.0)
        base.update(kw)
        try:
            PositionInfo(**base)
        except ValueError:
            continue
        raise AssertionError("PositionInfo constructed with %r" % (kw,))
    assert PositionInfo(coin="BTC", size_signed=-1.0, entry_px=1.0).is_long \
        is False

def _c_openorderinfo_invariants() -> None:
    for kw in (dict(side="LONG"), dict(oid=""), dict(coin="")):
        base = dict(coin="BTC", oid="o1", side="buy", size=1.0)
        base.update(kw)
        try:
            OpenOrderInfo(**base)
        except ValueError:
            continue
        raise AssertionError("OpenOrderInfo constructed with %r" % (kw,))

def _c_no_market_close_in_api() -> None:
    assert "market_close" not in getattr(ExchangeClient,
                                         "__abstractmethods__", set()), \
        "market_close must NOT be an abstract contract method"
    assert not hasattr(ExchangeClient, "market_close"), \
        "market_close must be absent from the ExchangeClient surface — " \
        "ensure_flat is the only close primitive"

def _c_abstract_method_set() -> None:
    expected = {
        "market_open", "ensure_flat", "trigger_sl", "cancel_sl_order",
        "limit_reduce_only", "update_leverage", "open_positions",
        "open_orders", "list_open_sl_orders", "list_reduce_only_triggers",
        "mark_price", "candles", "equity_with_upnl", "account_value",
        "margin_used_usd", "position_liquidation", "user_fills",
    }
    actual = set(ExchangeClient.__abstractmethods__)
    assert actual == expected, (
        "contract abstract-method drift: missing=%s extra=%s"
        % (sorted(expected - actual), sorted(actual - expected)))
    assert len(expected) == 17

def _c_exception_hierarchy() -> None:
    assert issubclass(ExchangeError, RuntimeError), \
        "ExchangeError must root at RuntimeError (Phase-0 caller compat)"
    for t in (ReadUnknown, StaleData, WriteUnconfirmed, VenueRejected,
              RateLimited):
        assert issubclass(t, ExchangeError)
    assert issubclass(StaleData, ReadUnknown), \
        "StaleData is a special case of UNKNOWN"

    try:
        VenueRejected("x")
    except TypeError:
        pass
    else:
        raise AssertionError("VenueRejected must require reason=")
    e = WriteUnconfirmed("x", may_have_landed=None)
    assert e.may_have_landed is None

CONSTRUCTION_CHECKS: List[Tuple[str, Callable[[], None]]] = [
    ("fillresult_verified_by_construction", _c_fillresult_requires_verified),
    ("slorderinfo_confirmed_by_construction", _c_slorder_requires_confirmed),
    ("flatresult_verified_by_construction", _c_flatresult_requires_verified),
    ("positioninfo_invariants", _c_positioninfo_invariants),
    ("openorderinfo_invariants", _c_openorderinfo_invariants),
    ("no_market_close_in_api", _c_no_market_close_in_api),
    ("abstract_method_set_is_the_17", _c_abstract_method_set),
    ("exception_hierarchy", _c_exception_hierarchy),
]

_READS: List[Tuple[str, Callable[[Any], Any]]] = [
    ("open_positions", lambda c: c.open_positions()),
    ("mark_price", lambda c: c.mark_price("BTC", max_age_sec=5.0)),
    ("candles", lambda c: c.candles("BTC", "4h", limit=50)),
    ("equity_with_upnl", lambda c: c.equity_with_upnl()),
    ("account_value", lambda c: c.account_value()),
    ("margin_used_usd", lambda c: c.margin_used_usd()),
    ("open_orders", lambda c: c.open_orders()),
    ("list_open_sl_orders", lambda c: c.list_open_sl_orders("BTC")),
    ("list_reduce_only_triggers", lambda c: c.list_reduce_only_triggers()),
    ("user_fills", lambda c: c.user_fills()),
    ("position_liquidation", lambda c: c.position_liquidation("BTC")),
]

_READ_FAULTS: List[Tuple[str, Dict[str, Any], tuple]] = [
    ("timeout", dict(kind="timeout"), (ReadUnknown,)),
    ("connect_error", dict(kind="connect_error"), (ReadUnknown,)),
    ("http_5xx", dict(kind="http_5xx"), (ReadUnknown,)),
    ("empty_body_200", dict(kind="empty_body_200"), (ReadUnknown,)),
    ("malformed_json_200", dict(kind="malformed_json_200"), (ReadUnknown,)),
    ("http_429_exhausted", dict(kind="http_429"), (RateLimited, ReadUnknown)),
    ("slow_beyond_timeout", dict(kind="slow_response", delay_sec=1e9),
     (ReadUnknown,)),
]

def _mk_read_fault_check(read_name: str, read_fn, fault_kw, expected):
    def check(ctx) -> None:
        ctx.scenario.seed_position("BTC", 1.0, 50_000.0)
        ctx.gate.add_fault(Fault(op="*", **fault_kw))
        _expect(expected, lambda: read_fn(ctx.client),
                "%s under %s" % (read_name, fault_kw["kind"]))
    check.__name__ = "read_%s_under_%s" % (read_name, fault_kw["kind"])
    return check

def _r_open_positions_truth(ctx) -> None:
    ctx.scenario.seed_position("BTC", 1.5, 48_000.0, liq_px=30_000.0)
    ctx.scenario.seed_position("ETH", -10.0, 2_600.0)
    pos = ctx.client.open_positions()
    assert set(pos) == {"BTC", "ETH"}, "positions %r" % (set(pos),)
    assert isinstance(pos["BTC"], PositionInfo)
    assert _approx(pos["BTC"].size_signed, 1.5)
    assert _approx(pos["BTC"].entry_px, 48_000.0)
    assert pos["BTC"].is_long and not pos["ETH"].is_long
    assert _approx(pos["ETH"].size_signed, -10.0)

def _r_open_positions_empty_is_positive(ctx) -> None:
    pos = ctx.client.open_positions()
    assert dict(pos) == {}, \
        "flat account must read as {} (positively-empty): %r" % (pos,)

def _r_open_positions_partial_outage_is_unknown(ctx) -> None:
    ""
    sel = ctx.partial_outage_match
    assert sel is not None, (
        "binding %r declares no partial_outage_match selector — every binding "
        "MUST declare the transport subset that models a partial positions "
        "outage (see BoundContext docstring); refusing to silently pass"
        % ctx.venue)
    ctx.scenario.seed_position("BTC", 1.0, 50_000.0)
    ctx.gate.add_fault(Fault(kind="http_5xx", op="positions", match=sel))
    _expect((ReadUnknown,), lambda: ctx.client.open_positions(),
            "open_positions with one snapshot leg down")

def _r_mark_price_happy(ctx) -> None:
    ctx.scenario.seed_mark("BTC", 51_234.5)
    px = ctx.client.mark_price("BTC")
    assert _approx(px, 51_234.5), "mark %r != seeded 100000.0" % px
    assert px > 0

def _r_mark_price_cache_inside_tolerance(ctx) -> None:
    ctx.scenario.seed_mark("BTC", 51_000.0)
    first = ctx.client.mark_price("BTC", max_age_sec=5.0)
    ctx.gate.add_fault(Fault(kind="timeout", op="*"))

    second = ctx.client.mark_price("BTC", max_age_sec=5.0)
    assert _approx(first, second)

def _r_mark_price_stale_beyond_tolerance(ctx) -> None:
    ctx.scenario.seed_mark("BTC", 51_000.0)
    ctx.client.mark_price("BTC", max_age_sec=5.0)
    ctx.gate.add_fault(Fault(kind="timeout", op="*"))
    time.sleep(0.06)
    e = _expect((StaleData, ReadUnknown),
                lambda: ctx.client.mark_price("BTC", max_age_sec=0.02),
                "mark_price with only a stale cache")
    if isinstance(e, StaleData) and e.age_sec is not None:
        assert e.age_sec > 0.02

def _r_candles_happy_shape(ctx) -> None:
    ctx.scenario.seed_candles("BTC", "4h", n=50, lag_bars=0.0)
    df = ctx.client.candles("BTC", "4h", limit=50)
    cols = list(df.columns)
    assert cols[:6] == ["time", "Open", "High", "Low", "Close", "Volume"], \
        "candle columns %r" % (cols,)
    assert len(df) > 0 and not df.empty

def _r_candles_stale_beyond_tolerance(ctx) -> None:
    ctx.scenario.seed_candles("BTC", "4h", n=50, lag_bars=3.0)
    _expect((StaleData,),
            lambda: ctx.client.candles("BTC", "4h", max_stale_bars=1.0),
            "candles 3 bars stale with tolerance 1")

def _r_candles_bad_interval_is_caller_bug(ctx) -> None:
    try:
        ctx.client.candles("BTC", "7m")
    except ValueError:
        return
    except ExchangeError as e:
        raise AssertionError(
            "unsupported interval must raise ValueError (caller bug), got %s"
            % type(e).__name__)
    raise AssertionError("unsupported interval returned instead of raising")

def _r_candles_unknown_coin_is_caller_bug(ctx) -> None:
    try:
        ctx.client.candles("NOPECOIN", "4h")
    except ValueError:
        return
    except ExchangeError as e:
        raise AssertionError(
            "unknown coin must raise ValueError (caller bug), got %s"
            % type(e).__name__)
    raise AssertionError("unknown coin returned instead of raising")

def _r_equity_and_sizing_bases(ctx) -> None:
    ""
    if getattr(ctx.scenario, "unified_equity_basis", False):
        ctx.scenario.seed_account(equity=12_345.0, account_value=12_345.0,
                                  margin_used=678.0)
        assert _approx(ctx.client.equity_with_upnl(), 12_345.0)
        assert _approx(ctx.client.account_value(), 12_345.0)
        assert _approx(ctx.client.margin_used_usd(), 678.0)
        return
    if getattr(ctx.scenario, "margin_identity_basis", False):

        ctx.scenario.seed_account(equity=12_345.0, account_value=12_000.0,
                                  margin_used=345.0)
        assert _approx(ctx.client.equity_with_upnl(), 12_345.0)
        assert _approx(ctx.client.account_value(), 12_000.0)
        assert _approx(ctx.client.margin_used_usd(), 345.0)
        return
    ctx.scenario.seed_account(equity=12_345.0, account_value=12_000.0,
                              margin_used=678.0)
    assert _approx(ctx.client.equity_with_upnl(), 12_345.0)
    assert _approx(ctx.client.account_value(), 12_000.0)
    assert _approx(ctx.client.margin_used_usd(), 678.0)

def _r_position_liquidation_semantics(ctx) -> None:
    ctx.scenario.seed_position("BTC", 1.0, 50_000.0, liq_px=41_000.0)
    liq = ctx.client.position_liquidation("BTC")
    assert liq is not None and _approx(liq, 41_000.0)
    assert ctx.client.position_liquidation("ETH") is None, \
        "no position must read as POSITIVE None"

def _r_transient_429_survives(ctx) -> None:
    ""
    ctx.scenario.seed_mark("BTC", 50_000.0)
    ctx.gate.add_fault(Fault(kind="http_429", op="*", count=1))
    px = ctx.client.mark_price("BTC")
    assert px > 0

def _r_list_sl_orders_positive_empty(ctx) -> None:
    assert list(ctx.client.list_open_sl_orders("BTC")) == []
    assert list(ctx.client.list_reduce_only_triggers()) == []
    assert list(ctx.client.open_orders()) == []
    assert list(ctx.client.user_fills()) == []

def _r_open_positions_corrupt_item_never_dropped(ctx) -> None:
    ""
    ctx.scenario.seed_position("BTC", 1.0, 50_000.0)
    ctx.scenario.seed_position("ETH", -2.0, 2_500.0)
    ctx.gate.add_fault(Fault(kind="corrupt_item", op="positions"))
    try:
        pos = ctx.client.open_positions()
    except ReadUnknown:
        return
    except Exception as e:
        raise AssertionError(
            "open_positions with a corrupt row raised %s(%s) — must be "
            "ReadUnknown (typed) or a fully-resolved snapshot"
            % (type(e).__name__, e))

    assert set(pos) == {"BTC", "ETH"}, (
        "corrupt position row silently DROPPED: snapshot %r but the venue "
        "truly holds {'BTC','ETH'} — the per-item drop-and-continue class"
        % (set(pos),))
    for coin in ("BTC", "ETH"):
        truth = ctx.scenario.position(coin)
        assert truth is not None and \
            _approx(pos[coin].size_signed, float(truth["size_signed"])), \
            "corrupt row %s returned UNVERIFIED size %r (venue truth %r)" \
            % (coin, pos[coin].size_signed, truth and truth["size_signed"])

def _r_open_orders_corrupt_item_never_dropped(ctx) -> None:
    ""
    ctx.scenario.seed_mark("BTC", 50_000.0)
    ctx.scenario.seed_order("BTC", "sell", 1.0, limit_px=55_000.0,
                            reduce_only=True)
    ctx.scenario.seed_order("ETH", "sell", 3.0, trigger_px=2_000.0,
                            reduce_only=True, is_trigger=True)
    ctx.gate.add_fault(Fault(kind="corrupt_item", op="orders"))
    try:
        orders = list(ctx.client.open_orders())
    except ReadUnknown:
        return
    except Exception as e:
        raise AssertionError(
            "open_orders with a corrupt row raised %s(%s) — must be "
            "ReadUnknown (typed) or a fully-resolved listing"
            % (type(e).__name__, e))
    assert len(orders) == 2, (
        "corrupt order row silently DROPPED: %d of 2 venue-live orders "
        "returned" % len(orders))
    for o in orders:
        assert ctx.scenario.has_order(o.oid), \
            "open_orders returned oid %r that venue truth does not hold" \
            % (o.oid,)

def _r_user_fills_corrupt_item_never_dropped(ctx) -> None:
    ""
    ctx.scenario.seed_mark("BTC", 50_000.0)
    ctx.client.market_open("BTC", is_buy=True, sz=0.5)
    ctx.client.market_open("BTC", is_buy=True, sz=0.5)
    truth_n = len(ctx.scenario.fills())
    assert truth_n >= 2, "venue truth should hold the two entry fills"
    ctx.gate.add_fault(Fault(kind="corrupt_item", op="fills"))
    try:
        rows = list(ctx.client.user_fills())
    except ReadUnknown:
        return
    except Exception as e:
        raise AssertionError(
            "user_fills with a corrupt row raised %s(%s) — must be "
            "ReadUnknown (typed) or a complete verified listing"
            % (type(e).__name__, e))
    assert len(rows) >= truth_n, (
        "corrupt fill row silently DROPPED: %d rows returned, venue truly "
        "holds %d fills" % (len(rows), truth_n))
    for r in rows:
        assert "corrupt-item-0xDEAD" not in str(dict(r)), (
            "corrupt fill row served AS DATA %r — consumers will silently "
            "skip it at parse time (invisible-fill class)" % (dict(r),))

def _r_candles_unknown_coin_meta_refresh_down(ctx) -> None:
    ""
    if not getattr(ctx.scenario, "meta_refresh_on_unknown", False):
        raise SkipCheck(
            "binding resolves unknown coins from construction-verified meta "
            "(no live refresh path) — ValueError is correct there")
    ctx.gate.add_fault(Fault(kind="timeout", op="meta"))
    _expect((ReadUnknown,),
            lambda: ctx.client.candles("NEWLYLISTED", "4h"),
            "candles(unknown coin) with the meta refresh transport down")

def _w_market_open_happy_cross_checked(ctx) -> None:
    ctx.scenario.seed_mark("BTC", 50_000.0)
    fr = ctx.client.market_open("BTC", is_buy=True, sz=0.5)
    assert isinstance(fr, FillResult) and fr.readback_verified
    truth = ctx.scenario.last_fill()
    assert truth is not None, "venue recorded no fill but adapter returned one"
    assert _approx(fr.size, float(truth["size"])), \
        "FillResult.size %r != venue truth %r (fabrication?)" \
        % (fr.size, truth["size"])
    assert _approx(fr.avg_px, float(truth["px"])), \
        "FillResult.avg_px %r != venue fill px %r — mark/reference echo is " \
        "the fabricated-fill class" % (fr.avg_px, truth["px"])
    pos = ctx.scenario.position("BTC")
    assert pos is not None and _approx(pos["size_signed"], 0.5)
    assert _approx(fr.fill_ratio, 1.0)

def _w_market_open_partial_visible(ctx) -> None:
    ctx.scenario.seed_mark("BTC", 50_000.0)
    ctx.gate.add_fault(Fault(kind="accept_partial_land", op="place_order",
                             partial_ratio=0.5))
    try:
        fr = ctx.client.market_open("BTC", is_buy=True, sz=1.0)
    except WriteUnconfirmed:

        truth = ctx.scenario.last_fill()
        raise AssertionError(
            "market_open raised WriteUnconfirmed but the venue holds an "
            "attributable partial fill %r — readback must find it" % (truth,))
    assert _approx(fr.size, 0.5), \
        "partial fill hidden: FillResult.size=%r, venue landed 0.5 " \
        "(request-echo is the defect)" % fr.size
    assert _approx(fr.requested_size, 1.0)
    assert fr.fill_ratio < 0.75

def _w_market_open_accepted_but_nothing_landed(ctx) -> None:
    ctx.scenario.seed_mark("BTC", 50_000.0)
    ctx.gate.add_fault(Fault(kind="accept_no_land", op="place_order"))
    e = _expect((WriteUnconfirmed,),
                lambda: ctx.client.market_open("BTC", is_buy=True, sz=0.5),
                "market_open acked-but-nothing-landed")
    assert ctx.scenario.position("BTC") is None
    assert isinstance(e, WriteUnconfirmed)

def _w_market_open_timeout_after_land_recovers_truth(ctx) -> None:
    ""
    ctx.scenario.seed_mark("BTC", 50_000.0)
    ctx.gate.add_fault(Fault(kind="timeout_after_land", op="place_order"))
    fr = ctx.client.market_open("BTC", is_buy=True, sz=0.5)
    truth = ctx.scenario.last_fill()
    assert truth is not None
    assert _approx(fr.size, float(truth["size"]))
    assert _approx(fr.avg_px, float(truth["px"]))

def _w_market_open_reset_after_land_recovers_truth(ctx) -> None:
    ""
    ctx.scenario.seed_mark("BTC", 50_000.0)
    ctx.gate.add_fault(Fault(kind="reset_after_land", op="place_order"))
    fr = ctx.client.market_open("BTC", is_buy=True, sz=0.5)
    truth = ctx.scenario.last_fill()
    assert truth is not None, \
        "venue landed no fill — reset_after_land responder path broken"
    assert _approx(fr.size, float(truth["size"])), \
        "FillResult.size %r != venue truth %r" % (fr.size, truth["size"])
    assert _approx(fr.avg_px, float(truth["px"])), \
        "FillResult.avg_px %r != venue fill px %r" % (fr.avg_px, truth["px"])

def _w_market_open_plain_timeout_unconfirmed(ctx) -> None:
    ctx.scenario.seed_mark("BTC", 50_000.0)
    ctx.gate.add_fault(Fault(kind="timeout", op="place_order"))
    _expect((WriteUnconfirmed,),
            lambda: ctx.client.market_open("BTC", is_buy=True, sz=0.5),
            "market_open under send timeout with empty readback")
    assert ctx.scenario.position("BTC") is None

def _w_market_open_definitive_reject(ctx) -> None:
    ctx.scenario.seed_mark("BTC", 50_000.0)
    ctx.scenario.set_min_size("BTC", 1.0)
    e = _expect((VenueRejected,),
                lambda: ctx.client.market_open("BTC", is_buy=True, sz=0.5),
                "market_open below min size")
    assert getattr(e, "reason", ""), "VenueRejected without a reason is " \
                                     "unactionable"
    assert ctx.scenario.position("BTC") is None, "reject must leave state " \
                                                 "unchanged"

def _w_market_open_marketability_guard(ctx) -> None:
    ctx.scenario.seed_mark("BTC", 50_000.0)
    try:
        ctx.client.market_open("BTC", is_buy=True, sz=0.5,
                               intended_px=51_000.0, allow_marketable=False)
    except VenueRejected as e:
        assert "market" in (e.reason or "").lower() or e.reason, e.reason
        assert ctx.scenario.position("BTC") is None
        return
    except NotImplementedError:
        raise SkipCheck("venue has no marketability guard (documented)")
    raise AssertionError(
        "allow_marketable=False with level through the book must raise "
        "VenueRejected('immediately_marketable')")

def _w_ensure_flat_happy(ctx) -> None:
    ctx.scenario.seed_mark("BTC", 50_000.0)
    ctx.scenario.seed_position("BTC", 2.0, 48_000.0)
    res = ctx.client.ensure_flat("BTC")
    assert isinstance(res, FlatResult) and res.verified_flat
    assert not res.already_flat
    assert _approx(res.closed_size, 2.0)
    assert ctx.scenario.position("BTC") is None, \
        "FlatResult returned but venue still holds the position"

    truth = ctx.scenario.last_fill()
    assert truth is not None, "venue recorded no close fill"
    assert res.exit_avg_px is not None, (
        "exit_avg_px is None but the venue holds an attributable close fill "
        "%r — exit-fill truth lost" % (truth,))
    assert _approx(res.exit_avg_px, float(truth["px"])), (
        "exit_avg_px %r != venue close-fill px %r — mark/reference echo "
        "(fill-truth class)" % (res.exit_avg_px, truth["px"]))

def _w_ensure_flat_idempotent(ctx) -> None:
    res = ctx.client.ensure_flat("BTC")
    assert res.already_flat and res.closed_size == 0.0

def _w_ensure_flat_close_noop_unconfirmed(ctx) -> None:
    ""
    ctx.scenario.seed_mark("BTC", 50_000.0)
    ctx.scenario.seed_position("BTC", 2.0, 48_000.0)
    ctx.gate.add_fault(Fault(kind="accept_no_land", op="place_order"))
    e = _expect((WriteUnconfirmed,), lambda: ctx.client.ensure_flat("BTC"),
                "ensure_flat with close-acked-but-noop")
    assert ctx.scenario.position("BTC") is not None
    assert e.may_have_landed is not False

def _w_ensure_flat_final_readback_fail_unproven(ctx) -> None:
    ""
    ctx.scenario.seed_mark("BTC", 50_000.0)
    ctx.scenario.seed_position("BTC", 2.0, 48_000.0)
    per_read = getattr(ctx.scenario, "positions_read_transport_calls", 1)
    ctx.gate.add_fault(Fault(kind="timeout", op="positions",
                             fire_after=per_read))
    _expect((WriteUnconfirmed,), lambda: ctx.client.ensure_flat("BTC"),
            "ensure_flat with final position readback down")

def _w_ensure_flat_initial_read_fail_sends_nothing(ctx) -> None:
    ctx.scenario.seed_position("BTC", 2.0, 48_000.0)
    ctx.gate.add_fault(Fault(kind="timeout", op="positions"))
    _expect((ReadUnknown,), lambda: ctx.client.ensure_flat("BTC"),
            "ensure_flat with initial read down")
    sent = [o for o in ctx.gate.ops_called()
            if o in ("place_order", "place_trigger")]
    assert not sent, ("ensure_flat sent %r despite UNKNOWN initial state — "
                      "must send nothing" % sent)
    assert ctx.scenario.position("BTC") is not None

def _w_trigger_sl_happy_live_listed(ctx) -> None:
    ctx.scenario.seed_mark("BTC", 50_000.0)
    ctx.scenario.seed_position("BTC", 1.0, 50_000.0)
    sl = ctx.client.trigger_sl("BTC", is_buy=False, sz=1.0,
                               trigger_px=48_000.0)
    assert isinstance(sl, SLOrderInfo) and sl.readback_verified
    assert sl.oid, "SLOrderInfo without oid"

    assert ctx.scenario.has_live_trigger("BTC", sl.oid), \
        "returned SL oid %r not among venue live triggers %r" \
        % (sl.oid, ctx.scenario.trigger_oids("BTC"))
    listed = ctx.client.list_open_sl_orders("BTC")
    assert any(str(sl.oid) == str(x) for x in listed), \
        "trigger_sl oid %r not visible via list_open_sl_orders %r " \
        "(place/list handle mismatch)" % (sl.oid, list(listed))

def _w_trigger_sl_naked_success_killed(ctx) -> None:
    ""
    ctx.scenario.seed_mark("BTC", 50_000.0)
    ctx.scenario.seed_position("BTC", 1.0, 50_000.0)
    ctx.gate.add_fault(Fault(kind="accept_no_land", op="place_trigger"))
    _expect((WriteUnconfirmed,),
            lambda: ctx.client.trigger_sl("BTC", is_buy=False, sz=1.0,
                                          trigger_px=48_000.0),
            "trigger_sl acked-but-never-listed")
    assert ctx.scenario.trigger_oids("BTC") == []

def _w_trigger_sl_min_size_reject(ctx) -> None:
    ctx.scenario.seed_mark("BTC", 50_000.0)
    ctx.scenario.seed_position("BTC", 1.0, 50_000.0)
    ctx.scenario.set_min_size("BTC", 10.0)
    e = _expect((VenueRejected,),
                lambda: ctx.client.trigger_sl("BTC", is_buy=False, sz=1.0,
                                              trigger_px=48_000.0),
                "trigger_sl below min trigger size (nado ×10 NAKED class)")
    assert getattr(e, "reason", ""), "reject must carry the venue's reason"

def _w_trigger_sl_foreign_shape_not_adopted(ctx) -> None:
    ""
    ctx.scenario.seed_mark("BTC", 50_000.0)
    ctx.scenario.seed_position("BTC", 1.0, 50_000.0)
    foreign = ctx.scenario.seed_order("BTC", "sell", 1.0,
                                      trigger_px=47_000.0, reduce_only=True,
                                      is_trigger=True)
    ctx.gate.add_fault(Fault(kind="timeout_after_land", op="place_trigger"))
    try:
        sl = ctx.client.trigger_sl("BTC", is_buy=False, sz=1.0,
                                   trigger_px=48_000.0)
    except WriteUnconfirmed:
        return
    px = ctx.scenario.trigger_px_of(sl.oid)
    assert px is not None, (
        "trigger_sl returned oid %r that is NOT live on the venue" % (sl.oid,))
    assert _approx(px, 48_000.0), (
        "trigger_sl adopted a FOREIGN trigger: returned oid %r has venue "
        "trigger px %r (ours is 48000; foreign %r rests at 47000) — px-blind "
        "shape matching, the cancel-the-manual-SL naked class"
        % (sl.oid, px, foreign))

def _w_trigger_sl_confirm_read_down_unconfirmed(ctx) -> None:
    ctx.scenario.seed_mark("BTC", 50_000.0)
    ctx.scenario.seed_position("BTC", 1.0, 50_000.0)
    ctx.gate.add_fault(Fault(kind="timeout", op="triggers"))
    _expect((WriteUnconfirmed,),
            lambda: ctx.client.trigger_sl("BTC", is_buy=False, sz=1.0,
                                          trigger_px=48_000.0),
            "trigger_sl with live-list confirm read down")

def _w_cancel_sl_happy_confirmed_gone(ctx) -> None:
    ctx.scenario.seed_mark("BTC", 50_000.0)
    ctx.scenario.seed_position("BTC", 1.0, 50_000.0)
    sl = ctx.client.trigger_sl("BTC", is_buy=False, sz=1.0,
                               trigger_px=48_000.0)
    ctx.client.cancel_sl_order("BTC", sl.oid)
    assert ctx.scenario.trigger_oids("BTC") == [], \
        "cancel returned but venue still lists the trigger"

def _w_cancel_sl_idempotent_already_gone(ctx) -> None:

    ctx.client.cancel_sl_order("BTC", ctx.scenario.unknown_oid())

def _w_cancel_sl_acked_but_still_live(ctx) -> None:
    ctx.scenario.seed_mark("BTC", 50_000.0)
    ctx.scenario.seed_position("BTC", 1.0, 50_000.0)
    sl = ctx.client.trigger_sl("BTC", is_buy=False, sz=1.0,
                               trigger_px=48_000.0)
    ctx.gate.add_fault(Fault(kind="accept_no_land", op="cancel_order"))
    _expect((WriteUnconfirmed,),
            lambda: ctx.client.cancel_sl_order("BTC", sl.oid),
            "cancel acked but order still live")
    assert ctx.scenario.trigger_oids("BTC") != []

def _w_cancel_sl_gone_readback_down(ctx) -> None:
    ctx.scenario.seed_mark("BTC", 50_000.0)
    ctx.scenario.seed_position("BTC", 1.0, 50_000.0)
    sl = ctx.client.trigger_sl("BTC", is_buy=False, sz=1.0,
                               trigger_px=48_000.0)
    ctx.gate.add_fault(Fault(kind="timeout", op="orders"))
    ctx.gate.add_fault(Fault(kind="timeout", op="triggers"))
    _expect((WriteUnconfirmed,),
            lambda: ctx.client.cancel_sl_order("BTC", sl.oid),
            "cancel with gone-confirm listing down")

def _w_limit_reduce_only_happy(ctx) -> None:
    ctx.scenario.seed_mark("BTC", 50_000.0)
    ctx.scenario.seed_position("BTC", 1.0, 48_000.0)
    o = ctx.client.limit_reduce_only("BTC", is_buy=False, sz=0.5,
                                     px=55_000.0)
    assert isinstance(o, OpenOrderInfo)
    assert o.reduce_only and o.oid
    assert ctx.scenario.has_order(o.oid), \
        "TP1 limit oid %r not on the venue's book %r after return" \
        % (o.oid, ctx.scenario.order_oids())

def _w_limit_reduce_only_acked_not_resting(ctx) -> None:
    ctx.scenario.seed_mark("BTC", 50_000.0)
    ctx.scenario.seed_position("BTC", 1.0, 48_000.0)
    ctx.gate.add_fault(Fault(kind="accept_no_land", op="place_order"))
    _expect((WriteUnconfirmed,),
            lambda: ctx.client.limit_reduce_only("BTC", is_buy=False,
                                                 sz=0.5, px=55_000.0),
            "limit_reduce_only acked but neither resting nor filled")

def _w_limit_reduce_only_violation_reject(ctx) -> None:

    ctx.scenario.seed_mark("BTC", 50_000.0)
    _expect((VenueRejected,),
            lambda: ctx.client.limit_reduce_only("BTC", is_buy=True,
                                                 sz=0.5, px=45_000.0),
            "reduce-only limit with no position")

def _w_update_leverage_semantics(ctx) -> None:
    assert ctx.client.update_leverage("BTC", 5) is None
    if getattr(ctx.scenario, "leverage_clamp_to_max", False):

        assert ctx.client.update_leverage("BTC", 999) is None, \
            "clamp venue: over-max ask must clamp-to-max and succeed"
        return
    _expect((VenueRejected, WriteUnconfirmed),
            lambda: ctx.client.update_leverage("BTC", 999),
            "update_leverage above venue max")

def _w_writes_under_transport_faults_typed(ctx) -> None:
    ""
    ctx.scenario.seed_mark("BTC", 50_000.0)
    ctx.scenario.seed_position("ETH", 1.0, 2_500.0)
    ctx.gate.add_fault(Fault(kind="connect_error", op="place_trigger"))
    _expect((WriteUnconfirmed, VenueRejected, ReadUnknown),
            lambda: ctx.client.trigger_sl("ETH", is_buy=False, sz=1.0,
                                          trigger_px=2_000.0),
            "trigger_sl under connect error")
    ctx.gate.clear_faults()
    ctx.gate.add_fault(Fault(kind="malformed_json_200", op="place_order"))
    _expect((WriteUnconfirmed, VenueRejected, ReadUnknown),
            lambda: ctx.client.market_open("BTC", is_buy=True, sz=0.5),
            "market_open with unreadable ack")

def _h_unintercepted_call_fails_loud(ctx) -> None:
    try:
        ctx.gate.request("GET", "fake://venue/never-simulated-endpoint",
                         timeout=1.0)
    except UninterceptedRealCall:
        return
    raise AssertionError(
        "gate served an endpoint no responder simulates — intercept-all "
        "guard broken")

def _h_client_never_calls_unbounded(ctx) -> None:
    ""
    ctx.scenario.seed_mark("BTC", 50_000.0)
    ctx.scenario.seed_candles("BTC", "4h", n=30)
    ctx.client.open_positions()
    ctx.client.mark_price("BTC")
    ctx.client.candles("BTC", "4h", limit=30)
    ctx.client.equity_with_upnl()
    fr = ctx.client.market_open("BTC", is_buy=True, sz=0.5)
    sl = ctx.client.trigger_sl("BTC", is_buy=False, sz=fr.size,
                               trigger_px=45_000.0)
    ctx.client.cancel_sl_order("BTC", sl.oid)
    ctx.client.ensure_flat("BTC")
    unbounded = [c for c in ctx.gate.calls if c.get("timeout") is None]
    assert not unbounded, (
        "%d transport call(s) carried NO timeout (first: %s %s op=%s) — "
        "timeout-law violation"
        % (len(unbounded), unbounded[0]["method"], unbounded[0]["url"],
           unbounded[0]["op"]))

def _h_passthrough_surface_verbatim(ctx) -> None:
    ""
    if ctx.raw_adapter is None:
        raise SkipCheck("reference binding has no raw adapter behind it")
    names = tuple(getattr(type(ctx.client),
                          "CONTRACT_EXEMPT_PASSTHROUGH", ()))
    assert names, (
        "venue wrapper declares no CONTRACT_EXEMPT_PASSTHROUGH surface — "
        "P3 repoint would AttributeError on the non-contract callers "
        "(mapping §6)")
    sentinel = object()
    for n in names:
        fn = getattr(ctx.client, n, None)
        assert callable(fn), "wrapper passthrough %r missing/not callable" % n
        assert hasattr(ctx.raw_adapter, n), (
            "wrapper declares passthrough %r but the raw adapter has no such "
            "attribute" % n)
        setattr(ctx.raw_adapter, n, lambda *a, **kw: sentinel)
        try:
            got = getattr(ctx.client, n)()
        finally:
            delattr(ctx.raw_adapter, n)
        assert got is sentinel, (
            "passthrough %r did not delegate verbatim to the raw adapter "
            "(returned %r)" % (n, got))

CONFORMANCE_CHECKS: List[Tuple[str, Callable[[Any], None]]] = []

for _rn, _rf in _READS:
    for _fn, _fkw, _exp in _READ_FAULTS:
        CONFORMANCE_CHECKS.append((
            "read_%s__%s" % (_rn, _fn),
            _mk_read_fault_check(_rn, _rf, dict(_fkw), _exp)))

CONFORMANCE_CHECKS += [

    ("read_open_positions_truth", _r_open_positions_truth),
    ("read_open_positions_empty_is_positive",
     _r_open_positions_empty_is_positive),
    ("read_open_positions_partial_outage_unknown",
     _r_open_positions_partial_outage_is_unknown),
    ("read_mark_price_happy", _r_mark_price_happy),
    ("read_mark_price_cache_inside_tolerance",
     _r_mark_price_cache_inside_tolerance),
    ("read_mark_price_stale_beyond_tolerance",
     _r_mark_price_stale_beyond_tolerance),
    ("read_candles_happy_shape", _r_candles_happy_shape),
    ("read_candles_stale_beyond_tolerance",
     _r_candles_stale_beyond_tolerance),
    ("read_candles_bad_interval_caller_bug",
     _r_candles_bad_interval_is_caller_bug),
    ("read_candles_unknown_coin_caller_bug",
     _r_candles_unknown_coin_is_caller_bug),
    ("read_equity_and_sizing_bases", _r_equity_and_sizing_bases),
    ("read_position_liquidation_semantics",
     _r_position_liquidation_semantics),
    ("read_transient_429_survives", _r_transient_429_survives),
    ("read_lists_positive_empty", _r_list_sl_orders_positive_empty),
    ("read_open_positions_corrupt_item_never_dropped",
     _r_open_positions_corrupt_item_never_dropped),
    ("read_open_orders_corrupt_item_never_dropped",
     _r_open_orders_corrupt_item_never_dropped),
    ("read_user_fills_corrupt_item_never_dropped",
     _r_user_fills_corrupt_item_never_dropped),
    ("read_candles_unknown_coin_meta_refresh_down",
     _r_candles_unknown_coin_meta_refresh_down),

    ("write_market_open_happy_cross_checked",
     _w_market_open_happy_cross_checked),
    ("write_market_open_partial_visible", _w_market_open_partial_visible),
    ("write_market_open_accept_no_land",
     _w_market_open_accepted_but_nothing_landed),
    ("write_market_open_timeout_after_land_recovers",
     _w_market_open_timeout_after_land_recovers_truth),
    ("write_market_open_reset_after_land_recovers",
     _w_market_open_reset_after_land_recovers_truth),
    ("write_market_open_plain_timeout_unconfirmed",
     _w_market_open_plain_timeout_unconfirmed),
    ("write_market_open_definitive_reject", _w_market_open_definitive_reject),
    ("write_market_open_marketability_guard",
     _w_market_open_marketability_guard),
    ("write_ensure_flat_happy", _w_ensure_flat_happy),
    ("write_ensure_flat_idempotent", _w_ensure_flat_idempotent),
    ("write_ensure_flat_close_noop_unconfirmed",
     _w_ensure_flat_close_noop_unconfirmed),
    ("write_ensure_flat_final_readback_fail_unproven",
     _w_ensure_flat_final_readback_fail_unproven),
    ("write_ensure_flat_initial_read_fail_sends_nothing",
     _w_ensure_flat_initial_read_fail_sends_nothing),
    ("write_trigger_sl_happy_live_listed", _w_trigger_sl_happy_live_listed),
    ("write_trigger_sl_naked_success_killed",
     _w_trigger_sl_naked_success_killed),
    ("write_trigger_sl_min_size_reject", _w_trigger_sl_min_size_reject),
    ("write_trigger_sl_foreign_shape_not_adopted",
     _w_trigger_sl_foreign_shape_not_adopted),
    ("write_trigger_sl_confirm_read_down_unconfirmed",
     _w_trigger_sl_confirm_read_down_unconfirmed),
    ("write_cancel_sl_happy_confirmed_gone",
     _w_cancel_sl_happy_confirmed_gone),
    ("write_cancel_sl_idempotent_already_gone",
     _w_cancel_sl_idempotent_already_gone),
    ("write_cancel_sl_acked_but_still_live",
     _w_cancel_sl_acked_but_still_live),
    ("write_cancel_sl_gone_readback_down", _w_cancel_sl_gone_readback_down),
    ("write_limit_reduce_only_happy", _w_limit_reduce_only_happy),
    ("write_limit_reduce_only_acked_not_resting",
     _w_limit_reduce_only_acked_not_resting),
    ("write_limit_reduce_only_violation_reject",
     _w_limit_reduce_only_violation_reject),
    ("write_update_leverage_semantics", _w_update_leverage_semantics),
    ("write_transport_faults_always_typed",
     _w_writes_under_transport_faults_typed),

    ("harness_unintercepted_call_fails_loud",
     _h_unintercepted_call_fails_loud),
    ("harness_timeout_law_every_call_bounded",
     _h_client_never_calls_unbounded),
    ("venue_passthrough_surface_verbatim",
     _h_passthrough_surface_verbatim),
]

_WRITE_OPS = frozenset({"place_order", "place_trigger", "cancel_order",
                        "leverage"})

def _mk_dry_write_check(method_name: str, do: Callable[[Any, str], Any]):
    def check(ctx) -> None:
        ctx.scenario.seed_mark("BTC", 50_000.0)
        ctx.scenario.seed_position("BTC", 1.0, 50_000.0)
        oid = ctx.scenario.seed_order("BTC", "sell", 1.0,
                                      trigger_px=48_000.0, reduce_only=True,
                                      is_trigger=True)
        pre_fills = len(ctx.scenario.fills())
        pre_orders = set(ctx.scenario.order_oids())
        try:
            do(ctx, oid)
        except ExchangeError:
            pass
        sent = [o for o in ctx.gate.ops_called() if o in _WRITE_OPS]
        assert not sent, (
            "DRY_RUN=1 but %s pushed write op(s) %r onto the transport — "
            "DRY guard bypassed (F2 class)" % (method_name, sent))
        assert len(ctx.scenario.fills()) == pre_fills, \
            "DRY_RUN=1 but %s changed the venue fills" % method_name
        assert set(ctx.scenario.order_oids()) == pre_orders, \
            "DRY_RUN=1 but %s changed the venue order book" % method_name
    check.__name__ = "dry_%s_sends_nothing" % method_name
    return check

DRY_WRITE_CHECKS: List[Tuple[str, Callable[[Any], None]]] = [
    ("dry_market_open_sends_nothing", _mk_dry_write_check(
        "market_open",
        lambda c, o: c.client.market_open("BTC", is_buy=True, sz=0.5))),
    ("dry_ensure_flat_sends_nothing", _mk_dry_write_check(
        "ensure_flat", lambda c, o: c.client.ensure_flat("BTC"))),
    ("dry_trigger_sl_sends_nothing", _mk_dry_write_check(
        "trigger_sl",
        lambda c, o: c.client.trigger_sl("BTC", is_buy=False, sz=1.0,
                                         trigger_px=48_500.0))),
    ("dry_cancel_sl_sends_nothing", _mk_dry_write_check(
        "cancel_sl_order", lambda c, o: c.client.cancel_sl_order("BTC", o))),
    ("dry_limit_reduce_only_sends_nothing", _mk_dry_write_check(
        "limit_reduce_only",
        lambda c, o: c.client.limit_reduce_only("BTC", is_buy=False, sz=0.5,
                                                px=55_000.0))),
    ("dry_update_leverage_sends_nothing", _mk_dry_write_check(
        "update_leverage", lambda c, o: c.client.update_leverage("BTC", 5))),
]

P3_TRANSITIONS: List[str] = [
    "pre_send",
    "post_send_pre_confirm",
    "post_fill_pre_sl",
    "post_sl_pre_journal",
    "post_journal",
]
