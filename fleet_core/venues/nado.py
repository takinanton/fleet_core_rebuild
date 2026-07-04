""

from __future__ import annotations

import logging
import os
import re
import sys
import time
from typing import (
    TYPE_CHECKING,
    Any,
    Dict,
    List,
    Mapping,
    Optional,
    Sequence,
    Tuple,
)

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

if TYPE_CHECKING:
    import pandas as pd

log = logging.getLogger(__name__)

VENUE = "nado"

__all__ = ["NadoExchangeClient", "build_client", "get_client"]

_HARNESS_PAT = ("unintercepted", "timeout-law", "unboundedcalldetected",
                "blocked by conformance harness")

_RATE_PAT = ("rate limit", "ratelimit", "too many request")

_RE_429 = re.compile(r"(?<!\d)429(?!\d)")

_REJECT_PAT = ("below_min_size", "trigger_below_min_size",
               "reduce only order increases", "reduce_only_would_increase",
               "immediately_marketable", "empty asks", "empty bids",
               "unknown product", "unknown nado symbol", "insane price guard",
               "error_code")

def _is_harness_err(msg: str) -> bool:
    m = msg.lower()
    return any(p in m for p in _HARNESS_PAT)

def _is_rate_err(msg: str) -> bool:
    m = msg.lower()
    return any(p in m for p in _RATE_PAT) or bool(_RE_429.search(m))

def _classify_write_err(msg: str) -> str:
    ""
    m = (msg or "").lower()
    if _is_harness_err(m):
        return "harness"
    for p in _REJECT_PAT:
        if p in m:
            return "reject"
    return "ambiguous"

def _mod(raw: Any):
    ""
    return sys.modules[type(raw).__module__]

class NadoExchangeClient(ExchangeClient):
    ""

    SUMMARY_TTL = 2.0
    MARK_TTL = 5.0
    POS_STALE_BOUND = float(
        os.getenv("NADO_POSITIONS_STALE_BOUND_SEC", "30") or 30.0)
    READ_ATTEMPTS = 3
    READ_RETRY_SLEEP = 0.05
    CLOSE_ATTEMPTS = 3
    CONFIRM_ATTEMPTS = 3
    FILL_READBACK_ATTEMPTS = 4

    def __init__(self, raw: Any) -> None:
        self._raw = raw

        try:
            raw.invalidate_positions_cache()
            raw._mark_cache = None
            raw._fills_cache = None
            raw._candles_cache.clear()
        except Exception:
            pass
        self._summary_cache: Optional[Tuple[float, Any]] = None
        self._mark_cache: Dict[str, Tuple[float, float]] = {}
        self._touched_pids: set = set()
        self._sdk_id = id(getattr(raw, "_sdk", None))

        _dry = getattr(getattr(raw, "settings", None), "dry_run", None)
        if _dry is None:
            _dry = os.getenv("DRY_RUN", "0")
        try:
            self._dry = bool(int(str(_dry)))
        except (TypeError, ValueError):
            self._dry = bool(_dry)
        if self._dry:
            log.warning("NadoExchangeClient in DRY_RUN=1 — every write is "
                        "blocked at the wrapper (fail-closed)")

        self._sweep_untimed_sessions_fixed()

    @staticmethod
    def _sweep_untimed_sessions_fixed() -> None:
        ""
        import gc

        try:
            import requests as _rq
        except ImportError:
            return
        try:
            read_to = float(os.getenv("NADO_SDK_READ_TIMEOUT", "20"))
        except (TypeError, ValueError):
            read_to = 20.0
        guarded = 0
        for obj in gc.get_objects():
            try:
                if not isinstance(obj, _rq.Session):
                    continue
                if getattr(obj, "_nado_timeout_installed", False) or \
                        getattr(obj, "_fc_timeout_installed", False):
                    continue
                _orig = obj.request

                def _request(method, url, *a, __orig=_orig, **kw):
                    if kw.get("timeout") is None:
                        kw["timeout"] = (5.0, read_to)
                    return __orig(method, url, *a, **kw)

                obj.request = _request
                obj._fc_timeout_installed = True
                guarded += 1
            except Exception:
                continue
        if guarded:
            log.warning(
                "wrapper session-sweep: %d untimed requests.Session "
                "guarded with (5, %.0fs) default timeout (adapter gc-sweep "
                "is a no-op — see _sweep_untimed_sessions_fixed)",
                guarded, read_to)

    @property
    def raw(self) -> Any:
        ""
        return self._raw

    def _guard_sessions(self) -> None:
        ""
        sdk = getattr(self._raw, "_sdk", None)
        if id(sdk) != self._sdk_id:
            try:
                _mod(self._raw)._sweep_untimed_sessions()

                self._sweep_untimed_sessions_fixed()
            except Exception as e:

                self._reraise_harness(e)
                log.error(
                    "N0 session-timeout sweep FAILED after in-place SDK "
                    "rebuild — fresh sessions may run UNBOUNDED until the "
                    "next successful sweep: %s", e)
            self._sdk_id = id(sdk)

    def _reraise_harness(self, exc: BaseException) -> None:
        ""
        if isinstance(exc, AssertionError):
            raise exc

    def _dry_block(self, op: str, coin: str) -> None:
        ""
        if self._dry:
            raise WriteUnconfirmed(
                "[DRY] %s(%s) blocked at the exchange wrapper — nothing "
                "signed, nothing sent" % (op, coin),
                may_have_landed=False, venue=VENUE, op=op, coin=coin)

    def _typed_read_error(self, op: str, exc: Optional[BaseException],
                          coin: str = "") -> ExchangeError:
        msg = str(exc) if exc is not None else "unknown failure"
        if _is_rate_err(msg):
            return RateLimited("%s: 429 retry budget exhausted: %s"
                               % (op, msg), venue=VENUE, op=op, coin=coin)
        return ReadUnknown("%s failed: %s" % (op, msg),
                           venue=VENUE, op=op, coin=coin)

    def _read_retry(self, op: str, fn, coin: str = "") -> Any:
        ""
        last: Optional[BaseException] = None
        for i in range(self.READ_ATTEMPTS):
            try:
                return fn()
            except Exception as e:
                self._reraise_harness(e)
                last = e
                if i < self.READ_ATTEMPTS - 1:
                    time.sleep(self.READ_RETRY_SLEEP * (i + 1))
        raise self._typed_read_error(op, last, coin=coin)

    def _pid(self, coin: str, op: str) -> int:
        try:
            return self._raw._pid(coin)
        except KeyError:
            raise ValueError("%s: unknown Nado symbol %r (caller bug)"
                             % (op, coin))

    @staticmethod
    def _first_status(resp: Any) -> Dict[str, Any]:
        ""
        try:
            sts = resp["response"]["data"]["statuses"]
            if sts and isinstance(sts[0], dict):
                return sts[0]
        except Exception:
            pass
        return {"error": "unparseable adapter response: %.200r" % (resp,)}

    def _fetch_summary(self) -> Any:
        raw = self._raw

        def _do():
            s = raw._sdk.subaccount.get_engine_subaccount_summary(
                subaccount=raw.subaccount_hex)
            now = time.time()
            self._summary_cache = (now, s)

            try:
                raw._summary_cache = (now, s)
            except Exception:
                pass
            return s

        return self._read_retry("summary", _do)

    def _summary_verified(self, op: str,
                          stale_bound: Optional[float] = None) -> Any:
        ""
        now = time.time()
        c = self._summary_cache
        if c is not None and now - c[0] <= self.SUMMARY_TTL:
            return c[1]
        try:
            return self._fetch_summary()
        except ExchangeError as e:
            if c is not None and stale_bound is not None:
                age = time.time() - c[0]
                if age <= stale_bound:
                    return c[1]
                raise StaleData(
                    "%s: fetch failed and cache is %.1fs old (bound %.1fs): %s"
                    % (op, age, stale_bound, e), age_sec=age,
                    tolerance_sec=stale_bound, venue=VENUE, op=op)
            raise

    def _parse_positions(self, s: Any) -> Dict[str, PositionInfo]:
        ""
        raw = self._raw
        from_x18 = _mod(raw)._from_x18
        out: Dict[str, PositionInfo] = {}
        for b in (getattr(s, "perp_balances", None) or []):
            try:
                amount = from_x18(b.balance.amount)
                if abs(amount) < 1e-12:
                    continue
                pid = int(b.product_id)
                sym = raw._pid_to_symbol.get(pid, "PID_%d" % pid)
                v_quote = from_x18(b.balance.v_quote_balance)
                entry_px = abs(v_quote / amount)
                if not entry_px > 0.0:
                    raise ValueError("entry_px %r not > 0" % entry_px)
                out[sym] = PositionInfo(
                    coin=sym, size_signed=float(amount),
                    entry_px=float(entry_px),
                    raw={"product_id": pid, "amount": str(b.balance.amount),
                         "v_quote_balance": str(b.balance.v_quote_balance)})
            except Exception as e:
                self._reraise_harness(e)
                raise ReadUnknown(
                    "open_positions: perp balance row unparseable — aborting "
                    "the WHOLE read (positions UNKNOWN, item NOT dropped): %s"
                    % e, venue=VENUE, op="open_positions")
        return out

    def open_positions(self) -> Mapping[str, PositionInfo]:
        s = self._summary_verified("open_positions",
                                   stale_bound=self.POS_STALE_BOUND)
        return self._parse_positions(s)

    def _open_positions_force(self) -> Dict[str, PositionInfo]:
        ""
        self.invalidate_positions_cache()
        return self._parse_positions(self._fetch_summary())

    def account_value(self) -> float:
        ""
        s = self._summary_verified("account_value")
        try:
            return float(_mod(self._raw)._from_x18(s.healths[0].health))
        except Exception as e:
            self._reraise_harness(e)
            raise ReadUnknown("account_value: healths[0] unparseable: %s" % e,
                              venue=VENUE, op="account_value")

    def _equity_and_margin(self, op: str) -> Tuple[float, float]:
        ""
        s = self._summary_verified(op)
        try:
            from_x18 = _mod(self._raw)._from_x18
            h = s.healths
            if h is None or len(h) < 3:
                raise ValueError("healths missing/short: %r" % (h,))
            h0 = float(from_x18(h[0].health))
            h2 = float(from_x18(h[2].health))
            return h2, h2 - h0
        except Exception as e:
            self._reraise_harness(e)
            raise ReadUnknown("%s: healths unparseable: %s" % (op, e),
                              venue=VENUE, op=op)

    def equity_with_upnl(self) -> float:
        return self._equity_and_margin("equity_with_upnl")[0]

    def margin_used_usd(self) -> float:
        return self._equity_and_margin("margin_used_usd")[1]

    def position_liquidation(self, coin: str) -> Optional[float]:
        ""
        s = self._summary_verified("position_liquidation")
        raw = self._raw
        from_x18 = _mod(raw)._from_x18
        try:
            healths = s.healths
            if healths is None or len(healths) < 2:
                raise ValueError("healths missing/short")
            h1 = float(from_x18(healths[1].health))
        except Exception as e:
            self._reraise_harness(e)
            raise ReadUnknown(
                "position_liquidation(%s): maintenance health unparseable: %s"
                % (coin, e), venue=VENUE, op="position_liquidation", coin=coin)
        for b in (getattr(s, "perp_balances", None) or []):
            try:
                pid = int(b.product_id)
                sym = raw._pid_to_symbol.get(pid, "PID_%d" % pid)
                if sym != coin:
                    continue
                amt = from_x18(b.balance.amount)
                if abs(amt) < 1e-12:
                    return None
                v_quote = from_x18(b.balance.v_quote_balance)
                entry_px = abs(v_quote / amt)
                if amt > 0:
                    liq = entry_px - h1 / amt
                else:
                    liq = entry_px + h1 / abs(amt)
                return float(max(liq, 0.0))
            except Exception as e:
                self._reraise_harness(e)
                raise ReadUnknown(
                    "position_liquidation(%s): balance row unparseable: %s"
                    % (coin, e), venue=VENUE, op="position_liquidation",
                    coin=coin)
        return None

    def mark_price(self, coin: str, max_age_sec: float = 5.0) -> float:
        pid = self._pid(coin, "mark_price")
        raw = self._raw
        m = _mod(raw)
        now = time.time()
        cached = self._mark_cache.get(coin)
        if cached is not None and now - cached[1] <= min(max_age_sec,
                                                         self.MARK_TTL):
            return cached[0]

        def _do() -> float:
            mp = raw._sdk.context.engine_client.get_market_price(pid)
            bid = m._valid_x18_side(getattr(mp, "bid_x18", None))
            ask = m._valid_x18_side(getattr(mp, "ask_x18", None))
            if bid is not None and ask is not None:
                mid = (bid + ask) / 2.0
            else:

                pp = raw._sdk.context.indexer_client.get_perp_prices(pid)
                mid = None
                for attr in ("mark_price_x18", "index_price_x18"):
                    v = m._valid_x18_side(getattr(pp, attr, None))
                    if v is not None:
                        mid = v
                        break
                if mid is None:
                    raise ValueError("no valid book side and no oracle mark")
            if not (0.0 < mid < m.MARK_SANITY_MAX):
                raise ValueError(
                    "insane mark %.6g (empty-book sentinel / scaling bug)"
                    % mid)
            return float(mid)

        try:
            px = self._read_retry("mark_price", _do, coin=coin)
        except ExchangeError:
            if cached is not None:
                age = time.time() - cached[1]
                if age <= max_age_sec:
                    return cached[0]
                raise StaleData(
                    "mark_price(%s): only a %.3fs-old cached mark available "
                    "(tolerance %.3fs)" % (coin, age, max_age_sec),
                    age_sec=age, tolerance_sec=max_age_sec,
                    venue=VENUE, op="mark_price", coin=coin)
            raise
        self._mark_cache[coin] = (px, time.time())
        return px

    def candles(self, coin: str, interval: str, limit: int = 200,
                max_stale_bars: float = 1.0) -> "pd.DataFrame":
        raw = self._raw
        tf_ms_map = _mod(raw).TF_MS
        try:
            df = raw.candles(coin, interval, limit=limit)
        except ValueError:
            raise
        except KeyError as e:
            raise ValueError("candles: unknown Nado symbol %s (caller bug)"
                             % e)
        except Exception as e:
            self._reraise_harness(e)
            raise self._typed_read_error("candles", e, coin=coin)
        if df is None or len(df) == 0:

            raise ReadUnknown(
                "candles(%s,%s): no verified bars (fetch failed or venue "
                "returned empty)" % (coin, interval),
                venue=VENUE, op="candles", coin=coin)
        tf_ms = tf_ms_map.get(interval)
        if tf_ms is None:
            raise ValueError("candles: interval %r has no TF_MS entry "
                             "(caller bug)" % interval)
        now_ms = int(time.time() * 1000)
        boundary = (now_ms // tf_ms) * tf_ms
        try:
            last_open_ms = int(df["time"].iloc[-1].value // 10**6)
        except Exception as e:
            self._reraise_harness(e)
            raise ReadUnknown("candles(%s,%s): time column unparseable: %s"
                              % (coin, interval, e), venue=VENUE,
                              op="candles", coin=coin)
        lag_bars = (boundary - (last_open_ms + tf_ms)) / float(tf_ms)
        if lag_bars > max_stale_bars:
            raise StaleData(
                "candles(%s,%s): last closed bar lags %.2f bars "
                "(tolerance %.2f) — 09:00-missing-bar class" %
                (coin, interval, lag_bars, max_stale_bars),
                age_sec=lag_bars * tf_ms / 1000.0,
                tolerance_sec=max_stale_bars * tf_ms / 1000.0,
                venue=VENUE, op="candles", coin=coin)
        return df

    def _fetch_triggers_ccxt(self, op: str) -> List[Dict[str, Any]]:
        ""
        raw = self._raw
        try:
            out = self._read_retry(op, raw.fetch_open_orders_ccxt_shape)
        finally:
            self._guard_sessions()
        return out

    def open_orders(self) -> Sequence[OpenOrderInfo]:
        ""
        raw = self._raw
        from_x18 = _mod(raw)._from_x18

        def _engine_leg():
            perp_pids = sorted({m.product_id
                                for m in raw._meta_cache.values()})
            if not perp_pids:
                perp_pids = list(raw._pid_to_symbol.keys())
            return raw._sdk.context.engine_client.\
                get_subaccount_multi_products_open_orders(
                    product_ids=perp_pids, sender=raw.subaccount_hex)

        resp = self._read_retry("open_orders", _engine_leg)
        out: List[OpenOrderInfo] = []
        entries = getattr(resp, "product_orders", None) or []
        for entry in entries:
            pid = int(entry.product_id)
            sym = raw._pid_to_symbol.get(pid, "PID_%d" % pid)
            for o in (entry.orders or []):
                try:
                    amt = from_x18(o.amount)
                    oid = str(getattr(o, "digest", "") or "")
                    if not oid:
                        raise ValueError("order row without digest")
                    out.append(OpenOrderInfo(
                        coin=sym, oid=oid,
                        side="buy" if amt > 0 else "sell",
                        size=abs(float(amt)),
                        limit_px=float(from_x18(o.price_x18))
                        if getattr(o, "price_x18", None) is not None else None,
                        trigger_px=None, reduce_only=False, is_trigger=False,
                        raw={"product_id": pid}))
                except Exception as e:
                    self._reraise_harness(e)
                    raise ReadUnknown(
                        "open_orders: engine order row unparseable — aborting "
                        "the WHOLE read (one invisible order is the "
                        "false-naked class): %s" % e,
                        venue=VENUE, op="open_orders")

        for t in self._fetch_triggers_ccxt("open_orders"):
            dg = (t.get("info") or {}).get("digest")
            if not dg:
                continue
            try:
                out.append(OpenOrderInfo(
                    coin=str(t.get("coin") or t.get("symbol")),
                    oid=str(dg),
                    side=str(t.get("side") or "").lower(),
                    size=abs(float(t.get("amount", 0.0) or 0.0)),
                    limit_px=None, trigger_px=None,
                    reduce_only=bool(t.get("reduceOnly", True)),
                    is_trigger=True, raw=dict(t.get("info") or {})))
            except Exception as e:
                self._reraise_harness(e)
                raise ReadUnknown(
                    "open_orders: trigger row unparseable — aborting the "
                    "WHOLE read: %s" % e, venue=VENUE, op="open_orders")
        return out

    def list_open_sl_orders(self, coin: str) -> Sequence[str]:
        try:
            orders = self._fetch_triggers_ccxt("list_open_sl_orders")
        except ExchangeError as e:
            raise ReadUnknown(
                "list_open_sl_orders(%s): trigger-service read-back FAILED — "
                "SL liveness INDETERMINATE (not 'no SL'): %s" % (coin, e),
                venue=VENUE, op="list_open_sl_orders", coin=coin)
        out: List[str] = []
        for o in orders:
            if o.get("symbol") != coin and o.get("coin") != coin:
                continue
            t = str(o.get("type", "")).lower()
            info = o.get("info") or {}
            info_t = str(info.get("orderType", "")).lower()
            info_status = str(info.get("status", "")).lower()
            if ("trigger" in t or "stop" in t or "trigger" in info_t
                    or "stop" in info_t or "waiting" in info_status):
                oid = info.get("digest") or o.get("id")
                if oid:
                    out.append(str(oid))
        return out

    def list_reduce_only_triggers(self) -> Sequence[OpenOrderInfo]:
        out: List[OpenOrderInfo] = []
        for t in self._fetch_triggers_ccxt("list_reduce_only_triggers"):
            dg = (t.get("info") or {}).get("digest")
            if dg is None:
                continue
            try:
                out.append(OpenOrderInfo(
                    coin=str(t.get("coin") or t.get("symbol")),
                    oid=str(dg),
                    side=str(t.get("side") or "").lower(),
                    size=abs(float(t.get("amount", 0.0) or 0.0)),
                    limit_px=None, trigger_px=None,
                    reduce_only=bool(t.get("reduceOnly", True)),
                    is_trigger=True, raw=dict(t.get("info") or {})))
            except Exception as e:
                self._reraise_harness(e)
                raise ReadUnknown(
                    "list_reduce_only_triggers: row unparseable — aborting "
                    "(the sweep CANCELS on this listing): %s" % e,
                    venue=VENUE, op="list_reduce_only_triggers")
        return out

    def _matches_verified(self, pid: int, limit: int = 100,
                          op: str = "user_fills") -> List[Dict[str, Any]]:
        ""
        raw = self._raw
        from_x18 = _mod(raw)._from_x18

        def _do():
            from nado_protocol.indexer_client.types.query import (
                IndexerMatchesParams,
            )
            return raw._sdk.context.indexer_client.get_matches(
                IndexerMatchesParams(subaccounts=[raw.subaccount_hex],
                                     product_ids=[pid], limit=limit))

        data = self._read_retry(op, _do)
        matches = getattr(data, "matches", None) or []
        sym = raw._pid_to_symbol.get(pid, "PID_%d" % pid)
        out: List[Dict[str, Any]] = []
        for m in matches:
            try:
                amount_x18 = int(m.order.amount)
                base_filled = from_x18(m.base_filled)
                quote_filled = from_x18(m.quote_filled)
                price = (abs(quote_filled / base_filled)
                         if abs(base_filled) > 1e-12 else 0.0)
                fee = from_x18(getattr(m, "fee", "0") or "0")
                sub_idx = int(getattr(m, "submission_idx", 0) or 0)
                out.append({
                    "symbol": sym, "coin": sym,
                    "side": "buy" if amount_x18 > 0 else "sell",
                    "amount": abs(base_filled), "price": price,
                    "timestamp": 0, "submission_idx": sub_idx,
                    "fee": {"cost": fee}, "info": {"product_id": pid},
                })
            except Exception as e:
                self._reraise_harness(e)
                raise ReadUnknown(
                    "%s: match row unparseable (pid=%d) — aborting the read "
                    "(a persistently-unparseable fill must never be silently "
                    "invisible): %s" % (op, pid, e),
                    venue=VENUE, op=op)
        out.sort(key=lambda f: f["submission_idx"], reverse=True)
        return out

    def user_fills(self, max_age_sec: float = 60.0
                   ) -> Sequence[Mapping[str, Any]]:
        ""
        pos = self.open_positions()
        pids = set(self._touched_pids)
        for p in pos.values():
            try:
                pids.add(int(p.raw["product_id"]))
            except Exception:
                sym = p.coin
                try:
                    pids.add(self._raw._pid(sym))
                except Exception:
                    continue
        fills: List[Dict[str, Any]] = []
        for pid in sorted(pids):
            fills.extend(self._matches_verified(pid, limit=100,
                                                op="user_fills"))
        fills.sort(key=lambda f: f["submission_idx"], reverse=True)
        return fills

    def _matches_watermark(self, pid: int) -> Optional[int]:
        ""
        try:
            rows = self._matches_verified(pid, limit=5, op="fill_watermark")
        except ExchangeError:
            return None
        if not rows:
            return -1
        return max(r["submission_idx"] for r in rows)

    def market_open(self, coin: str, is_buy: bool, sz: float,
                    intended_px: Optional[float] = None,
                    allow_marketable: bool = True) -> FillResult:
        raw = self._raw
        try:
            pid = raw._pid(coin)
        except KeyError:
            raise VenueRejected("market_open: unknown Nado symbol %r" % coin,
                                reason="unknown_symbol", venue=VENUE,
                                op="market_open", coin=coin)
        if intended_px is not None and not allow_marketable:

            mark = self.mark_price(coin)
            if (is_buy and mark <= float(intended_px)) or \
               ((not is_buy) and mark >= float(intended_px)):
                raise VenueRejected(
                    "market_open(%s): level %.8g already through the book "
                    "(mark %.8g)" % (coin, float(intended_px), mark),
                    reason="immediately_marketable", venue=VENUE,
                    op="market_open", coin=coin)

        self._dry_block("market_open", coin)

        wm = self._matches_watermark(pid)
        try:
            baseline: Optional[Mapping[str, PositionInfo]] = \
                self.open_positions()
        except ExchangeError:
            baseline = None

        self._touched_pids.add(pid)
        try:
            resp = raw.market_open(coin, is_buy, sz)
        except Exception as e:
            self._reraise_harness(e)
            resp = {"response": {"data": {"statuses": [{"error": str(e)}]}}}

        st = self._first_status(resp)
        err = ""
        if "filled" in st:
            f = st["filled"] or {}
            try:
                avg = float(f.get("avgPx") or 0.0)
                size = float(f.get("totalSz") or 0.0)
            except (TypeError, ValueError):
                avg = size = 0.0
            if avg > 0.0 and size > 0.0:
                self.invalidate_positions_cache()
                return FillResult(coin=coin, is_buy=is_buy, avg_px=avg,
                                  size=size, requested_size=float(sz),
                                  oid=str(f.get("oid") or "") or None)
            err = "fill fields unparseable: %r" % (f,)
        elif "error" in st:
            err = str(st.get("error"))
            kind = _classify_write_err(err)
            if kind == "harness":
                raise AssertionError(err)
            if kind == "reject":
                raise VenueRejected(
                    "market_open(%s) rejected by venue: %s" % (coin, err),
                    reason=err, venue=VENUE, op="market_open", coin=coin)
        else:
            err = str(st)

        self.invalidate_positions_cache()
        fill, positive, landed = self._attribute_fill(
            pid, coin, is_buy, float(sz), wm, baseline)
        if fill is not None:
            return FillResult(coin=coin, is_buy=is_buy,
                              avg_px=float(fill["px"]),
                              size=float(fill["size"]),
                              requested_size=float(sz), oid=None)
        raise WriteUnconfirmed(
            "market_open(%s) ambiguous (%s) and venue-truth readback %s"
            % (coin, err,
               "shows NOTHING landed" if positive and not landed
               else ("shows a landed position delta but the fill px is "
                     "unattributable — reconcile before re-acting"
                     if landed else "itself FAILED")),
            may_have_landed=(True if landed else (False if positive else None)),
            venue=VENUE, op="market_open", coin=coin)

    def _attribute_fill(self, pid: int, coin: str, is_buy: bool, sz: float,
                        wm: Optional[int],
                        baseline: Optional[Mapping[str, PositionInfo]],
                        ) -> Tuple[Optional[Dict[str, float]], bool, bool]:
        ""
        want_side = "buy" if is_buy else "sell"
        positive = False
        landed = False
        for i in range(self.FILL_READBACK_ATTEMPTS):
            if wm is not None:
                try:
                    rows = self._matches_verified(pid, limit=25,
                                                  op="fill_readback")
                    positive = True
                    cum = num = 0.0
                    for f in rows:
                        if f["side"] != want_side:
                            continue
                        if f["submission_idx"] <= wm:
                            continue
                        if f["amount"] <= 0 or f["price"] <= 0:
                            continue
                        cum += f["amount"]
                        num += f["amount"] * f["price"]
                    if cum >= sz * 0.95 or \
                            (i == self.FILL_READBACK_ATTEMPTS - 1 and cum > 0):
                        return ({"px": num / cum, "size": cum}, True, True)
                    if cum > 0:
                        landed = True
                except ExchangeError:
                    pass
            if baseline is not None:
                try:
                    now_map = self._open_positions_force()
                    positive = True
                    pre = baseline.get(coin)
                    post = now_map.get(coin)
                    pre_sz = pre.size_signed if pre is not None else 0.0
                    post_sz = post.size_signed if post is not None else 0.0
                    delta = post_sz - pre_sz
                    good = delta > 1e-12 if is_buy else delta < -1e-12
                    if good:
                        landed = True
                        px = self._derive_fill_px(pre, post)
                        if px is not None and px > 0.0:
                            return ({"px": px, "size": abs(delta)},
                                    True, True)
                except ExchangeError:
                    pass
            if i < self.FILL_READBACK_ATTEMPTS - 1:
                time.sleep(0.15 * (i + 1))
        return (None, positive, landed)

    @staticmethod
    def _derive_fill_px(pre: Optional[PositionInfo],
                        post: Optional[PositionInfo]) -> Optional[float]:
        ""
        if post is None:
            return None
        if pre is None or abs(pre.size_signed) < 1e-12:
            return post.entry_px
        same_dir = (pre.size_signed > 0) == (post.size_signed > 0)
        grew = abs(post.size_signed) > abs(pre.size_signed) + 1e-12
        if same_dir and grew:
            s1, s2 = abs(pre.size_signed), abs(post.size_signed)
            px = (post.entry_px * s2 - pre.entry_px * s1) / (s2 - s1)
            return px if px > 0.0 else None
        return None

    def ensure_flat(self, coin: str) -> FlatResult:
        ""
        raw = self._raw
        try:
            pid = raw._pid(coin)
        except KeyError:
            raise ValueError("ensure_flat: unknown Nado symbol %r (caller "
                             "bug)" % coin)

        pos_map = self.open_positions()
        pos = pos_map.get(coin)
        if pos is None:
            return FlatResult(coin=coin, already_flat=True, closed_size=0.0)
        self._dry_block("ensure_flat", coin)
        total_to_close = abs(pos.size_signed)
        wm = self._matches_watermark(pid)
        self._touched_pids.add(pid)
        sent_any = False
        attempts = 0
        for attempts in range(1, self.CLOSE_ATTEMPTS + 1):
            try:
                raw._sdk.market.close_position(raw.subaccount_hex, pid)
                sent_any = True
            except Exception as e:
                self._reraise_harness(e)
                if _classify_write_err(str(e)) != "reject":
                    sent_any = True

            try:
                now_map = self._open_positions_force()
            except ExchangeError as e:
                raise WriteUnconfirmed(
                    "ensure_flat(%s): close attempt %d %s but the confirming "
                    "position readback FAILED — flatness UNPROVEN (never "
                    "reported as closed): %s"
                    % (coin, attempts,
                       "sent" if sent_any else "not-proven-sent", e),
                    may_have_landed=sent_any, venue=VENUE,
                    op="ensure_flat", coin=coin)
            if coin not in now_map:
                return FlatResult(
                    coin=coin, already_flat=False,
                    closed_size=total_to_close,
                    exit_avg_px=self._exit_px_from_matches(
                        pid, wm, close_is_buy=(pos.size_signed < 0)),
                    attempts=attempts)
            if attempts < self.CLOSE_ATTEMPTS:
                time.sleep(0.2 * attempts)
        residual = None
        try:
            residual = abs(self._open_positions_force()[coin].size_signed)
        except Exception as e:
            self._reraise_harness(e)
        raise WriteUnconfirmed(
            "ensure_flat(%s): %d close attempts exhausted, position still "
            "open (residual %s) — NAKED-position branch, escalate"
            % (coin, attempts, residual),
            may_have_landed=sent_any, venue=VENUE, op="ensure_flat",
            coin=coin)

    def _exit_px_from_matches(self, pid: int, wm: Optional[int],
                              close_is_buy: bool) -> Optional[float]:
        ""
        if wm is None:
            return None
        want = "buy" if close_is_buy else "sell"
        try:
            rows = self._matches_verified(pid, limit=25, op="exit_readback")
        except ExchangeError:
            return None
        cum = num = 0.0
        for f in rows:
            if f["side"] != want or f["submission_idx"] <= wm:
                continue
            if f["amount"] <= 0 or f["price"] <= 0:
                continue
            cum += f["amount"]
            num += f["amount"] * f["price"]
        return (num / cum) if cum > 0 else None

    def _snap_size(self, coin: str, sz: float) -> float:
        raw = self._raw
        X18 = _mod(raw).X18
        meta = raw.asset(coin)
        inc_x18 = meta.size_increment_x18 or \
            int(round(raw._size_increment_for(coin) * X18))
        return ((int(round(sz * X18)) // inc_x18) * inc_x18) / X18

    def _align_px(self, coin: str, px: float) -> float:
        raw = self._raw
        X18 = _mod(raw).X18
        tick = raw.asset(coin).tick_size or 0.0001
        tick_x18 = max(int(round(tick * X18)), 1)
        return ((int(round(px * X18)) // tick_x18) * tick_x18) / X18

    _RAW_TRIGGER_LIMIT_SLIP = 0.005

    def _fetch_trigger_rows_px(self, op: str) -> List[Dict[str, Any]]:
        ""
        raw = self._raw

        def _do():
            from nado_protocol.trigger_client.types.query import (
                ListTriggerOrdersParams,
                ListTriggerOrdersTx,
            )
            tc = raw._ensure_trigger_client()
            tx = ListTriggerOrdersTx(
                sender=raw.subaccount_hex,
                recvTime=int(time.time() * 1000) + 60_000)
            return tc.list_trigger_orders(ListTriggerOrdersParams(
                tx=tx, limit=100,
                status_types=["waiting_price", "waiting_dependency",
                              "triggering"]))

        try:
            resp = self._read_retry(op, _do)
        finally:
            self._guard_sessions()
        data = resp.data if hasattr(resp, "data") else resp
        from_x18 = _mod(raw)._from_x18
        out: List[Dict[str, Any]] = []
        for t in (getattr(data, "orders", None) or []):
            try:
                status = str(getattr(t, "status", "")).lower()
                if any(b in status for b in ("cancelled", "triggered",
                                             "error", "executing",
                                             "completed")):
                    continue
                od = t.order
                pid = int(od.product_id)
                sym = raw._pid_to_symbol.get(pid, "PID_%d" % pid)
                amt = from_x18(od.order.amount)

                px_raw = getattr(od.order, "priceX18",
                                 getattr(od.order, "price_x18", None))
                px = float(from_x18(px_raw)) if px_raw is not None else None
                out.append({
                    "coin": sym,
                    "side": "buy" if amt > 0 else "sell",
                    "reduce_only": True,
                    "amount": abs(float(amt)),
                    "digest": getattr(od, "digest", None),
                    "px": px,
                })
            except Exception as e:
                self._reraise_harness(e)
                raise ReadUnknown(
                    "%s: trigger row unparseable — aborting the WHOLE read "
                    "(per-item law): %s" % (op, e), venue=VENUE, op=op)
        return out

    def _trigger_px_targets(self, coin: str, is_buy: bool,
                            ref_px: float) -> Tuple[float, float]:
        ""
        slip = self._RAW_TRIGGER_LIMIT_SLIP
        limit = ref_px * (1 + slip) if is_buy else ref_px * (1 - slip)
        return (self._align_px(coin, ref_px), self._align_px(coin, limit))

    def _confirm_trigger(self, coin: str, is_buy: bool, sz: float,
                         ref_px: float) -> Optional[str]:
        ""
        want_side = "buy" if is_buy else "sell"
        raw = self._raw
        try:
            meta = raw.asset(coin)
            inc = (meta.size_increment_x18 / _mod(raw).X18) \
                if meta.size_increment_x18 else \
                raw._size_increment_for(coin)
            sz_tol = max(inc, abs(sz) * 1e-6)
            tick = float(meta.tick_size or 0.0001)
        except Exception as e:
            self._reraise_harness(e)
            sz_tol = max(abs(sz) * 1e-3, 1e-9)
            tick = max(abs(ref_px) * 1e-4, 1e-9)
        px_tol = tick * (1.0 + 1e-9) + 1e-12
        targets = self._trigger_px_targets(coin, is_buy, ref_px)
        read_err: Optional[ExchangeError] = None
        for i in range(self.CONFIRM_ATTEMPTS):
            try:
                live = self._fetch_trigger_rows_px("trigger_confirm")
                read_err = None
            except ExchangeError as e:
                read_err = e
                if i < self.CONFIRM_ATTEMPTS - 1:
                    time.sleep(0.15 * (i + 1))
                continue
            matches: List[str] = []
            for o in live:
                if o["coin"] != coin or o["side"] != want_side:
                    continue
                if not o["reduce_only"]:
                    continue
                if abs(o["amount"] - abs(sz)) > sz_tol:
                    continue
                px = o.get("px")
                if px is None or \
                        not any(abs(px - t) <= px_tol for t in targets):
                    continue
                if o.get("digest"):
                    matches.append(str(o["digest"]))
            uniq = sorted(set(matches))
            if len(uniq) == 1:
                return uniq[0]
            if len(uniq) > 1:
                raise WriteUnconfirmed(
                    "trigger confirm for %s: %d px-matching live triggers — "
                    "cannot uniquely identify OURS (exactly-1 law; adopting "
                    "a foreign trigger is the cancel-the-manual-SL naked "
                    "class)" % (coin, len(uniq)),
                    may_have_landed=True, venue=VENUE, op="trigger_confirm",
                    coin=coin)
            if i < self.CONFIRM_ATTEMPTS - 1:
                time.sleep(0.15 * (i + 1))
        if read_err is not None:
            raise WriteUnconfirmed(
                "trigger confirm read-back FAILED for %s — the trigger MAY be "
                "live (read error != absence; blind re-place is the "
                "duplicate-SL-stack class): %s" % (coin, read_err),
                may_have_landed=True, venue=VENUE, op="trigger_confirm",
                coin=coin)
        return None

    def _place_trigger_common(self, op: str, coin: str, is_buy: bool,
                              sz: float, ref_px: float, raw_call) -> str:
        ""
        self._dry_block(op, coin)
        try:
            resp = raw_call()
        except Exception as e:
            self._reraise_harness(e)
            resp = {"response": {"data": {"statuses": [{"error": str(e)}]}}}
        st = self._first_status(resp)
        raw_oid: Optional[str] = None
        err = ""
        if "resting" in st:
            raw_oid = str((st.get("resting") or {}).get("oid") or "") or None
            if raw_oid is None:
                err = "resting status without oid"
        else:
            err = str(st.get("error") or st)
            kind = _classify_write_err(err)
            if kind == "harness":
                raise AssertionError(err)
            if kind == "reject":
                raise VenueRejected(
                    "%s(%s) rejected by venue: %s" % (op, coin, err),
                    reason=err, venue=VENUE, op=op, coin=coin)

        snapped = self._snap_size(coin, sz) if sz > 0 else sz
        found = self._confirm_trigger(coin, is_buy, snapped or sz, ref_px)
        if found:
            if raw_oid is not None and found.lower() != raw_oid.lower():
                log.warning(
                    "%s(%s): raw-confirmed digest %s is NOT the px-matching "
                    "live trigger %s — the raw px-blind shape-match adopted "
                    "a foreign trigger; using the px-verified digest",
                    op, coin, raw_oid, found)
            self.invalidate_positions_cache()
            return found
        raise WriteUnconfirmed(
            "%s(%s): no px-matching live trigger after read-back (%s) — "
            "NOT placed (naked-success class killed)"
            % (op, coin, err or "raw acked %s" % raw_oid),
            may_have_landed=True, venue=VENUE, op=op, coin=coin)

    def trigger_sl(self, coin: str, is_buy: bool, sz: float,
                   trigger_px: float) -> SLOrderInfo:
        raw = self._raw
        oid = self._place_trigger_common(
            "trigger_sl", coin, is_buy, sz, trigger_px,
            lambda: raw.trigger_sl(coin, is_buy, sz, trigger_px))
        return SLOrderInfo(
            coin=coin, oid=oid,
            trigger_px=self._align_px(coin, trigger_px),
            size=self._snap_size(coin, sz),
            is_buy_to_close=bool(is_buy))

    def limit_reduce_only(self, coin: str, is_buy: bool, sz: float,
                          px: float) -> OpenOrderInfo:
        ""
        raw = self._raw
        oid = self._place_trigger_common(
            "limit_reduce_only", coin, is_buy, sz, px,
            lambda: raw.limit_reduce_only(coin, is_buy, sz, px))
        return OpenOrderInfo(
            coin=coin, oid=oid,
            side="buy" if is_buy else "sell",
            size=self._snap_size(coin, sz),
            limit_px=None,
            trigger_px=self._align_px(coin, px),
            reduce_only=True, is_trigger=True,
            raw={"venue": VENUE, "mechanics": "reduce-only price trigger "
                                              "(nado has no native TP limit)"})

    def cancel_sl_order(self, coin: str, oid: str) -> None:
        ""
        raw = self._raw
        oid = str(oid)
        self._dry_block("cancel_sl_order", coin)
        try:
            r = raw.cancel_sl_order(coin, oid)
        except Exception as e:
            self._reraise_harness(e)
            r = {}
        already_gone = bool(isinstance(r, dict) and r.get("already_gone"))

        for i in range(self.CONFIRM_ATTEMPTS):
            try:
                live = self._fetch_triggers_ccxt("cancel_confirm")
            except ExchangeError as e:
                raise WriteUnconfirmed(
                    "cancel_sl_order(%s, %s): cannot prove the order gone — "
                    "trigger listing read FAILED: %s" % (coin, oid, e),
                    may_have_landed=True, venue=VENUE,
                    op="cancel_sl_order", coin=coin)
            live_oids = set()
            for o in live:
                dg = (o.get("info") or {}).get("digest") or o.get("oid")
                if dg:
                    live_oids.add(str(dg).lower())
            if oid.lower() not in live_oids:
                return None
            if i < self.CONFIRM_ATTEMPTS - 1:
                time.sleep(0.15 * (i + 1))
        raise WriteUnconfirmed(
            "cancel_sl_order(%s, %s): cancel %s but the order is STILL LIVE "
            "on the trigger service — duplicate-SL race half, not swallowed"
            % (coin, oid,
               "reported-not-found" if already_gone else "sent"),
            may_have_landed=True, venue=VENUE, op="cancel_sl_order",
            coin=coin)

    def update_leverage(self, coin: str, leverage: int,
                        is_cross: bool = True) -> None:
        ""
        raw = self._raw
        try:
            meta = raw.asset(coin)
        except KeyError:
            raise VenueRejected(
                "update_leverage: unknown Nado symbol %r" % coin,
                reason="unknown_symbol", venue=VENUE,
                op="update_leverage", coin=coin)
        max_lev = int(getattr(meta, "max_leverage", 0) or 20)
        if int(leverage) > max_lev:
            raise VenueRejected(
                "update_leverage(%s): %dx requested but the product max is "
                "%dx and nado has no leverage knob to change it"
                % (coin, int(leverage), max_lev),
                reason="leverage_above_product_max (no venue knob)",
                venue=VENUE, op="update_leverage", coin=coin)
        return None

    CONTRACT_EXEMPT_PASSTHROUGH: Tuple[str, ...] = (
        "asset", "round_price", "slip_per_side", "funding_rate", "spot_usdc",
        "compute_realized_pnl",
    )

    def asset(self, *a: Any, **kw: Any) -> Any:
        ""
        return self._raw.asset(*a, **kw)

    def round_price(self, *a: Any, **kw: Any) -> Any:
        ""
        return self._raw.round_price(*a, **kw)

    def slip_per_side(self, *a: Any, **kw: Any) -> Any:
        ""
        return self._raw.slip_per_side(*a, **kw)

    def funding_rate(self, *a: Any, **kw: Any) -> Any:
        ""
        return self._raw.funding_rate(*a, **kw)

    def spot_usdc(self, *a: Any, **kw: Any) -> Any:
        ""
        return self._raw.spot_usdc(*a, **kw)

    def compute_realized_pnl(self, *a: Any, **kw: Any) -> Any:
        ""
        return self._raw.compute_realized_pnl(*a, **kw)

    def invalidate_positions_cache(self) -> None:
        self._summary_cache = None
        try:
            self._raw.invalidate_positions_cache()
        except Exception:
            pass

def build_client(raw: Any) -> NadoExchangeClient:
    ""
    return NadoExchangeClient(raw)

def get_client() -> NadoExchangeClient:
    ""
    from bot.config import Settings
    from bot.exchange_nado import NadoClient_

    return NadoExchangeClient(NadoClient_(Settings.from_env()))
