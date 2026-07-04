""

from __future__ import annotations

import abc
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, Mapping, Optional, Sequence

if TYPE_CHECKING:
    import pandas as pd

__all__ = [
    "ExchangeError",
    "ReadUnknown",
    "StaleData",
    "WriteUnconfirmed",
    "VenueRejected",
    "RateLimited",
    "PositionInfo",
    "FillResult",
    "SLOrderInfo",
    "OpenOrderInfo",
    "FlatResult",
    "ExchangeClient",
]

class ExchangeError(RuntimeError):
    ""

    def __init__(self, msg: str, *, venue: str = "", op: str = "",
                 coin: str = "") -> None:
        super().__init__(msg)
        self.venue = venue
        self.op = op
        self.coin = coin

class ReadUnknown(ExchangeError):
    ""

class StaleData(ReadUnknown):
    ""

    def __init__(self, msg: str, *, age_sec: Optional[float] = None,
                 tolerance_sec: Optional[float] = None, **kw: Any) -> None:
        super().__init__(msg, **kw)
        self.age_sec = age_sec
        self.tolerance_sec = tolerance_sec

class WriteUnconfirmed(ExchangeError):
    ""

    def __init__(self, msg: str, *, may_have_landed: Optional[bool] = None,
                 **kw: Any) -> None:
        super().__init__(msg, **kw)
        self.may_have_landed = may_have_landed

class VenueRejected(ExchangeError):
    ""

    def __init__(self, msg: str, *, reason: str, code: Any = None,
                 **kw: Any) -> None:
        super().__init__(msg, **kw)
        self.reason = reason
        self.code = code

class RateLimited(ExchangeError):
    ""

def _require(cond: bool, msg: str) -> None:
    if not cond:
        raise ValueError(msg)

@dataclass(frozen=True)
class PositionInfo:
    ""
    coin: str
    size_signed: float
    entry_px: float
    leverage: Optional[float] = None
    margin_used_usd: Optional[float] = None
    liquidation_px: Optional[float] = None
    unrealized_pnl: Optional[float] = None
    raw: Mapping[str, Any] = field(default_factory=dict, repr=False,
                                   compare=False)

    def __post_init__(self) -> None:
        _require(bool(self.coin), "PositionInfo: coin required")
        _require(self.size_signed != 0.0,
                 f"PositionInfo({self.coin}): size_signed must be non-zero")
        _require(self.entry_px > 0.0,
                 f"PositionInfo({self.coin}): entry_px must be > 0")

    @property
    def is_long(self) -> bool:
        return self.size_signed > 0

@dataclass(frozen=True)
class FillResult:
    ""
    coin: str
    is_buy: bool
    avg_px: float
    size: float
    requested_size: float
    oid: Optional[str] = None
    readback_verified: bool = True

    def __post_init__(self) -> None:
        _require(self.readback_verified is True,
                 f"FillResult({self.coin}): readback_verified must be True by "
                 "construction — raise WriteUnconfirmed instead of building an "
                 "unverified FillResult")
        _require(self.avg_px > 0.0,
                 f"FillResult({self.coin}): avg_px must be > 0 (real fill VWAP,"
                 " never mark/reference)")
        _require(self.size > 0.0,
                 f"FillResult({self.coin}): size must be > 0 (an unfilled order"
                 " is VenueRejected/WriteUnconfirmed, not a zero-size fill)")
        _require(self.requested_size > 0.0,
                 f"FillResult({self.coin}): requested_size must be > 0")

    @property
    def fill_ratio(self) -> float:
        return self.size / self.requested_size

@dataclass(frozen=True)
class SLOrderInfo:
    ""
    coin: str
    oid: str
    trigger_px: float
    size: float
    is_buy_to_close: bool
    position_wide: bool = False
    readback_verified: bool = True

    def __post_init__(self) -> None:
        _require(self.readback_verified is True,
                 f"SLOrderInfo({self.coin}): readback_verified must be True by "
                 "construction — raise WriteUnconfirmed if the trigger cannot "
                 "be confirmed live")
        _require(bool(self.oid),
                 f"SLOrderInfo({self.coin}): oid required (a fabricated or "
                 "missing oid is the naked-success class)")
        _require(self.trigger_px > 0.0,
                 f"SLOrderInfo({self.coin}): trigger_px must be > 0")
        _require(self.size > 0.0 or self.position_wide,
                 f"SLOrderInfo({self.coin}): size must be > 0 unless "
                 "position_wide")

@dataclass(frozen=True)
class OpenOrderInfo:
    ""
    coin: str
    oid: str
    side: str
    size: float
    limit_px: Optional[float] = None
    trigger_px: Optional[float] = None
    reduce_only: bool = False
    is_trigger: bool = False
    raw: Mapping[str, Any] = field(default_factory=dict, repr=False,
                                   compare=False)

    def __post_init__(self) -> None:
        _require(bool(self.coin) and bool(self.oid),
                 "OpenOrderInfo: coin and oid required")
        _require(self.side in ("buy", "sell"),
                 f"OpenOrderInfo({self.coin}): side must be 'buy'|'sell', got "
                 f"{self.side!r}")

@dataclass(frozen=True)
class FlatResult:
    ""
    coin: str
    already_flat: bool
    closed_size: float
    exit_avg_px: Optional[float] = None
    attempts: int = 1
    verified_flat: bool = True

    def __post_init__(self) -> None:
        _require(self.verified_flat is True,
                 f"FlatResult({self.coin}): verified_flat must be True by "
                 "construction — raise WriteUnconfirmed instead")
        _require(self.closed_size >= 0.0,
                 f"FlatResult({self.coin}): closed_size must be >= 0")
        if self.already_flat:
            _require(self.closed_size == 0.0,
                     f"FlatResult({self.coin}): already_flat implies "
                     "closed_size == 0")
        if self.exit_avg_px is not None:
            _require(self.exit_avg_px > 0.0,
                     f"FlatResult({self.coin}): exit_avg_px must be > 0 or "
                     "None")

class ExchangeClient(abc.ABC):
    ""

    @abc.abstractmethod
    def market_open(self, coin: str, is_buy: bool, sz: float,
                    intended_px: Optional[float] = None,
                    allow_marketable: bool = True) -> FillResult:
        ""

    @abc.abstractmethod
    def ensure_flat(self, coin: str) -> FlatResult:
        ""

    @abc.abstractmethod
    def trigger_sl(self, coin: str, is_buy: bool, sz: float,
                   trigger_px: float) -> SLOrderInfo:
        ""

    @abc.abstractmethod
    def cancel_sl_order(self, coin: str, oid: str) -> None:
        ""

    @abc.abstractmethod
    def limit_reduce_only(self, coin: str, is_buy: bool, sz: float,
                          px: float) -> OpenOrderInfo:
        ""

    @abc.abstractmethod
    def update_leverage(self, coin: str, leverage: int,
                        is_cross: bool = True) -> None:
        ""

    @abc.abstractmethod
    def open_positions(self) -> Mapping[str, PositionInfo]:
        ""

    @abc.abstractmethod
    def open_orders(self) -> Sequence[OpenOrderInfo]:
        ""

    @abc.abstractmethod
    def list_open_sl_orders(self, coin: str) -> Sequence[str]:
        ""

    @abc.abstractmethod
    def list_reduce_only_triggers(self) -> Sequence[OpenOrderInfo]:
        ""

    @abc.abstractmethod
    def mark_price(self, coin: str, max_age_sec: float = 5.0) -> float:
        ""

    @abc.abstractmethod
    def candles(self, coin: str, interval: str, limit: int = 200,
                max_stale_bars: float = 1.0) -> "pd.DataFrame":
        ""

    @abc.abstractmethod
    def equity_with_upnl(self) -> float:
        ""

    @abc.abstractmethod
    def account_value(self) -> float:
        ""

    @abc.abstractmethod
    def margin_used_usd(self) -> float:
        ""

    @abc.abstractmethod
    def position_liquidation(self, coin: str) -> Optional[float]:
        ""

    @abc.abstractmethod
    def user_fills(self, max_age_sec: float = 60.0) -> Sequence[Mapping[str, Any]]:
        ""

    def invalidate_positions_cache(self) -> None:
        ""
        return None
