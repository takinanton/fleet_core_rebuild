""
from __future__ import annotations

import argparse
import logging
import os
import sys
import time
from dataclasses import dataclass
from typing import Optional

import requests

from bot.config import FX_EXCLUDE, settings
from bot.exchange_hl import api_to_coin, coin_to_api

log = logging.getLogger(__name__)

UNIVERSE_HIP3_ENABLE = os.getenv("UNIVERSE_HIP3_ENABLE", "1").strip().lower() not in ("0", "false", "no", "off")
UNIVERSE_SYMBOL_EXCLUDE: frozenset = frozenset(
    s.strip() for s in os.getenv("UNIVERSE_SYMBOL_EXCLUDE", "").split(",") if s.strip()
)

US29_ONLY_XYZ = os.getenv("US29_ONLY_XYZ", "0").strip().lower() in ("1", "true", "yes", "on")

_HL_INFO_URL = "https://api.hyperliquid.xyz/info"
_REQUEST_TIMEOUT_SEC = 15

_TIER1_MAIN: frozenset[str] = frozenset({
    "BTC", "ETH", "SOL", "XRP", "DOGE", "BNB", "AVAX", "ADA", "LINK",
    "SUI", "PEPE", "WIF", "TRX", "HYPE", "ARB", "OP", "APT",
})

_REGIME_COINS_DEFAULT = "xyz_VIX,xyz_DXY,xyz_SP500"
REGIME_COINS: frozenset[str] = frozenset(
    s.strip() for s in os.getenv("REGIME_COINS", _REGIME_COINS_DEFAULT).split(",") if s.strip()
)

@dataclass
class AssetTier:
    symbol: str
    tier: int
    vol_24h_usd: float
    note: str

class UniverseLoader:
    def __init__(self) -> None:
        self._cache: Optional[list[AssetTier]] = None
        self._cache_ts: float = 0.0

    def load(self, force_refresh: bool = False) -> list[AssetTier]:
        refresh_interval_sec = settings.universe_refresh_min * 60
        age = time.time() - self._cache_ts
        if not force_refresh and self._cache is not None and age < refresh_interval_sec:
            return self._cache
        result = _fetch_and_filter()
        self._cache = result
        self._cache_ts = time.time()
        return result

_loader = UniverseLoader()

def load_universe(force_refresh: bool = False) -> list[AssetTier]:
    ""
    return _loader.load(force_refresh=force_refresh)

def _fetch_metaAndAssetCtxs(dex: Optional[str] = None) -> tuple[list, list]:
    ""
    payload: dict = {"type": "metaAndAssetCtxs"}
    if dex:
        payload["dex"] = dex

    resp = requests.post(_HL_INFO_URL, json=payload, timeout=_REQUEST_TIMEOUT_SEC)
    resp.raise_for_status()
    data = resp.json()

    if not isinstance(data, list) or len(data) < 2:
        log.warning("metaAndAssetCtxs dex=%s returned unexpected shape", dex)
        return [], []

    meta = data[0]
    asset_ctxs = data[1]
    universe = meta.get("universe", []) if isinstance(meta, dict) else []
    if not isinstance(asset_ctxs, list):
        asset_ctxs = []
    return universe, asset_ctxs

def _fetch_and_filter() -> list[AssetTier]:
    ""
    min_vol = settings.universe_min_vol_usd_24h
    result: list[AssetTier] = []
    skipped_vol = 0
    skipped_fx = 0

    if US29_ONLY_XYZ:
        log.info("US29_ONLY_XYZ=1 — skipping native HL perps (xyz-only universe)")
        universe, asset_ctxs = [], []
    else:
        log.info("Fetching HL native perps from metaAndAssetCtxs")
        try:
            universe, asset_ctxs = _fetch_metaAndAssetCtxs(dex=None)
        except Exception as e:
            raise RuntimeError(
                f"HL metaAndAssetCtxs (main) failed — cannot load universe: {e}"
            ) from e

    for i, asset in enumerate(universe):
        api_name = asset.get("name", "")
        if not api_name:
            continue
        internal = api_to_coin(api_name)

        if internal in FX_EXCLUDE:
            skipped_fx += 1
            continue
        if internal in UNIVERSE_SYMBOL_EXCLUDE:
            log.debug("SKIP native %s: UNIVERSE_SYMBOL_EXCLUDE", internal)
            continue

        vol_24h = 0.0
        if i < len(asset_ctxs):
            try:
                vol_24h = float(asset_ctxs[i].get("dayNtlVlm", 0) or 0)
            except (TypeError, ValueError):
                vol_24h = 0.0

        if vol_24h < min_vol:
            skipped_vol += 1
            log.debug("SKIP native %s: dayNtlVlm=$%.0f < $%.0f", internal, vol_24h, min_vol)
            continue

        tier = 1 if internal in _TIER1_MAIN else 2
        result.append(AssetTier(symbol=internal, tier=tier,
                                vol_24h_usd=vol_24h, note="hl_native"))

    if not UNIVERSE_HIP3_ENABLE:
        log.info("UNIVERSE_HIP3_ENABLE=0 — skipping HIP-3 xyz dex (crypto-only universe)")
        xyz_universe, xyz_ctxs = [], []
    else:
        log.info("Fetching HIP-3 xyz perps from metaAndAssetCtxs dex=xyz")
        try:
            xyz_universe, xyz_ctxs = _fetch_metaAndAssetCtxs(dex="xyz")
        except Exception as e:
            log.warning("HIP-3 xyz fetch failed (continuing with main only): %s", e)
            xyz_universe, xyz_ctxs = [], []

    xyz_added: set[str] = set()

    for i, asset in enumerate(xyz_universe):
        api_name = asset.get("name", "")
        if not api_name:
            continue
        internal = api_to_coin(api_name)

        base = internal.split("_", 1)[1] if "_" in internal else internal
        if internal in FX_EXCLUDE or base in FX_EXCLUDE:
            skipped_fx += 1
            continue
        if internal in UNIVERSE_SYMBOL_EXCLUDE or base in UNIVERSE_SYMBOL_EXCLUDE:
            log.debug("SKIP xyz %s: UNIVERSE_SYMBOL_EXCLUDE", internal)
            continue

        vol_24h = 0.0
        if i < len(xyz_ctxs):
            try:
                vol_24h = float(xyz_ctxs[i].get("dayNtlVlm", 0) or 0)
            except (TypeError, ValueError):
                vol_24h = 0.0

        is_regime = internal in REGIME_COINS
        if not is_regime and vol_24h <= 0:
            log.debug("SKIP xyz %s: zero volume", internal)
            continue

        note = "regime_indicator" if is_regime else "hl_hip3"
        result.append(AssetTier(symbol=internal, tier=2,
                                vol_24h_usd=vol_24h, note=note))
        xyz_added.add(internal)

    if UNIVERSE_HIP3_ENABLE:
        for rc in REGIME_COINS:
            if rc not in xyz_added:
                log.warning("Regime coin %s not in xyz metaAndAssetCtxs — adding with vol=0", rc)
                result.append(AssetTier(symbol=rc, tier=2, vol_24h_usd=0.0,
                                        note="regime_indicator_forced"))

    result.sort(key=lambda a: (a.tier, -a.vol_24h_usd))

    top_n = settings.universe_top_n
    if top_n > 0:

        non_regime = [a for a in result if a.symbol not in REGIME_COINS]
        regime_assets = [a for a in result if a.symbol in REGIME_COINS]
        if len(non_regime) > top_n:
            log.info("Universe capped: %d → %d + %d regime (UNIVERSE_TOP_N=%d)",
                     len(non_regime), top_n, len(regime_assets), top_n)
            result = non_regime[:top_n] + regime_assets

        result.sort(key=lambda a: (a.tier, -a.vol_24h_usd))

    n_native = sum(1 for a in result if a.note == "hl_native")
    n_hip3 = sum(1 for a in result if a.note in ("hl_hip3", "regime_indicator", "regime_indicator_forced"))
    log.info(
        "HL universe: %d total (native=%d hip3=%d | skipped: vol=%d fx=%d)",
        len(result), n_native, n_hip3, skipped_vol, skipped_fx,
    )

    if not result:
        raise RuntimeError(
            f"HL universe: 0 tradeable markets after filtering. "
            f"Check UNIVERSE_MIN_VOL_USD_24H={min_vol:.0f}"
        )
    return result

def apply_depth_gate(
    universe: list,
    snapshot,
    liq_size_cap_pct: float,
    enabled: bool = True,
    worst_order_notional_usd=None,
) -> list:
    ""
    if not enabled:
        return universe
    if snapshot is None:
        log.debug("apply_depth_gate: snapshot=None — gate bypassed (fail-open)")
        return universe

    n_with_profile = sum(
        1 for a in universe
        if a.symbol not in REGIME_COINS and snapshot.get(a.symbol) is not None
    )
    fail_closed = n_with_profile > 0

    kept: list = []
    excluded: list = []
    for asset in universe:
        sym = asset.symbol

        if sym in REGIME_COINS:
            kept.append(asset)
            continue
        profile = snapshot.get(sym)
        if profile is None:

            if fail_closed:
                excluded.append(sym)
            else:
                kept.append(asset)
            continue
        size_capped_notional = liq_size_cap_pct * profile.avg_1h_vol_usd

        if worst_order_notional_usd is not None:
            test_notional = min(worst_order_notional_usd, size_capped_notional)
        else:
            test_notional = size_capped_notional
        depth = profile.depth_at_half_pct_usd
        if depth > 0 and test_notional <= depth:
            kept.append(asset)
        else:
            excluded.append(sym)
            log.debug(
                "depth_gate: EXCLUDE %s — order=%.0f (cap5pct=%.0f) depth_0.5pct=%.0f",
                sym, test_notional, size_capped_notional, depth,
            )
    if excluded and len(universe) and (len(excluded) / len(universe)) > 0.9:
        log.warning(
            "depth_gate ALARM: excluded %d/%d (>90%%) — snapshot likely lacks depth "
            "(check _source / depth_at_0.5pct_usd). Gate running on empty liquidity.",
            len(excluded), len(universe),
        )
    if excluded:
        log.info(
            "depth_gate: excluded %d/%d coins (size_cap > 0.5%% depth): %s",
            len(excluded), len(universe),
            ", ".join(excluded[:10]) + ("..." if len(excluded) > 10 else ""),
        )
    return kept

def print_universe() -> None:
    logging.basicConfig(level=logging.INFO)
    assets = load_universe(force_refresh=True)
    print(f"\n{'Symbol':<20} {'Tier':<6} {'24h Vol USD':>16}  Note")
    print("-" * 65)
    for a in assets:
        marker = " *REGIME*" if a.symbol in REGIME_COINS else ""
        print(f"{a.symbol:<20} {a.tier:<6} {a.vol_24h_usd:>16,.0f}  {a.note}{marker}")
    print(f"\nTotal: {len(assets)} symbols "
          f"(native={sum(1 for a in assets if a.note=='hl_native')} "
          f"hip3={sum(1 for a in assets if 'hip3' in a.note or 'regime' in a.note)})")

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="HL universe loader")
    parser.add_argument("--print", action="store_true", help="Print universe and exit")
    args = parser.parse_args()
    print_universe()
