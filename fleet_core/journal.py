""
from __future__ import annotations

import json
import logging
import sqlite3
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterator, Optional

import os

from bot.config import DB_PATH

log = logging.getLogger(__name__)

_PLACED_TRIGGER_OIDS_PATH: Path = DB_PATH.parent / "placed_trigger_oids.json"

def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()

@contextmanager
def _conn(db_path: Path = DB_PATH) -> Iterator[sqlite3.Connection]:
    db_path.parent.mkdir(parents=True, exist_ok=True)
    con = sqlite3.connect(db_path)
    con.row_factory = sqlite3.Row
    try:
        yield con
        con.commit()
    finally:
        con.close()

def init_db(db_path: Path = DB_PATH) -> None:
    with _conn(db_path) as con:
        con.executescript("...")

        existing = {r["name"] for r in con.execute("PRAGMA table_info(trades)").fetchall()}
        for col, definition in [
            ("walk_slip_pct", "REAL"),
            ("entry_intended", "REAL"),
            ("realized_r", "REAL"),
            ("sl_current", "REAL"),
            ("tp1", "REAL"),
            ("notional", "REAL"),
            ("tp1_order_id", "TEXT"),
            ("tp1_partial_done", "INTEGER NOT NULL DEFAULT 0"),
            ("tp1_fill_price", "REAL"),
            ("atr14", "REAL"),
            ("entry_bar_ts", "INTEGER"),
        ]:
            if col not in existing:
                con.execute(f"ALTER TABLE trades ADD COLUMN {col} {definition}")
                log.info("DB migrated: trades.%s added", col)

    log.info("DB initialized at %s", db_path)

def get_state(key: str, default: Optional[str] = None) -> Optional[str]:
    with _conn() as con:
        row = con.execute("SELECT value FROM bot_state WHERE key=?", (key,)).fetchone()
        return row["value"] if row else default

def set_state(key: str, value: str) -> None:
    with _conn() as con:
        con.execute(
            "INSERT OR REPLACE INTO bot_state(key, value) VALUES (?, ?)",
            (key, value),
        )

def insert_trade(
    coin: str,
    tf: str,
    entry: float,
    sl_initial: float,
    tp1: float,
    size: float,
    risk_dollars: float,
    notional: float,
    entry_intended: Optional[float] = None,
    walk_slip_pct: Optional[float] = None,
    entry_order_id: Optional[str] = None,
    notes: Optional[str] = None,
    direction: str = "long",
    atr14: Optional[float] = None,
    entry_bar_ts: Optional[int] = None,
    db_path: Path = DB_PATH,
) -> int:
    ""
    with _conn(db_path) as con:
        cur = con.execute(
            "...",
            (
                _now_iso(), coin, tf, direction,
                entry, entry_intended, sl_initial, sl_initial,
                tp1, size, risk_dollars, notional, walk_slip_pct,
                entry_order_id, _now_iso(), notes, atr14, entry_bar_ts,
            ),
        )
        trade_id = cur.lastrowid
    log.info("DB insert_trade id=%d %s %s entry=%.6f sl=%.6f tp1=%.6f", trade_id, coin, tf, entry, sl_initial, tp1)
    return trade_id

def insert_pending(
    coin: str, tf: str, direction: str, entry_intended: float, sl_initial: float,
    tp1: float, size: float, risk_dollars: float, notional: float,
    atr14: Optional[float] = None, entry_bar_ts: Optional[int] = None,
    db_path: Path = DB_PATH,
) -> int:
    ""
    with _conn(db_path) as con:
        cur = con.execute(
            "...",
            (
                _now_iso(), coin, tf, direction, entry_intended, entry_intended,
                sl_initial, sl_initial, tp1, size, risk_dollars, notional, atr14, entry_bar_ts,
            ),
        )
        trade_id = cur.lastrowid
    log.info("DB insert_pending id=%d %s %s (pre-order; promote-on-fill / delete-on-no-fill)",
             trade_id, coin, tf)
    return trade_id

def promote_pending(
    trade_id: int, entry: float, size: float,
    risk_dollars: Optional[float] = None, notional: Optional[float] = None,
    walk_slip_pct: Optional[float] = None, notes: Optional[str] = None,
    sl_initial: Optional[float] = None,
    db_path: Path = DB_PATH,
) -> None:
    ""
    sets = ["status='open'", "opened_at=?", "entry=?", "size=?"]
    vals: list = [_now_iso(), entry, size]
    if sl_initial is not None:
        sets.append("sl_initial=?"); vals.append(sl_initial)
        sets.append("sl_current=?"); vals.append(sl_initial)
    else:
        sets.append("sl_current=sl_initial")
    if risk_dollars is not None: sets.append("risk_dollars=?"); vals.append(risk_dollars)
    if notional is not None: sets.append("notional=?"); vals.append(notional)
    if walk_slip_pct is not None: sets.append("walk_slip_pct=?"); vals.append(walk_slip_pct)
    if notes is not None: sets.append("notes=?"); vals.append(notes)
    vals.append(trade_id)
    with _conn(db_path) as con:
        con.execute(f"UPDATE trades SET {', '.join(sets)} WHERE id=? AND status='pending'", vals)
    log.info("DB promote_pending id=%d -> open entry=%.6f size=%s", trade_id, entry, size)

def delete_pending(trade_id: int, db_path: Path = DB_PATH) -> None:
    ""
    with _conn(db_path) as con:
        con.execute("DELETE FROM trades WHERE id=? AND status='pending'", (trade_id,))

def pending_trades(db_path: Path = DB_PATH) -> list[sqlite3.Row]:
    with _conn(db_path) as con:
        return con.execute(
            "SELECT * FROM trades WHERE status='pending' ORDER BY id"
        ).fetchall()

def update_trade_sl(trade_id: int, new_sl: float, db_path: Path = DB_PATH) -> None:
    with _conn(db_path) as con:
        con.execute(
            "UPDATE trades SET sl_current=? WHERE id=?",
            (new_sl, trade_id),
        )

def update_trade_sl_order(trade_id: int, sl_order_id: str, db_path: Path = DB_PATH) -> None:
    with _conn(db_path) as con:
        con.execute(
            "UPDATE trades SET sl_order_id=? WHERE id=?",
            (sl_order_id, trade_id),
        )

def update_trade_tp_order(trade_id: int, tp1_order_id: Optional[str], db_path: Path = DB_PATH) -> None:
    with _conn(db_path) as con:
        con.execute(
            "UPDATE trades SET tp1_order_id=? WHERE id=?",
            (tp1_order_id, trade_id),
        )

def mark_tp1_partial(
    trade_id: int,
    tp1_fill_price: float,
    remaining_size: float,
    new_sl: float,
    db_path: Path = DB_PATH,
) -> None:
    ""
    with _conn(db_path) as con:
        con.execute(
            """
            UPDATE trades
            SET tp1_partial_done=1, tp1_fill_price=?, size=?, sl_current=?, tp1_order_id=NULL
            WHERE id=?
            """,
            (tp1_fill_price, remaining_size, new_sl, trade_id),
        )
    log.info(
        "DB mark_tp1_partial id=%d fill=%.6f remaining_size=%s be_sl=%.6f",
        trade_id, tp1_fill_price, remaining_size, new_sl,
    )

def close_trade(
    trade_id: int,
    exit_price: float,
    exit_reason: str,
    pnl_dollars: float,
    realized_r: float,
    db_path: Path = DB_PATH,
) -> None:
    with _conn(db_path) as con:
        con.execute(
            """
            UPDATE trades
            SET status='closed', closed_at=?, exit_price=?, exit_reason=?,
                pnl_dollars=?, realized_r=?
            WHERE id=?
            """,
            (_now_iso(), exit_price, exit_reason, pnl_dollars, realized_r, trade_id),
        )
    log.info(
        "DB close_trade id=%d reason=%s exit=%.6f pnl=%.2f r=%.2fR",
        trade_id, exit_reason, exit_price, pnl_dollars, realized_r,
    )

def open_trades(db_path: Path = DB_PATH) -> list[sqlite3.Row]:
    with _conn(db_path) as con:
        return con.execute(
            "SELECT * FROM trades WHERE status='open' ORDER BY opened_at"
        ).fetchall()

def coins_ever_traded(db_path: Path = DB_PATH) -> set:
    ""
    with _conn(db_path) as con:
        return {
            str(r["coin"])
            for r in con.execute("SELECT DISTINCT coin FROM trades").fetchall()
        }

def _load_placed_trigger_oids(path: Path = _PLACED_TRIGGER_OIDS_PATH) -> set:
    ""
    try:
        if path.exists():
            raw = json.loads(path.read_text(encoding="utf-8"))
            return {str(o) for o in (raw.get("oids", []) or []) if str(o) != ""}
    except Exception as e:
        log.warning("placed-trigger-oid registry: load failed (%s) — empty", e)
    return set()

def register_placed_trigger_oid(oid, path: Path = _PLACED_TRIGGER_OIDS_PATH) -> None:
    ""
    if oid is None:
        return
    oid_s = str(oid)
    if oid_s == "":
        return
    try:
        cur = _load_placed_trigger_oids(path)
        if oid_s in cur:
            return
        cur.add(oid_s)
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_suffix(".json.tmp")
        tmp.write_text(json.dumps({"oids": sorted(cur)}), encoding="utf-8")
        os.replace(tmp, path)
    except Exception as e:
        log.warning("placed-trigger-oid registry: append failed for %s (%s)", oid_s, e)

def oids_ever_placed(db_path: Path = DB_PATH) -> set:
    ""
    with _conn(db_path) as con:
        rows = con.execute(
            "SELECT sl_order_id, tp1_order_id FROM trades"
        ).fetchall()
    out: set = _load_placed_trigger_oids()
    for r in rows:
        for oid in (r["sl_order_id"], r["tp1_order_id"]):
            if oid is not None and str(oid) != "":
                out.add(str(oid))
    return out

def insert_rejected(
    coin: str,
    tf: str,
    trigger_price: Optional[float],
    entry_price: Optional[float],
    sl_price: Optional[float],
    reason: str,
    walk_slip_pct: Optional[float] = None,
    vol_1h_usd: Optional[float] = None,
    direction: str = "long",
    db_path: Path = DB_PATH,
) -> None:
    with _conn(db_path) as con:
        con.execute(
            """
            INSERT INTO rejected_signals (
                created_at, coin, tf, direction,
                trigger_price, entry_price, sl_price, reason,
                walk_slip_pct, vol_1h_usd
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                _now_iso(), coin, tf, direction,
                trigger_price, entry_price, sl_price, reason[:500],
                walk_slip_pct, vol_1h_usd,
            ),
        )
