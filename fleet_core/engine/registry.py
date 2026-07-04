""
from __future__ import annotations

import json
import logging
import sqlite3
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Iterator, Optional, Set

log = logging.getLogger(__name__)

VALID_KINDS = ("sl", "tp1", "protective")

_SCHEMA = """
CREATE TABLE IF NOT EXISTS placed_trigger_oids (
    oid TEXT PRIMARY KEY,
    coin TEXT NOT NULL,
    trade_id INTEGER,
    placed_at TEXT NOT NULL,
    kind TEXT NOT NULL
);
"""

def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()

@contextmanager
def _conn(db_path) -> Iterator[sqlite3.Connection]:
    ""
    con = sqlite3.connect(str(db_path), timeout=5.0)
    con.row_factory = sqlite3.Row
    try:
        con.execute("PRAGMA busy_timeout=5000")
        try:
            con.execute("PRAGMA journal_mode=WAL")
        except sqlite3.Error:
            pass
        yield con
        con.commit()
    finally:
        con.close()

def ensure_table(con: sqlite3.Connection) -> None:
    con.executescript(_SCHEMA)

def register_oid_conn(con: sqlite3.Connection, oid, coin: str,
                      trade_id: Optional[int] = None,
                      kind: str = "sl") -> bool:
    ""
    if oid is None or str(oid) == "":
        return False
    if kind not in VALID_KINDS:
        raise ValueError(f"registry: kind must be one of {VALID_KINDS}, got {kind!r}")
    ensure_table(con)
    con.execute(
        "INSERT OR IGNORE INTO placed_trigger_oids(oid, coin, trade_id, placed_at, kind)"
        " VALUES (?, ?, ?, ?, ?)",
        (str(oid), str(coin), trade_id, _now_iso(), kind),
    )
    return True

def register_oid(db_path, oid, coin: str, trade_id: Optional[int] = None,
                 kind: str = "sl") -> bool:
    ""
    if oid is None or str(oid) == "":
        return False
    if kind not in VALID_KINDS:
        raise ValueError(f"registry: kind must be one of {VALID_KINDS}, got {kind!r}")
    try:
        with _conn(db_path) as con:
            register_oid_conn(con, oid, coin, trade_id=trade_id, kind=kind)
        return True
    except Exception as e:
        log.critical("placed_trigger_oids: durable INSERT FAILED for oid=%s coin=%s "
                     "(%s) — sweeps degrade to conservative FENCED for this oid",
                     oid, coin, e)
        return False

def registry_oids(db_path) -> Set[str]:
    ""
    with _conn(db_path) as con:
        ensure_table(con)
        return {str(r["oid"]) for r in
                con.execute("SELECT oid FROM placed_trigger_oids").fetchall()}

def is_bot_own(db_path, oid) -> bool:
    ""
    if oid is None or str(oid) == "":
        return False
    with _conn(db_path) as con:
        ensure_table(con)
        row = con.execute("SELECT 1 FROM placed_trigger_oids WHERE oid=?",
                          (str(oid),)).fetchone()
        return row is not None

def _load_legacy_json(path: Optional[Path]) -> Set[str]:
    ""
    if path is None:
        return set()
    try:
        p = Path(path)
        if p.exists():
            raw = json.loads(p.read_text(encoding="utf-8"))
            return {str(o) for o in (raw.get("oids", []) or []) if str(o) != ""}
    except Exception as e:
        log.warning("placed_trigger_oids: legacy json load failed (%s) — empty", e)
    return set()

def oids_ever_placed(db_path, legacy_json_path=None) -> Set[str]:
    ""
    out: Set[str] = _load_legacy_json(legacy_json_path)
    with _conn(db_path) as con:
        ensure_table(con)
        out |= {str(r["oid"]) for r in
                con.execute("SELECT oid FROM placed_trigger_oids").fetchall()}
        cols = {r["name"] for r in con.execute("PRAGMA table_info(trades)").fetchall()}
        if {"sl_order_id", "tp1_order_id"} <= cols:
            for r in con.execute(
                    "SELECT sl_order_id, tp1_order_id FROM trades").fetchall():
                for oid in (r["sl_order_id"], r["tp1_order_id"]):
                    if oid is not None and str(oid) != "":
                        out.add(str(oid))
    return out

def seed_from_sources(con: sqlite3.Connection,
                      legacy_json_path=None) -> int:
    ""
    ensure_table(con)
    before = con.execute("SELECT COUNT(*) FROM placed_trigger_oids").fetchone()[0]
    cols = {r["name"] for r in con.execute("PRAGMA table_info(trades)").fetchall()}
    if {"sl_order_id", "tp1_order_id"} <= cols:
        for r in con.execute(
                "SELECT id, coin, sl_order_id, tp1_order_id FROM trades").fetchall():
            if r["sl_order_id"]:
                register_oid_conn(con, r["sl_order_id"], r["coin"],
                                  trade_id=r["id"], kind="sl")
            if r["tp1_order_id"]:
                register_oid_conn(con, r["tp1_order_id"], r["coin"],
                                  trade_id=r["id"], kind="tp1")
    for oid in sorted(_load_legacy_json(legacy_json_path)):

        register_oid_conn(con, oid, "legacy_json", trade_id=None, kind="sl")
    after = con.execute("SELECT COUNT(*) FROM placed_trigger_oids").fetchone()[0]
    return int(after - before)
