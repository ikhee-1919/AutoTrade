from __future__ import annotations

import json
import sqlite3
import threading
from pathlib import Path
from typing import Any


class SQLiteStorage:
    def __init__(self, db_path: str) -> None:
        self.db_path = db_path
        Path(db_path).parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.Lock()
        self._conn = sqlite3.connect(db_path, check_same_thread=False)
        self._conn.row_factory = sqlite3.Row

    def init_schema(self) -> None:
        with self._lock, self._conn:
            self._conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS candles (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    ts TEXT NOT NULL,
                    market TEXT NOT NULL,
                    timeframe INTEGER NOT NULL,
                    open REAL NOT NULL,
                    high REAL NOT NULL,
                    low REAL NOT NULL,
                    close REAL NOT NULL,
                    volume REAL NOT NULL
                );
                CREATE INDEX IF NOT EXISTS idx_candles_market_tf_ts ON candles(market, timeframe, ts);

                CREATE TABLE IF NOT EXISTS trades (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    ts TEXT NOT NULL,
                    market TEXT NOT NULL,
                    price REAL NOT NULL,
                    volume REAL NOT NULL,
                    side TEXT
                );

                CREATE TABLE IF NOT EXISTS orderbook_snapshots (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    ts TEXT NOT NULL,
                    market TEXT NOT NULL,
                    best_bid REAL,
                    best_ask REAL,
                    bid_size REAL,
                    ask_size REAL
                );

                CREATE TABLE IF NOT EXISTS orders (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    created_at TEXT NOT NULL,
                    identifier TEXT NOT NULL,
                    exchange_uuid TEXT,
                    market TEXT NOT NULL,
                    side TEXT NOT NULL,
                    ord_type TEXT NOT NULL,
                    price REAL,
                    volume REAL,
                    state TEXT NOT NULL,
                    raw TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS idx_orders_identifier ON orders(identifier);

                CREATE TABLE IF NOT EXISTS positions (
                    market TEXT PRIMARY KEY,
                    avg_price REAL NOT NULL,
                    quantity REAL NOT NULL,
                    opened_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL,
                    unrealized_pnl REAL NOT NULL DEFAULT 0
                );

                CREATE TABLE IF NOT EXISTS score_logs (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    ts TEXT NOT NULL,
                    market TEXT NOT NULL,
                    strategy TEXT NOT NULL,
                    score INTEGER NOT NULL,
                    reason TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS runtime_state (
                    key TEXT PRIMARY KEY,
                    value TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS fills (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    ts TEXT NOT NULL,
                    market TEXT NOT NULL,
                    side TEXT NOT NULL,
                    qty REAL NOT NULL,
                    price REAL NOT NULL,
                    fee REAL NOT NULL,
                    pnl REAL NOT NULL
                );
                """
            )

    def execute(self, query: str, params: tuple[Any, ...] = ()) -> None:
        with self._lock, self._conn:
            self._conn.execute(query, params)

    def executemany(self, query: str, rows: list[tuple[Any, ...]]) -> None:
        if not rows:
            return
        with self._lock, self._conn:
            self._conn.executemany(query, rows)

    def fetchall(self, query: str, params: tuple[Any, ...] = ()) -> list[sqlite3.Row]:
        with self._lock:
            cur = self._conn.execute(query, params)
            return cur.fetchall()

    def fetchone(self, query: str, params: tuple[Any, ...] = ()) -> sqlite3.Row | None:
        with self._lock:
            cur = self._conn.execute(query, params)
            return cur.fetchone()

    def upsert_state(self, key: str, value: dict[str, Any]) -> None:
        payload = json.dumps(value, ensure_ascii=False)
        self.execute(
            """
            INSERT INTO runtime_state(key, value) VALUES(?, ?)
            ON CONFLICT(key) DO UPDATE SET value = excluded.value
            """,
            (key, payload),
        )

    def get_state(self, key: str) -> dict[str, Any] | None:
        row = self.fetchone("SELECT value FROM runtime_state WHERE key=?", (key,))
        if not row:
            return None
        return json.loads(row["value"])

    def close(self) -> None:
        with self._lock:
            self._conn.close()
