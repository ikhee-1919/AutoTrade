from __future__ import annotations

import json
from datetime import datetime, timezone
from typing import Any

from app.portfolio.models import Position
from app.storage.db import SQLiteStorage


class Repository:
    def __init__(self, db: SQLiteStorage) -> None:
        self.db = db

    def save_candles(self, market: str, timeframe: int, candles: list[dict[str, Any]]) -> None:
        rows = []
        for c in candles:
            rows.append(
                (
                    c["ts"],
                    market,
                    timeframe,
                    float(c["open"]),
                    float(c["high"]),
                    float(c["low"]),
                    float(c["close"]),
                    float(c["volume"]),
                )
            )
        self.db.executemany(
            """
            INSERT INTO candles(ts, market, timeframe, open, high, low, close, volume)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """,
            rows,
        )

    def load_recent_candles(self, market: str, timeframe: int, limit: int) -> list[dict[str, float | str]]:
        rows = self.db.fetchall(
            """
            SELECT ts, open, high, low, close, volume
            FROM candles
            WHERE market=? AND timeframe=?
            ORDER BY ts DESC
            LIMIT ?
            """,
            (market, timeframe, limit),
        )
        out = []
        for row in reversed(rows):
            out.append({
                "ts": row["ts"],
                "open": float(row["open"]),
                "high": float(row["high"]),
                "low": float(row["low"]),
                "close": float(row["close"]),
                "volume": float(row["volume"]),
            })
        return out

    def save_trade(self, market: str, ts: str, price: float, volume: float, side: str) -> None:
        self.db.execute(
            "INSERT INTO trades(ts, market, price, volume, side) VALUES (?, ?, ?, ?, ?)",
            (ts, market, price, volume, side),
        )

    def save_orderbook_snapshot(self, market: str, ts: str, best_bid: float, best_ask: float, bid_size: float, ask_size: float) -> None:
        self.db.execute(
            """
            INSERT INTO orderbook_snapshots(ts, market, best_bid, best_ask, bid_size, ask_size)
            VALUES (?, ?, ?, ?, ?, ?)
            """,
            (ts, market, best_bid, best_ask, bid_size, ask_size),
        )

    def save_order(self, payload: dict[str, Any]) -> None:
        self.db.execute(
            """
            INSERT INTO orders(created_at, identifier, exchange_uuid, market, side, ord_type, price, volume, state, raw)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                datetime.now(timezone.utc).isoformat(),
                payload.get("identifier", ""),
                payload.get("uuid"),
                payload.get("market", ""),
                payload.get("side", ""),
                payload.get("ord_type", ""),
                payload.get("price"),
                payload.get("volume"),
                payload.get("state", "wait"),
                json.dumps(payload, ensure_ascii=False),
            ),
        )

    def update_order_state(self, identifier: str, state: str) -> None:
        self.db.execute("UPDATE orders SET state=? WHERE identifier=?", (state, identifier))

    def save_position(self, position: Position) -> None:
        self.db.execute(
            """
            INSERT INTO positions(market, avg_price, quantity, opened_at, updated_at, unrealized_pnl)
            VALUES (?, ?, ?, ?, ?, ?)
            ON CONFLICT(market) DO UPDATE SET
                avg_price=excluded.avg_price,
                quantity=excluded.quantity,
                updated_at=excluded.updated_at,
                unrealized_pnl=excluded.unrealized_pnl
            """,
            (
                position.market,
                position.avg_price,
                position.quantity,
                position.opened_at,
                position.updated_at,
                position.unrealized_pnl,
            ),
        )

    def delete_position(self, market: str) -> None:
        self.db.execute("DELETE FROM positions WHERE market=?", (market,))

    def load_positions(self) -> list[Position]:
        rows = self.db.fetchall("SELECT * FROM positions")
        return [
            Position(
                market=row["market"],
                avg_price=float(row["avg_price"]),
                quantity=float(row["quantity"]),
                opened_at=row["opened_at"],
                updated_at=row["updated_at"],
                unrealized_pnl=float(row["unrealized_pnl"]),
            )
            for row in rows
        ]

    def save_score_log(self, market: str, strategy: str, score: int, reason: str) -> None:
        self.db.execute(
            "INSERT INTO score_logs(ts, market, strategy, score, reason) VALUES (?, ?, ?, ?, ?)",
            (datetime.now(timezone.utc).isoformat(), market, strategy, score, reason),
        )

    def save_fill(self, market: str, side: str, qty: float, price: float, fee: float, pnl: float) -> None:
        self.db.execute(
            "INSERT INTO fills(ts, market, side, qty, price, fee, pnl) VALUES (?, ?, ?, ?, ?, ?, ?)",
            (datetime.now(timezone.utc).isoformat(), market, side, qty, price, fee, pnl),
        )

    def recent_daily_pnl(self) -> float:
        rows = self.db.fetchall("SELECT pnl FROM fills WHERE ts >= datetime('now', '-1 day')")
        return sum(float(r["pnl"]) for r in rows)
