from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timezone


@dataclass(slots=True)
class Position:
    market: str
    avg_price: float
    quantity: float
    opened_at: str = field(default_factory=lambda: datetime.now(timezone.utc).isoformat())
    updated_at: str = field(default_factory=lambda: datetime.now(timezone.utc).isoformat())
    unrealized_pnl: float = 0.0


@dataclass(slots=True)
class OrderRecord:
    identifier: str
    market: str
    side: str
    ord_type: str
    price: float | None
    volume: float | None
    state: str
    exchange_uuid: str | None = None
