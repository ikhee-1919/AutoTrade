from __future__ import annotations

from datetime import datetime, timezone

from app.portfolio.models import Position
from app.storage.repository import Repository


class PositionManager:
    def __init__(self, repository: Repository) -> None:
        self.repository = repository
        self.positions: dict[str, Position] = {p.market: p for p in repository.load_positions()}

    def has_position(self, market: str) -> bool:
        return market in self.positions and self.positions[market].quantity > 0

    def count(self) -> int:
        return sum(1 for p in self.positions.values() if p.quantity > 0)

    def upsert(self, market: str, avg_price: float, qty: float) -> None:
        pos = self.positions.get(market)
        now = datetime.now(timezone.utc).isoformat()
        if pos is None:
            pos = Position(market=market, avg_price=avg_price, quantity=qty)
            pos.opened_at = now
        else:
            pos.avg_price = avg_price
            pos.quantity = qty
        pos.updated_at = now
        self.positions[market] = pos
        self.repository.save_position(pos)

    def close(self, market: str) -> Position | None:
        pos = self.positions.pop(market, None)
        if pos:
            self.repository.delete_position(market)
        return pos
