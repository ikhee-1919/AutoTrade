from __future__ import annotations

from dataclasses import dataclass


@dataclass(slots=True)
class OrderbookTop:
    best_bid: float = 0.0
    best_ask: float = 0.0
    bid_size: float = 0.0
    ask_size: float = 0.0

    @property
    def spread_pct(self) -> float:
        if self.best_bid <= 0 or self.best_ask <= 0:
            return 1.0
        return (self.best_ask - self.best_bid) / self.best_bid

    @property
    def imbalance(self) -> float:
        denom = self.bid_size + self.ask_size
        if denom <= 0:
            return 0.0
        return (self.bid_size - self.ask_size) / denom


class OrderbookManager:
    def __init__(self) -> None:
        self._top: dict[str, OrderbookTop] = {}

    def update(self, market: str, best_bid: float, best_ask: float, bid_size: float, ask_size: float) -> None:
        self._top[market] = OrderbookTop(best_bid, best_ask, bid_size, ask_size)

    def get(self, market: str) -> OrderbookTop:
        return self._top.get(market, OrderbookTop())
