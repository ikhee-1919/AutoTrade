from __future__ import annotations

from typing import Any

from app.strategy.base import StrategyDecision


class ScoreEngine:
    def __init__(self) -> None:
        self.latest_scores: dict[str, StrategyDecision] = {}

    def evaluate(self, market: str, strategy_context: dict[str, Any], strategy: Any) -> StrategyDecision:
        decision = strategy.evaluate(market, strategy_context)
        self.latest_scores[market] = decision
        return decision
