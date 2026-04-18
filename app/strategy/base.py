from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from typing import Any


@dataclass(slots=True)
class StrategyDecision:
    market: str
    score: int
    should_enter: bool
    reasons: list[str]
    meta: dict[str, Any] = field(default_factory=dict)


class Strategy(ABC):
    name: str

    @abstractmethod
    def evaluate(self, market: str, context: dict[str, Any]) -> StrategyDecision:
        raise NotImplementedError
