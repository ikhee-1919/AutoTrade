from __future__ import annotations

from app.config.settings import StrategyConfig
from app.strategy.trend_momentum_volume_score_v1 import TrendMomentumVolumeScoreV1


def _candles(n: int, start: float, step: float) -> list[dict[str, float | str]]:
    out = []
    price = start
    for i in range(n):
        out.append({
            "ts": f"t{i}",
            "open": price,
            "high": price * 1.01,
            "low": price * 0.99,
            "close": price,
            "volume": 100 + i,
        })
        price += step
    return out


def test_strategy_scores_trend_context() -> None:
    strategy = TrendMomentumVolumeScoreV1(StrategyConfig(), threshold=70)
    decision = strategy.evaluate(
        "KRW-TEST",
        {
            "candles_60": _candles(120, 100, 1.0),
            "candles_5": _candles(120, 100, 0.2),
            "trade_buy_ratio": 0.6,
            "orderbook_imbalance": 0.2,
        },
    )
    assert decision.score >= 0
    assert isinstance(decision.reasons, list)
