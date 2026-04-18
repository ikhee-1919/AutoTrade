from __future__ import annotations

from app.config.settings import StrategyConfig
from app.strategy.regime_router import RegimeRouterStrategy, RegimeSnapshot


def _candles(n: int, base: float = 100.0, drift: float = 0.002) -> list[dict[str, float]]:
    out: list[dict[str, float]] = []
    price = base
    for i in range(n):
        price *= 1.0 + drift
        out.append(
            {
                "open": price * 0.999,
                "high": price * 1.002,
                "low": price * 0.998,
                "close": price,
                "volume": 200.0 + (i % 20) * 10.0,
            }
        )
    return out


def test_doge_score_bias_plus5() -> None:
    strat = RegimeRouterStrategy(StrategyConfig())
    context = {
        "candles_5": _candles(120, base=100.0, drift=0.003),
        "candles_15": _candles(120, base=100.0, drift=0.002),
        "candles_60": _candles(120, base=1000.0, drift=0.0015),
        "candles_240": _candles(120, base=1000.0, drift=0.0012),
        "candles_1": _candles(120, base=100.0, drift=0.0008),
        "trade_buy_ratio": 0.62,
        "orderbook_imbalance": 0.2,
        "spread_pct": 0.001,
        "avg_notional_5m": 30_000_000.0,
    }
    regime = RegimeSnapshot("trend_long", breadth=0.7, btc_adx_4h=28.0, btc_adx_1h=24.0, reason="test")
    btc_decision = strat.evaluate("KRW-BTC", context, regime)
    doge_decision = strat.evaluate("KRW-DOGE", context, regime)
    assert doge_decision.score == btc_decision.score + 5
