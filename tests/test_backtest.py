from __future__ import annotations

from app.backtest.runner import BacktestRunner
from app.config.settings import Settings


def _candles(n: int) -> list[dict[str, float | str]]:
    out = []
    p = 100.0
    for i in range(n):
        p *= 1.001 if i % 5 else 0.999
        out.append({
            "ts": f"t{i}",
            "open": p,
            "high": p * 1.01,
            "low": p * 0.99,
            "close": p,
            "volume": 1000 + i,
        })
    return out


def test_backtest_runs() -> None:
    runner = BacktestRunner(Settings(mode="backtest"))
    result = runner.run("KRW-BTC", _candles(400), _candles(400), output_dir="/tmp/backtest_test")
    assert result.trades >= 0
    assert -1.0 <= result.total_return_pct <= 10.0
