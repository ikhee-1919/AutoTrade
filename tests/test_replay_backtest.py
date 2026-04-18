from __future__ import annotations

from datetime import datetime, timedelta

from app.backtest.replay import MinuteReplayBacktester, _resample_closes
from app.config.settings import Settings


def _candles_1m(n: int) -> list[dict[str, float | str]]:
    out = []
    price = 100.0
    start = datetime(2026, 1, 1, 0, 0, 0)
    for i in range(n):
        price *= 1.0005 if i % 7 else 0.999
        ts = (start + timedelta(minutes=i)).strftime("%Y-%m-%dT%H:%M:%S")
        out.append(
            {
                "ts": ts,
                "open": price,
                "high": price * 1.001,
                "low": price * 0.999,
                "close": price,
                "volume": 10 + (i % 5),
            }
        )
    return out


def test_resample_closes_counts() -> None:
    c1 = _candles_1m(120)
    c5, m5 = _resample_closes(c1, 5)
    c60, m60 = _resample_closes(c1, 60)
    assert len(c5) >= 24
    assert len(c60) >= 2
    assert len(m5) == len(c1)
    assert len(m60) == len(c1)


def test_minute_replay_backtester_runs(tmp_path) -> None:
    c1 = _candles_1m(5000)
    runner = MinuteReplayBacktester(Settings(mode="backtest"))
    result = runner.run(market="KRW-BTC", candles_1m=c1, output_dir=str(tmp_path))
    assert result.bars_1m == 5000
    assert result.trades >= 0
    assert 0.0 <= result.roundtrip_win_rate <= 1.0
    assert isinstance(result.exit_reason_counts, dict)
    assert result.cost_impact_estimate >= 0.0


def test_minute_replay_backtester_trading_days_with_warmup_slices_input(tmp_path) -> None:
    c1 = _candles_1m(32000)
    runner = MinuteReplayBacktester(Settings(mode="backtest"))
    import app.backtest.replay as replay_mod

    original_resample = replay_mod._resample_closes
    replay_mod._resample_closes = lambda candles, _interval: ([{"close": 1.0, "high": 1.0, "low": 1.0}], [0] * len(candles))
    try:
        result = runner.run(
            market="KRW-BTC",
            candles_1m=c1,
            output_dir=str(tmp_path),
            trading_days=5,
            warmup_days=15,
            enable_context_filters=False,
        )
    finally:
        replay_mod._resample_closes = original_resample
    # 5d trading + 15d warmup = 20d * 1440
    assert result.bars_1m == 28800
