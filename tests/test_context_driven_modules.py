from __future__ import annotations

from datetime import datetime, timedelta

from app.backtest.market_context import build_market_context_feed
from app.backtest.trade_manager import evaluate_trade_manager_state
from app.backtest.trade_planner import build_trade_plan


def _gen_1m_series(days: int, base: float, drift_per_day: float) -> list[dict[str, float | str]]:
    rows: list[dict[str, float | str]] = []
    px = base
    start = datetime(2025, 1, 1)
    for d in range(days):
        day = (start + timedelta(days=d)).strftime("%Y-%m-%d")
        for m in range(60 * 24):
            px *= 1.0 + (drift_per_day / (60.0 * 24.0))
            rows.append(
                {
                    "ts": f"{day}T{m // 60:02d}:{m % 60:02d}:00",
                    "open": px * 0.999,
                    "high": px * 1.001,
                    "low": px * 0.998,
                    "close": px,
                    "volume": 10.0,
                }
            )
    return rows


def test_market_context_feed_has_daily_snapshots() -> None:
    btc = _gen_1m_series(days=140, base=100_000_000.0, drift_per_day=0.0015)
    eth = _gen_1m_series(days=140, base=3_000_000.0, drift_per_day=0.0012)
    doge = _gen_1m_series(days=140, base=200.0, drift_per_day=0.0009)
    feed = build_market_context_feed(
        {
            "KRW-BTC": btc,
            "KRW-ETH": eth,
            "KRW-DOGE": doge,
        },
        btc_market="KRW-BTC",
        basket_markets=["KRW-BTC", "KRW-ETH", "KRW-DOGE"],
    )
    assert len(feed) > 100
    last = feed[sorted(feed.keys())[-1]]
    assert isinstance(last.market_ok, bool)
    assert 0.0 <= last.breadth <= 1.0


def test_trade_planner_requires_rr() -> None:
    plan = build_trade_plan(
        entry_price=100.0,
        structure_support=99.4,
        sweep_low=99.3,
        atr_5m=0.5,
        objective1=101.2,
        objective2=102.5,
        risk_amount=10_000.0,
    )
    assert plan.valid is True
    assert plan.rr_to_obj1 >= 1.2
    assert plan.rr_to_obj2 >= 2.0
    assert plan.size > 0.0


def test_trade_manager_decay_and_invalidation() -> None:
    decay = evaluate_trade_manager_state(
        hold_bars=3,
        validation_window=2,
        max_hold_bars=30,
        price=100.05,
        reclaim_anchor=100.2,
        invalidation_price=99.2,
        unrealized_r=0.05,
        tp1_hit=False,
        validated=False,
    )
    assert decay.action == "reduce"
    assert decay.reason == "thesis_not_confirmed"

    invalid = evaluate_trade_manager_state(
        hold_bars=1,
        validation_window=2,
        max_hold_bars=30,
        price=99.1,
        reclaim_anchor=100.2,
        invalidation_price=99.2,
        unrealized_r=-1.0,
        tp1_hit=False,
        validated=False,
    )
    assert invalid.action == "exit_all"
    assert invalid.reason == "hard_invalidation"
