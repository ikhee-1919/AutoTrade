from __future__ import annotations

from app.config.settings import RiskConfig
from app.risk.risk_manager import RiskManager


def test_risk_blocks_max_positions() -> None:
    rm = RiskManager(RiskConfig(max_positions=1))
    dec = rm.can_open(
        market="KRW-BTC",
        no_trade_markets=set(),
        open_position_count=1,
        has_open_position=False,
        has_open_order=False,
        spread_pct=0.001,
        order_krw=10000,
        daily_pnl=0,
    )
    assert not dec.allowed
    assert dec.reason == "max_positions_reached"
