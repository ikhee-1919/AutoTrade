from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone

from app.config.settings import RiskConfig


@dataclass(slots=True)
class RiskDecision:
    allowed: bool
    reason: str


class RiskManager:
    def __init__(self, config: RiskConfig) -> None:
        self.config = config
        self.cooldowns: dict[str, float] = {}
        self.consecutive_losses = 0
        self.daily_start_equity = 0.0

    def initialize_daily_limit(self, equity: float) -> None:
        if self.daily_start_equity == 0.0:
            self.daily_start_equity = equity

    def can_open(
        self,
        market: str,
        no_trade_markets: set[str],
        open_position_count: int,
        has_open_position: bool,
        has_open_order: bool,
        spread_pct: float,
        order_krw: float,
        daily_pnl: float,
    ) -> RiskDecision:
        if market in no_trade_markets:
            return RiskDecision(False, "no_trade_market")
        hour = datetime.now(timezone.utc).hour
        if hour in self.config.blocked_hours:
            return RiskDecision(False, "blocked_hour")
        if has_open_position:
            return RiskDecision(False, "position_exists")
        if has_open_order:
            return RiskDecision(False, "open_order_exists")
        if open_position_count >= self.config.max_positions:
            return RiskDecision(False, "max_positions_reached")
        if order_krw < self.config.min_order_krw:
            return RiskDecision(False, "below_min_order")
        if spread_pct > self.config.max_spread_pct:
            return RiskDecision(False, "spread_too_wide")
        if market in self.cooldowns and self.cooldowns[market] > datetime.now(timezone.utc).timestamp():
            return RiskDecision(False, "cooldown_active")
        if self.daily_start_equity > 0:
            limit = -self.daily_start_equity * self.config.daily_loss_limit_pct
            if daily_pnl <= limit:
                return RiskDecision(False, "daily_loss_limit_hit")
        if self.consecutive_losses >= self.config.max_consecutive_losses:
            return RiskDecision(False, "consecutive_loss_limit_hit")
        return RiskDecision(True, "ok")

    def on_position_closed(self, market: str, pnl: float) -> None:
        if pnl < 0:
            self.consecutive_losses += 1
        else:
            self.consecutive_losses = 0
        self.cooldowns[market] = datetime.now(timezone.utc).timestamp() + self.config.symbol_cooldown_sec

    def calc_order_budget(self, total_equity_krw: float) -> float:
        if self.config.position_size_fixed_krw > 0:
            return self.config.position_size_fixed_krw
        return total_equity_krw * self.config.position_size_pct
