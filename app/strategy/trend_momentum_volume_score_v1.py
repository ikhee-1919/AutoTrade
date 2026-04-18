from __future__ import annotations

from typing import Any

from app.config.settings import StrategyConfig
from app.strategy.base import Strategy, StrategyDecision
from app.utils.indicators import ema, macd, rsi, sma


class TrendMomentumVolumeScoreV1(Strategy):
    name = "trend_momentum_volume_score_v1"

    def __init__(self, config: StrategyConfig, threshold: int) -> None:
        self.config = config
        self.threshold = threshold

    def evaluate(self, market: str, context: dict[str, Any]) -> StrategyDecision:
        reasons: list[str] = []
        score = 0

        h1 = context.get("candles_60", [])
        m5 = context.get("candles_5", [])
        trade_buy_ratio = float(context.get("trade_buy_ratio", 0.5))
        orderbook_imbalance = float(context.get("orderbook_imbalance", 0.0))

        if len(h1) < 60 or len(m5) < 60:
            return StrategyDecision(market, 0, False, ["insufficient_candle_data"])

        h1_close = [float(c["close"]) for c in h1]
        m5_close = [float(c["close"]) for c in m5]
        m5_volume = [float(c["volume"]) for c in m5]

        ema20_h1 = ema(h1_close, 20)
        ema50_h1 = ema(h1_close, 50)
        ema20_m5 = ema(m5_close, 20)
        rsi_m5 = rsi(m5_close, 14)
        _, _, hist = macd(m5_close)
        vol_ma20 = sma(m5_volume, 20)

        h1_trend_ok = ema20_h1[-1] > ema50_h1[-1]
        h1_price_ok = h1_close[-1] > ema20_h1[-1]
        if h1_trend_ok:
            score += self.config.one_hour_trend_weight
            reasons.append("h1_ema20_above_ema50")
        if h1_price_ok:
            score += self.config.one_hour_price_weight
            reasons.append("price_above_h1_ema20")

        pulled_back = min(m5_close[-5:-1]) < ema20_m5[-3]
        reclaimed = m5_close[-1] > ema20_m5[-1]
        pullback_ok = pulled_back and reclaimed
        if pulled_back and reclaimed:
            score += self.config.pullback_reclaim_weight
            reasons.append("m5_pullback_then_reclaim")

        rsi_now = rsi_m5[-1]
        rsi_prev = rsi_m5[-2]
        rsi_ok = (rsi_prev < 50 <= rsi_now) or (45 <= rsi_now <= 55 and rsi_now > rsi_prev)
        if rsi_ok:
            score += self.config.rsi_weight
            reasons.append("rsi_turn_up")

        macd_ok = hist[-1] > hist[-2]
        if macd_ok:
            score += self.config.macd_weight
            reasons.append("macd_hist_improving")

        volume_ok = m5_volume[-1] >= vol_ma20[-1] * 1.5
        if volume_ok:
            score += self.config.volume_weight
            reasons.append("volume_surge")

        tape_ok = (
            trade_buy_ratio > self.config.tape_buy_ratio_threshold
            or orderbook_imbalance > self.config.orderbook_imbalance_threshold
        )
        if tape_ok:
            score += self.config.tape_orderbook_weight
            reasons.append("tape_or_orderbook_support")

        threshold = self.config.market_entry_score_overrides.get(market, self.threshold)
        gates_ok = True
        if self.config.require_h1_trend_alignment and not (h1_trend_ok and h1_price_ok):
            gates_ok = False
            reasons.append("gate_h1_trend_alignment_failed")
        if self.config.require_pullback_reclaim and not pullback_ok:
            gates_ok = False
            reasons.append("gate_pullback_failed")
        if self.config.require_volume_surge and not volume_ok:
            gates_ok = False
            reasons.append("gate_volume_failed")
        if self.config.require_rsi_or_macd and not (rsi_ok or macd_ok):
            gates_ok = False
            reasons.append("gate_momentum_failed")

        return StrategyDecision(
            market=market,
            score=score,
            should_enter=(score >= threshold) and gates_ok,
            reasons=reasons,
        )
