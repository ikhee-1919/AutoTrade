from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Literal

from app.config.settings import StrategyConfig
from app.strategy.base import StrategyDecision
from app.utils.indicators import adx, atr, ema, rsi, sma

Regime = Literal["risk_off", "cautious", "trend_long", "range_rebound"]
Archetype = Literal["none", "pullback_continuation", "liquidity_sweep_reclaim", "breakout_retest", "range_bounce"]


@dataclass(slots=True)
class RegimeSnapshot:
    regime: Regime
    breadth: float
    btc_adx_4h: float
    btc_adx_1h: float
    reason: str


class RegimeRouterStrategy:
    name = "regime_router_liquidity_structure_entry_hybrid_exit_v2"

    def __init__(self, cfg: StrategyConfig) -> None:
        self.cfg = cfg

    @staticmethod
    def classify_regime(
        btc_4h: list[dict[str, Any]],
        btc_1h: list[dict[str, Any]],
        breadth: float,
    ) -> RegimeSnapshot:
        if len(btc_4h) < 60 or len(btc_1h) < 60:
            return RegimeSnapshot("risk_off", breadth, 0.0, 0.0, "insufficient_btc_tf_data")

        c4 = [float(x["close"]) for x in btc_4h]
        h4 = [float(x["high"]) for x in btc_4h]
        l4 = [float(x["low"]) for x in btc_4h]
        c1 = [float(x["close"]) for x in btc_1h]
        h1 = [float(x["high"]) for x in btc_1h]
        l1 = [float(x["low"]) for x in btc_1h]

        e20_4 = ema(c4, 20)[-1]
        e50_4 = ema(c4, 50)[-1]
        e20_1 = ema(c1, 20)[-1]
        e50_1 = ema(c1, 50)[-1]
        adx_4 = adx(h4, l4, c4, 14)[-1]
        adx_1 = adx(h1, l1, c1, 14)[-1]
        dist_4 = abs(e20_4 - e50_4) / max(1e-9, e50_4)

        btc_low_break = c1[-1] < min(c1[-30:-5]) and c1[-1] < e20_1
        strong_bear = e20_4 < e50_4 and e20_1 < e50_1 and adx_4 > 24 and breadth < 0.40 and btc_low_break
        if strong_bear:
            return RegimeSnapshot("risk_off", breadth, adx_4, adx_1, "btc_strong_bear_low_break")

        trend_up = e20_4 > e50_4 and e20_1 > e50_1 and adx_4 > 20 and breadth >= 0.48
        if trend_up:
            return RegimeSnapshot("trend_long", breadth, adx_4, adx_1, "btc_uptrend")

        range_ok = dist_4 < 0.015 and adx_1 < 22 and 0.38 <= breadth <= 0.62
        if range_ok:
            return RegimeSnapshot("range_rebound", breadth, adx_4, adx_1, "btc_range")

        return RegimeSnapshot("cautious", breadth, adx_4, adx_1, "mixed_market")

    def evaluate(
        self,
        market: str,
        context: dict[str, Any],
        regime: RegimeSnapshot,
    ) -> StrategyDecision:
        if regime.regime == "risk_off":
            return StrategyDecision(market, 0, False, ["risk_off_no_entry"], {"structure_score": 0, "setup_ready": False})

        if regime.regime in {"range_rebound", "cautious"}:
            return self._evaluate_entry(market, context, regime, is_range=True)
        return self._evaluate_entry(market, context, regime, is_range=False)

    def _evaluate_entry(
        self,
        market: str,
        context: dict[str, Any],
        regime: RegimeSnapshot,
        is_range: bool,
    ) -> StrategyDecision:
        reasons: list[str] = []
        m1 = context.get("candles_1", [])
        m5 = context.get("candles_5", [])
        m15 = context.get("candles_15", [])
        h1 = context.get("candles_60", [])
        h4 = context.get("candles_240", [])
        trade_buy_ratio = float(context.get("trade_buy_ratio", 0.5))
        spread_pct = float(context.get("spread_pct", 0.0))
        avg_notional_5m = float(context.get("avg_notional_5m", 0.0))

        if len(m1) < 30 or len(m5) < 80 or len(m15) < 30 or len(h1) < 60 or len(h4) < 60:
            return StrategyDecision(market, 0, False, ["insufficient_candle_data"], {"structure_score": 0, "setup_ready": False})

        # Minimal hard gates only.
        if spread_pct > 0.006:
            return StrategyDecision(market, 0, False, ["gate_spread_wide"], {"structure_score": 0, "setup_ready": False})
        if avg_notional_5m < 12_000_000:
            return StrategyDecision(market, 0, False, ["gate_low_notional"], {"structure_score": 0, "setup_ready": False})

        m5_close = [float(x["close"]) for x in m5]
        m5_open = [float(x["open"]) for x in m5]
        m5_high = [float(x["high"]) for x in m5]
        m5_low = [float(x["low"]) for x in m5]
        m5_volume = [float(x["volume"]) for x in m5]
        m15_close = [float(x["close"]) for x in m15]
        h1_close = [float(x["close"]) for x in h1]
        h1_high = [float(x["high"]) for x in h1]
        h1_low = [float(x["low"]) for x in h1]
        h4_close = [float(x["close"]) for x in h4]
        m1_close = [float(x["close"]) for x in m1]

        h1_e20 = ema(h1_close, 20)
        h1_e50 = ema(h1_close, 50)
        h4_e20 = ema(h4_close, 20)
        h4_e50 = ema(h4_close, 50)
        h1_adx = adx(h1_high, h1_low, h1_close, 14)[-1]
        m5_e20 = ema(m5_close, 20)
        m15_e20 = ema(m15_close, 20)
        m1_e9 = ema(m1_close, 9)
        m5_atr = atr(m5_high, m5_low, m5_close, 14)[-1]
        m5_rsi = rsi(m5_close, 14)
        m5_vol_ma = sma(m5_volume, 20)

        # setup window signals (last 6 bars, not same-bar all-or-nothing)
        structure_signals = 0
        structure_score = 0

        recent_low = min(m5_low[-12:-2])
        sweep_recent = any(m5_low[idx] < recent_low for idx in range(len(m5_low) - 6, len(m5_low) - 1))
        reclaim_now = m5_close[-1] > min(m5_close[-6:-1]) and m5_close[-1] > m5_open[-1]
        liquidity_sweep = sweep_recent and reclaim_now
        if liquidity_sweep:
            structure_signals += 1
            structure_score += 12
            reasons.append("liquidity_sweep")

        last_bear_idx = None
        for idx in range(len(m5_open) - 12, len(m5_open) - 1):
            if idx >= 0 and m5_close[idx] < m5_open[idx]:
                last_bear_idx = idx
        ob_reaction = False
        if last_bear_idx is not None:
            ob_low = m5_low[last_bear_idx]
            ob_high = m5_high[last_bear_idx]
            touched = any(m5_low[k] <= ob_high and m5_low[k] >= (ob_low - 0.4 * m5_atr) for k in range(len(m5_low) - 6, len(m5_low)))
            ob_reaction = touched and m5_close[-1] > ob_high
        if ob_reaction:
            structure_signals += 1
            structure_score += 12
            reasons.append("orderblock_reaction")

        fvg_reaction = any(m5_low[k] > m5_high[k - 2] for k in range(max(2, len(m5_low) - 6), len(m5_low)))
        if fvg_reaction:
            structure_signals += 1
            structure_score += 8
            reasons.append("fvg_reaction")

        sr_level = max(m5_high[-24:-6])
        sr_flip = any(m5_close[k] > sr_level for k in range(len(m5_close) - 6, len(m5_close))) and m5_low[-1] >= (sr_level - 0.35 * m5_atr)
        if sr_flip:
            structure_signals += 1
            structure_score += 8
            reasons.append("sr_flip")

        retest_ok = m5_close[-1] > m5_e20[-1] and any(m5_low[k] <= m5_e20[k] for k in range(len(m5_low) - 6, len(m5_low)))
        if retest_ok:
            structure_signals += 1
            structure_score += 10
            reasons.append("retest_success")

        # MTF (bonus, not hard gate)
        mtf_score = 0
        if h1_close[-1] > h1_e20[-1] and m15_close[-1] > m15_e20[-1] and m5_close[-1] > m5_e20[-1]:
            mtf_score += 10
            reasons.append("mtf_1h_15m_5m")
        elif m15_close[-1] > m15_e20[-1] and m5_close[-1] > m5_e20[-1]:
            mtf_score += 6
            reasons.append("mtf_15m_5m")
        if m1_close[-1] > m1_e9[-1]:
            mtf_score += 4
            reasons.append("m1_precision")

        support_score = 0
        if m5_volume[-1] >= m5_vol_ma[-1] * 1.1:
            support_score += 10
            reasons.append("volume_ok")
        if m5_rsi[-1] > m5_rsi[-2]:
            support_score += 6
            reasons.append("rsi_recover")
        adx_fit = h1_adx < 24 if is_range else h1_adx >= 16
        if adx_fit:
            support_score += 6
            reasons.append("adx_fit")
        if trade_buy_ratio >= 0.5:
            support_score += 4
            reasons.append("btc_sync")
        if regime.breadth >= 0.45:
            support_score += 4
            reasons.append("breadth_bonus")

        score = structure_score + mtf_score + support_score

        # 4 entry archetypes
        m15_support_ok = m15_close[-1] > m15_e20[-1] and min(m15_close[-3:]) >= min(m15_close[-8:-3])
        m5_hold_ok = len(m5_low) >= 4 and min(m5_low[-2:]) >= min(m5_low[-4:-2])
        pullback_strong_trend = (h1_e20[-1] > h1_e50[-1]) and (h4_e20[-1] > h4_e50[-1]) and h1_adx >= 18
        pullback = (
            pullback_strong_trend
            and m15_support_ok
            and retest_ok
            and m5_hold_ok
            and (ob_reaction or sr_flip)
        )
        sweep_reclaim = liquidity_sweep and (ob_reaction or fvg_reaction) and m1_close[-1] > m1_e9[-1]
        breakout_retest = sr_flip and retest_ok and m5_volume[-1] > m5_vol_ma[-1]
        range_bounce = is_range and liquidity_sweep and (fvg_reaction or ob_reaction)

        archetype: Archetype = "none"
        if pullback:
            archetype = "pullback_continuation"
        elif sweep_reclaim:
            archetype = "liquidity_sweep_reclaim"
        elif breakout_retest:
            archetype = "breakout_retest"
        elif range_bounce:
            archetype = "range_bounce"

        # reduced hard requirements: trend + volume + structure>=2
        trend_gate = (h1_e20[-1] > h1_e50[-1]) if not is_range else True
        volume_gate = m5_volume[-1] >= m5_vol_ma[-1]
        structure_gate = structure_signals >= 2
        setup_ready = trend_gate and volume_gate and structure_gate and archetype != "none"

        total_threshold = 68 if not is_range else 63
        structure_threshold = 25 if not is_range else 22
        if regime.regime == "cautious":
            total_threshold += 3

        should_enter = setup_ready and structure_score >= structure_threshold and score >= total_threshold
        if regime.regime == "cautious" and archetype not in {"range_bounce", "liquidity_sweep_reclaim"}:
            should_enter = False
            reasons.append("cautious_only_range_or_sweep")
        if not should_enter:
            reasons.append("entry_not_triggered")

        # archetype-dependent edge target and position scale
        edge_mult = 1.15
        if archetype == "breakout_retest":
            edge_mult = 1.30
        elif archetype == "liquidity_sweep_reclaim":
            edge_mult = 1.10
        elif archetype == "pullback_continuation":
            edge_mult = 1.15
        elif archetype == "range_bounce":
            edge_mult = 1.12
        if structure_score >= 40:
            edge_mult = max(1.05, edge_mult - 0.05)
        size_scale = 1.0
        if regime.regime == "cautious":
            size_scale = 0.45

        return StrategyDecision(
            market=market,
            score=score,
            should_enter=should_enter,
            reasons=reasons,
            meta={
                "setup_ready": setup_ready,
                "structure_score": structure_score,
                "structure_signals": structure_signals,
                "mtf_score": mtf_score,
                "support_score": support_score,
                "archetype": archetype,
                "edge_mult": edge_mult,
                "size_scale": size_scale,
                "total_threshold": total_threshold,
                "structure_threshold": structure_threshold,
            },
        )
