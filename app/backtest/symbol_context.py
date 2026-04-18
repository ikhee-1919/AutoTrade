from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from app.utils.indicators import ema, sma


@dataclass(slots=True)
class SymbolContextSnapshot:
    symbol_ok: bool
    symbol_trend_ok: bool
    structure_4h_ok: bool
    rs_ok: bool
    liq_ok: bool
    direction: str
    liquidity_class: str
    rs_slope_20: float
    symbol_trend_state: str
    symbol_trend_valid: bool
    symbol_trend_required_days: int
    symbol_trend_available_days: int
    symbol_trend_reason: str
    structure_4h_state: str
    structure_4h_valid: bool
    structure_4h_required_bars: int
    structure_4h_available_bars: int
    structure_4h_reason: str
    rs_state: str
    rs_valid: bool
    rs_required_days: int
    rs_available_days: int
    rs_reason: str
    liq_state: str
    liq_valid: bool
    liq_reason: str


def _state(
    *,
    passed: bool,
    available: int,
    required: int,
    pass_reason: str,
    fail_reason: str,
) -> tuple[str, bool, str]:
    if available < required:
        return (
            "insufficient_history",
            False,
            f"insufficient_history(need={required},have={available})",
        )
    if passed:
        return ("pass", True, pass_reason)
    return ("fail", True, fail_reason)


def _slope_last(series: list[float], n: int) -> float:
    if len(series) < n:
        return 0.0
    return (series[-1] - series[-n]) / max(1.0, float(n - 1))


def classify_liquidity_class(avg_notional_5m: float, spread_pct: float, atr_ratio_5m: float) -> str:
    if avg_notional_5m >= 3_000_000_000 and spread_pct <= 0.0018 and atr_ratio_5m <= 0.02:
        return "L1"
    if avg_notional_5m >= 700_000_000 and spread_pct <= 0.0040 and atr_ratio_5m <= 0.035:
        return "L2"
    return "L3"


def evaluate_symbol_context(
    daily_closes_symbol: list[float],
    daily_closes_btc: list[float],
    h4_closes: list[float],
    avg_notional_5m: float,
    spread_pct: float,
    atr_ratio_5m: float,
    liquidity_floor: float = 12_000_000.0,
) -> SymbolContextSnapshot:
    sma_days = 120
    rs_days = 20
    h4_required = 50
    liq_class = classify_liquidity_class(avg_notional_5m, spread_pct, atr_ratio_5m)
    liq_pass = avg_notional_5m >= liquidity_floor
    liq_state = "pass" if liq_pass else "fail"
    liq_valid = True
    liq_reason = "liq_above_floor" if liq_pass else "liq_below_floor"
    liq_ok = liq_state != "fail"

    symbol_trend_pass = False
    if len(daily_closes_symbol) >= sma_days:
        symbol_trend_pass = daily_closes_symbol[-1] > sma(daily_closes_symbol, sma_days)[-1]
    symbol_trend_state, symbol_trend_valid, symbol_trend_reason = _state(
        passed=symbol_trend_pass,
        available=len(daily_closes_symbol),
        required=sma_days,
        pass_reason="symbol_close_above_sma120",
        fail_reason="symbol_close_below_sma120",
    )
    symbol_trend_ok = symbol_trend_state != "fail"

    structure_4h_pass = False
    if len(h4_closes) >= h4_required:
        e20 = ema(h4_closes, 20)[-1]
        e50 = ema(h4_closes, 50)[-1]
        structure_4h_pass = h4_closes[-1] > e20 and e20 >= e50
    structure_4h_state, structure_4h_valid, structure_4h_reason = _state(
        passed=structure_4h_pass,
        available=len(h4_closes),
        required=h4_required,
        pass_reason="h4_structure_bullish",
        fail_reason="h4_structure_not_bullish",
    )
    structure_4h_ok = structure_4h_state != "fail"

    rs_pass = False
    rs_slope = 0.0
    rs_available = min(len(daily_closes_symbol), len(daily_closes_btc))
    if rs_available >= max(30, rs_days):
        n = min(len(daily_closes_symbol), len(daily_closes_btc))
        rs = [
            daily_closes_symbol[i - n] / max(1e-9, daily_closes_btc[i - n])
            for i in range(n)
        ]
        rs_slope = _slope_last(rs, rs_days)
        rs_pass = rs_slope >= 0.0
    rs_state, rs_valid, rs_reason = _state(
        passed=rs_pass,
        available=rs_available,
        required=max(30, rs_days),
        pass_reason="rs_slope_non_negative",
        fail_reason="rs_slope_negative",
    )
    rs_ok = rs_state != "fail"

    symbol_ok = symbol_trend_ok and structure_4h_ok and rs_ok and liq_ok
    return SymbolContextSnapshot(
        symbol_ok=symbol_ok,
        symbol_trend_ok=symbol_trend_ok,
        structure_4h_ok=structure_4h_ok,
        rs_ok=rs_ok,
        liq_ok=liq_ok,
        direction="long_only",
        liquidity_class=liq_class,
        rs_slope_20=rs_slope,
        symbol_trend_state=symbol_trend_state,
        symbol_trend_valid=symbol_trend_valid,
        symbol_trend_required_days=sma_days,
        symbol_trend_available_days=len(daily_closes_symbol),
        symbol_trend_reason=symbol_trend_reason,
        structure_4h_state=structure_4h_state,
        structure_4h_valid=structure_4h_valid,
        structure_4h_required_bars=h4_required,
        structure_4h_available_bars=len(h4_closes),
        structure_4h_reason=structure_4h_reason,
        rs_state=rs_state,
        rs_valid=rs_valid,
        rs_required_days=max(30, rs_days),
        rs_available_days=rs_available,
        rs_reason=rs_reason,
        liq_state=liq_state,
        liq_valid=liq_valid,
        liq_reason=liq_reason,
    )
