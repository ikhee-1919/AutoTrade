from __future__ import annotations

from dataclasses import dataclass


@dataclass(slots=True)
class TradePlan:
    valid: bool
    entry_price: float
    stop_price: float
    tp1_price: float
    tp2_price: float
    size: float
    validation_window: int
    max_hold_bars: int
    invalidation_rule: str
    time_stop_rule: str
    rr_to_obj1: float
    rr_to_obj2: float


def build_trade_plan(
    entry_price: float,
    structure_support: float,
    sweep_low: float,
    atr_5m: float,
    objective1: float,
    objective2: float,
    risk_amount: float,
    validation_window: int = 2,
    max_hold_bars: int = 36,
) -> TradePlan:
    stop_price = min(
        sweep_low - (atr_5m * 0.15),
        structure_support - (atr_5m * 0.10),
    )
    risk_per_unit = max(1e-9, entry_price - stop_price)
    rr1 = max(0.0, objective1 - entry_price) / risk_per_unit
    rr2 = max(0.0, objective2 - entry_price) / risk_per_unit
    size = max(0.0, risk_amount / risk_per_unit)
    valid = rr1 >= 1.2 and rr2 >= 2.0 and size > 0.0
    return TradePlan(
        valid=valid,
        entry_price=entry_price,
        stop_price=stop_price,
        tp1_price=objective1,
        tp2_price=objective2,
        size=size,
        validation_window=validation_window,
        max_hold_bars=max_hold_bars,
        invalidation_rule="close_below_reclaim_anchor_or_sweep_low",
        time_stop_rule="reduce_30_60m_no_progress_exit_90_180m_no_structure",
        rr_to_obj1=rr1,
        rr_to_obj2=rr2,
    )

