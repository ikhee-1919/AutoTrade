from __future__ import annotations

from dataclasses import dataclass


@dataclass(slots=True)
class TradeManagerDecision:
    state: str
    validated: bool
    action: str  # hold | reduce | exit_all
    reason: str


def evaluate_trade_manager_state(
    *,
    hold_bars: int,
    validation_window: int,
    max_hold_bars: int,
    price: float,
    reclaim_anchor: float,
    invalidation_price: float,
    unrealized_r: float,
    tp1_hit: bool,
    validated: bool,
    expansion_r_threshold: float = 0.25,
) -> TradeManagerDecision:
    # Hard invalidation always has highest priority.
    if price <= invalidation_price:
        return TradeManagerDecision(
            state="invalidated",
            validated=validated,
            action="exit_all",
            reason="hard_invalidation",
        )

    # Validation phase: price must prove the thesis within a short window.
    if (not validated) and hold_bars <= validation_window:
        if price >= reclaim_anchor and unrealized_r >= expansion_r_threshold:
            return TradeManagerDecision(
                state="validated",
                validated=True,
                action="hold",
                reason="validation_pass",
            )
        return TradeManagerDecision(
            state="active",
            validated=False,
            action="hold",
            reason="validation_pending",
        )

    # Opportunity decay: not invalidated yet, but expected expansion did not appear.
    if (not tp1_hit) and (not validated) and hold_bars >= validation_window:
        return TradeManagerDecision(
            state="active",
            validated=False,
            action="reduce",
            reason="thesis_not_confirmed",
        )

    # Time stop: avoid indefinite holding if no structure progression.
    if hold_bars >= max_hold_bars and (not tp1_hit):
        return TradeManagerDecision(
            state="active",
            validated=validated,
            action="exit_all",
            reason="time_stop",
        )

    return TradeManagerDecision(
        state="runner" if tp1_hit else ("validated" if validated else "active"),
        validated=validated,
        action="hold",
        reason="hold",
    )

