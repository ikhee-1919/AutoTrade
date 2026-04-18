from __future__ import annotations

from typing import Literal

MarketRegime = Literal["trend", "sideways", "volatile", "abnormal"]


def classify_market_regime(change_rates: list[float], volatilities: list[float]) -> MarketRegime:
    if not change_rates:
        return "sideways"
    mean_abs_change = sum(abs(x) for x in change_rates) / len(change_rates)
    mean_vol = (sum(volatilities) / len(volatilities)) if volatilities else 0.0

    if mean_abs_change > 0.06 or mean_vol > 0.08:
        return "abnormal"
    if mean_abs_change > 0.03 or mean_vol > 0.04:
        return "volatile"
    directional = sum(change_rates)
    if abs(directional) > 0.01:
        return "trend"
    return "sideways"
