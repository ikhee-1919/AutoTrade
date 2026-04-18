from __future__ import annotations

from dataclasses import dataclass
from typing import Any


@dataclass(slots=True)
class ScanResult:
    market: str
    light_score: float
    reason: str


class MarketScanner:
    def __init__(self, candidate_limit: int) -> None:
        self.candidate_limit = candidate_limit

    def lightweight_scan(self, tickers: list[dict[str, Any]]) -> list[ScanResult]:
        scored: list[ScanResult] = []
        for t in tickers:
            market = t.get("market", "")
            signed_change = float(t.get("signed_change_rate", 0.0))
            acc_trade_price_24h = float(t.get("acc_trade_price_24h", 0.0))
            change_rate = abs(signed_change)
            volatility_score = min(25.0, change_rate * 1200)
            value_score = min(40.0, acc_trade_price_24h / 1_000_000_000)
            momentum_score = min(35.0, max(0.0, signed_change) * 1000)
            light_score = volatility_score + value_score + momentum_score
            reason = (
                f"chg={signed_change:.4f},vol24h={acc_trade_price_24h:.0f},"
                f"v_score={volatility_score:.1f},value={value_score:.1f}"
            )
            scored.append(ScanResult(market=market, light_score=light_score, reason=reason))

        scored.sort(key=lambda x: x.light_score, reverse=True)
        return scored[: self.candidate_limit]
