from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from app.utils.indicators import atr, sma


@dataclass(slots=True)
class MarketContextSnapshot:
    date: str
    market_ok: bool
    btc_trend_ok: bool
    house_index_ok: bool
    breadth_ok: bool
    vol_ok: bool
    risk_mode: str
    breadth: float
    btc_vol_pct: float
    market_soft_score: float
    btc_trend_state: str
    btc_trend_valid: bool
    btc_trend_required_days: int
    btc_trend_available_days: int
    btc_trend_reason: str
    house_index_state: str
    house_index_valid: bool
    house_index_required_days: int
    house_index_available_days: int
    house_index_reason: str
    breadth_state: str
    breadth_valid: bool
    breadth_required_days: int
    breadth_available_days: int
    breadth_reason: str
    vol_state: str
    vol_valid: bool
    vol_required_days: int
    vol_available_days: int
    vol_reason: str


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


def _daily_ohlc(candles_1m: list[dict[str, Any]]) -> list[dict[str, float | str]]:
    out: list[dict[str, float | str]] = []
    cur_day = ""
    cur: dict[str, float | str] | None = None
    for c in candles_1m:
        ts = str(c["ts"])
        d = ts[:10]
        if d != cur_day:
            if cur is not None:
                out.append(cur)
            cur_day = d
            cur = {
                "date": d,
                "open": float(c["open"]),
                "high": float(c["high"]),
                "low": float(c["low"]),
                "close": float(c["close"]),
            }
        else:
            assert cur is not None
            cur["high"] = max(float(cur["high"]), float(c["high"]))
            cur["low"] = min(float(cur["low"]), float(c["low"]))
            cur["close"] = float(c["close"])
    if cur is not None:
        out.append(cur)
    return out


def build_market_context_feed(
    market_data_1m: dict[str, list[dict[str, Any]]],
    btc_market: str = "KRW-BTC",
    basket_markets: list[str] | None = None,
) -> dict[str, MarketContextSnapshot]:
    markets = basket_markets or [m for m in market_data_1m.keys() if m.startswith("KRW-")]
    markets = [m for m in markets if m in market_data_1m]
    if btc_market not in market_data_1m or not markets:
        return {}

    daily_by_market: dict[str, list[dict[str, float | str]]] = {
        m: _daily_ohlc(market_data_1m[m]) for m in markets
    }
    btc_daily = _daily_ohlc(market_data_1m[btc_market])
    btc_date_index = {str(x["date"]): i for i, x in enumerate(btc_daily)}
    feed: dict[str, MarketContextSnapshot] = {}

    # Build internal house-index close series (base 100) from equal-weight basket daily returns.
    all_dates = sorted(set(str(x["date"]) for rows in daily_by_market.values() for x in rows))
    house_close_by_date: dict[str, float] = {}
    house_close = 100.0
    for d in all_dates:
        rets: list[float] = []
        for m in markets:
            ds = daily_by_market[m]
            idx = next((i for i, x in enumerate(ds) if str(x["date"]) == d), -1)
            if idx <= 0:
                continue
            c = float(ds[idx]["close"])
            p = float(ds[idx - 1]["close"])
            rets.append((c / max(1e-9, p)) - 1.0)
        if rets:
            house_close *= 1.0 + (sum(rets) / len(rets))
            house_close_by_date[d] = house_close

    house_dates_sorted = sorted(house_close_by_date.keys())
    house_series_sorted = [house_close_by_date[d] for d in house_dates_sorted]

    sma_days = 120
    vol_days = 120
    for d, bi in btc_date_index.items():
        btc_close_series = [float(x["close"]) for x in btc_daily[: bi + 1]]
        btc_high_series = [float(x["high"]) for x in btc_daily[: bi + 1]]
        btc_low_series = [float(x["low"]) for x in btc_daily[: bi + 1]]
        btc_trend_pass = False
        if len(btc_close_series) >= sma_days:
            btc_sma120 = sma(btc_close_series, sma_days)[-1]
            btc_trend_pass = btc_close_series[-1] > btc_sma120
        btc_trend_state, btc_trend_valid, btc_trend_reason = _state(
            passed=btc_trend_pass,
            available=len(btc_close_series),
            required=sma_days,
            pass_reason="btc_close_above_sma120",
            fail_reason="btc_close_below_sma120",
        )
        btc_trend_ok = btc_trend_state != "fail"

        # House index and breadth from internal basket.
        above_sma_count = 0
        valid_symbol_count = 0
        breadth_symbol_eligible = 0
        breadth_available_days = 0
        for m in markets:
            ds = daily_by_market[m]
            # align by date
            idx = next((i for i, x in enumerate(ds) if str(x["date"]) == d), -1)
            if idx <= 0:
                continue
            valid_symbol_count += 1
            c = float(ds[idx]["close"])
            c_series = [float(x["close"]) for x in ds[: idx + 1]]
            breadth_available_days = max(breadth_available_days, len(c_series))
            if len(c_series) >= sma_days:
                breadth_symbol_eligible += 1
                if c > sma(c_series, sma_days)[-1]:
                    above_sma_count += 1

        breadth = (above_sma_count / valid_symbol_count) if valid_symbol_count > 0 else 0.0
        breadth_pass = breadth >= 0.50
        breadth_state, breadth_valid, breadth_reason = _state(
            passed=breadth_pass,
            available=breadth_available_days,
            required=sma_days,
            pass_reason="breadth_above_0.50",
            fail_reason="breadth_below_0.50",
        )
        breadth_ok = breadth_state != "fail"

        house_index_pass = False
        house_index_available_days = 0
        if d in house_close_by_date:
            hi = next((i for i, x in enumerate(house_dates_sorted) if x == d), -1)
            house_index_available_days = hi + 1 if hi >= 0 else 0
            if hi >= (sma_days - 1):
                h_slice = house_series_sorted[: hi + 1]
                house_sma120 = sma(h_slice, sma_days)[-1]
                house_index_pass = h_slice[-1] > house_sma120
        house_index_state, house_index_valid, house_index_reason = _state(
            passed=house_index_pass,
            available=house_index_available_days,
            required=sma_days,
            pass_reason="house_index_above_sma120",
            fail_reason="house_index_below_sma120",
        )
        house_index_ok = house_index_state != "fail"

        vol_ok = True
        btc_vol_pct = 0.0
        vol_pass = True
        if len(btc_close_series) >= vol_days:
            atr_series = atr(btc_high_series, btc_low_series, btc_close_series, 14)
            atr_ratio = atr_series[-1] / max(1e-9, btc_close_series[-1])
            hist = [x / max(1e-9, c) for x, c in zip(atr_series[-60:], btc_close_series[-60:])]
            lo = sorted(hist)[max(0, int(len(hist) * 0.05) - 1)] if hist else 0.0
            hi = sorted(hist)[min(len(hist) - 1, int(len(hist) * 0.95))] if hist else 0.0
            vol_pass = atr_ratio >= lo and atr_ratio <= hi if hi > 0 else True
            btc_vol_pct = atr_ratio
        vol_state, vol_valid, vol_reason = _state(
            passed=vol_pass,
            available=len(btc_close_series),
            required=vol_days,
            pass_reason="btc_vol_within_percentile_band",
            fail_reason="btc_vol_extreme",
        )
        vol_ok = vol_state != "fail"

        # Hard: BTC trend + vol only.
        # Soft: house index + breadth influence score, not hard rejection.
        soft_score = (
            (1.0 if house_index_state == "pass" else -1.0 if house_index_state == "fail" else 0.0)
            + (1.0 if breadth_state == "pass" else -1.0 if breadth_state == "fail" else 0.0)
        ) / 2.0
        market_ok = btc_trend_ok and vol_ok
        feed[d] = MarketContextSnapshot(
            date=d,
            market_ok=market_ok,
            btc_trend_ok=btc_trend_ok,
            house_index_ok=house_index_ok,
            breadth_ok=breadth_ok,
            vol_ok=vol_ok,
            risk_mode="on" if market_ok else "off",
            breadth=breadth,
            btc_vol_pct=btc_vol_pct,
            market_soft_score=soft_score,
            btc_trend_state=btc_trend_state,
            btc_trend_valid=btc_trend_valid,
            btc_trend_required_days=sma_days,
            btc_trend_available_days=len(btc_close_series),
            btc_trend_reason=btc_trend_reason,
            house_index_state=house_index_state,
            house_index_valid=house_index_valid,
            house_index_required_days=sma_days,
            house_index_available_days=house_index_available_days,
            house_index_reason=house_index_reason,
            breadth_state=breadth_state,
            breadth_valid=breadth_valid,
            breadth_required_days=sma_days,
            breadth_available_days=breadth_available_days,
            breadth_reason=breadth_reason,
            vol_state=vol_state,
            vol_valid=vol_valid,
            vol_required_days=vol_days,
            vol_available_days=len(btc_close_series),
            vol_reason=vol_reason,
        )

    return feed
