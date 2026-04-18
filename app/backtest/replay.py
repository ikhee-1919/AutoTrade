from __future__ import annotations

import csv
import json
from collections import Counter
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from statistics import mean
from typing import Any

from app.config.settings import Settings
from app.backtest.market_context import MarketContextSnapshot, build_market_context_feed
from app.backtest.setup_trigger import evaluate_sweep_reclaim_trigger
from app.backtest.symbol_context import evaluate_symbol_context
from app.backtest.trade_manager import evaluate_trade_manager_state
from app.backtest.trade_planner import build_trade_plan
from app.exchange.upbit_rest import UpbitRestClient
from app.execution.order_manager import OrderManager
from app.scoring.score_engine import ScoreEngine
from app.strategy.regime_router import RegimeRouterStrategy, RegimeSnapshot
from app.utils.indicators import adx, atr, ema, rsi


@dataclass(slots=True)
class ReplayResult:
    market: str
    period_days: int
    bars_1m: int
    effective_warmup_days: int
    context_required_days: int
    context_auto_extended: bool
    trades: int
    win_rate: float
    profit_factor: float
    mdd: float
    sharpe_like: float
    total_return_pct: float
    roundtrip_win_rate: float
    avg_win: float
    avg_loss: float
    expectancy: float
    cost_impact_estimate: float
    exit_reason_counts: dict[str, int]
    setup_count: int
    trigger_count: int
    first_resistance_fail_count: int
    same_zone_reentry_count: int
    dynamic_stop_count: int
    hard_stop_count: int
    time_exit_count: int
    first_tp_hit_rate: float
    mfe_before_stop: float
    mae_after_entry: float
    tp1_hit_but_roundtrip_loss_count: int
    tp1_hit_but_final_be_count: int
    avg_R_at_tp1: float
    avg_R_at_stop: float
    dynamic_stop_before_1R_count: int
    reclaim_fail_after_entry_count: int
    entry_after_chase_count: int
    close_below_trigger_low_count: int
    pnl_by_archetype: dict[str, float]
    pnl_by_regime: dict[str, float]
    entry_type_a_count: int
    entry_type_b_count: int
    entry_type_a1_count: int
    entry_type_a2_count: int
    entry_type_a_pnl: float
    entry_type_b_pnl: float
    retest_timeout_count: int
    zone_distance_at_entry_avg: float
    late_entry_rejected_count: int
    continuation_allowed_count: int
    regime_count: dict[str, int]
    retest_confirmed_count: int
    continuation_near_zone_count: int
    rejected_by_zone_distance_count: int
    rejected_by_first_target_distance_count: int
    rejected_by_1m_hl_missing_count: int
    rejected_by_pullback_off_count: int
    rejected_by_1m_hl_missing_A: int
    rejected_by_1m_hl_missing_B: int
    rejected_by_chase_A: int
    rejected_by_chase_B: int
    entry_type_B_avg_zone_distance: float
    entry_type_B_avg_MFE: float
    entry_type_B_avg_MAE: float
    rejected_by_edge_A: int
    rejected_by_edge_B: int
    rejected_by_target_A: int
    rejected_by_target_B: int
    b_target_reject_count: int
    b_target_required_r_avg: float
    b_target_actual_r_avg: float
    b_target_shortfall_avg: float
    b_target_shortfall_small_count: int
    b_target_shortfall_medium_count: int
    b_target_shortfall_large_count: int
    a2_hold_score_reject_count: int
    a2_pre_entry_stabilization_reject_count: int
    a2_chase_reject_count: int
    a2_same_zone_block_reject_count: int
    pnl_by_setup_type: dict[str, float]
    pnl_by_liquidity_class: dict[str, float]
    trade_count_by_setup_type: dict[str, int]
    rejected_by_target_by_setup_type: dict[str, int]
    rejected_by_edge_by_setup_type: dict[str, int]
    rejected_by_chase_by_setup_type: dict[str, int]
    avg_MFE_by_setup_type: dict[str, float]
    avg_MAE_by_setup_type: dict[str, float]
    avg_hold_bars_by_setup_type: dict[str, float]
    tp1_hit_rate_by_setup_type: dict[str, float]
    fail_fast_count_by_setup_type: dict[str, int]
    volume_context_score_stats: dict[str, float]
    high_volume_area_reaction_stats: dict[str, float]
    setup_quality_distribution: dict[str, int]
    sweep_trigger_to_entry_delay_bars_avg: float
    sweep_depth_vs_reclaim_strength: dict[str, float]
    sweep_entry_distance_from_reclaim_avg: float
    sweep_stop_distance_vs_first_target_avg: float
    sweep_fail_fast_count: int
    sweep_tp1_then_be_count: int
    sweep_tp2_reached_count: int
    tp1_hit_rate_by_liquidity_class: dict[str, float]
    tp1_then_be_by_liquidity_class: dict[str, int]
    tp2_reached_by_liquidity_class: dict[str, int]
    fail_fast_count_by_liquidity_class: dict[str, int]
    avg_hold_bars_by_liquidity_class: dict[str, float]
    avg_runner_pnl_by_liquidity_class: dict[str, float]
    avg_post_tp1_pnl_by_liquidity_class: dict[str, float]
    stop_after_tp1_hit_count: int
    be_stop_count: int
    structure_exit_count: int
    time_cut_count: int
    trailing_exit_count: int
    tp1_before_exit_count: int
    tp1_after_exit_count: int
    post_tp1_time_exit_count: int
    l3_cautious_sweep_experiment: str
    l3_cautious_sweep_metrics: dict[str, float]
    shadow_candidate_count: int


@dataclass(slots=True)
class TradeEvent:
    ts: str
    event: str
    price: float
    qty: float
    score: int
    reasons: str
    equity_after: float


def _parse_upbit_utc(iso_text: str) -> datetime:
    # Upbit candle_date_time_utc format: 2026-04-05T12:34:00
    return datetime.strptime(iso_text, "%Y-%m-%dT%H:%M:%S").replace(tzinfo=timezone.utc)


def _format_upbit_to(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")


def _resample_closes(candles_1m: list[dict[str, Any]], interval_min: int) -> tuple[list[dict[str, Any]], list[int]]:
    out: list[dict[str, Any]] = []
    count_map: list[int] = []

    cur_bucket: datetime | None = None
    cur: dict[str, Any] | None = None

    for c in candles_1m:
        ts = _parse_upbit_utc(str(c["ts"]))
        minute_floor = ts.minute - (ts.minute % interval_min)
        bucket = ts.replace(minute=minute_floor, second=0, microsecond=0)

        if cur_bucket is None or bucket != cur_bucket:
            if cur is not None:
                out.append(cur)
            cur_bucket = bucket
            cur = {
                "ts": bucket.isoformat().replace("+00:00", "Z"),
                "open": float(c["open"]),
                "high": float(c["high"]),
                "low": float(c["low"]),
                "close": float(c["close"]),
                "volume": float(c["volume"]),
            }
        else:
            assert cur is not None
            cur["high"] = max(float(cur["high"]), float(c["high"]))
            cur["low"] = min(float(cur["low"]), float(c["low"]))
            cur["close"] = float(c["close"])
            cur["volume"] = float(cur["volume"]) + float(c["volume"])

        # +1 because current in-progress candle is usable for realtime-like decision.
        count_map.append(len(out) + 1)

    if cur is not None:
        out.append(cur)

    # count_map may point one ahead on the last bar; cap it.
    cap = len(out)
    count_map = [min(x, cap) for x in count_map]
    return out, count_map


def _volatility_bucket(entry_atr_ratio: float) -> str:
    if entry_atr_ratio < 0.008:
        return "low"
    if entry_atr_ratio < 0.016:
        return "mid"
    return "high"


def _daily_closes_from_1m(candles_1m: list[dict[str, Any]]) -> tuple[list[str], list[float]]:
    days: list[str] = []
    closes: list[float] = []
    cur_day = ""
    last_close = 0.0
    for c in candles_1m:
        ts = str(c["ts"])
        d = ts[:10]
        px = float(c["close"])
        if d != cur_day:
            if cur_day:
                days.append(cur_day)
                closes.append(last_close)
            cur_day = d
        last_close = px
    if cur_day:
        days.append(cur_day)
        closes.append(last_close)
    return days, closes


def _prev_day_key(day_key: str) -> str:
    dt = datetime.strptime(day_key, "%Y-%m-%d")
    return (dt - timedelta(days=1)).strftime("%Y-%m-%d")


def required_context_days() -> int:
    # Longest daily lookback used by context filters.
    return 120


def required_context_warmup_days(user_warmup_days: int, safety_days: int = 10) -> int:
    return max(user_warmup_days, required_context_days() + max(0, safety_days))


def _ghost_stop_or_structure_flags(reason: str) -> tuple[bool, bool, bool]:
    stop_hit = reason in {"trend_hard_stop", "trend_dynamic_stop", "range_sl_1atr"}
    structure_exit = reason in {"trend_tp2_hybrid", "range_tp_1p8atr", "b_micro_base_break"}
    fail_fast = reason in {
        "b_time_exit_slow",
        "trend_time_cut_weak_trend",
        "range_time_cut_weak_rebound",
        "b_micro_base_break",
    }
    return stop_hit, structure_exit, fail_fast


def _simulate_ghost_scenario(
    scenario: str,
    bars_1m: list[dict[str, Any]],
    entry_price: float,
    entry_qty: float,
    risk_per_unit: float,
    actual_exit_price: float,
    actual_hold_bars: int,
    actual_reason: str,
    break_even_price: float,
    invalidation_price: float,
    fee_rate: float,
    tp1_r: float | None = None,
    tp1_partial_ratio: float = 0.5,
    decay_bars: int | None = None,
    decay_partial_ratio: float = 0.5,
    tight_time_exit_bars: int | None = None,
    max_hold_bars: int | None = None,
) -> dict[str, Any]:
    tp1_hit = False
    tp1_hit_bars = -1
    qty_left = max(0.0, entry_qty)
    realized_pnl = 0.0
    hold_bars = 0
    stop_hit = False
    structure_exit = False
    fail_fast = False
    be_hit = False
    decay_partial_applied = False
    decay_improvement_vs_full = 0.0
    exit_price_used = actual_exit_price

    mfe_r = 0.0
    mae_r = 0.0
    impulse_confirmed = False
    tp1_price = (entry_price + (tp1_r * risk_per_unit)) if tp1_r is not None else 0.0

    for idx, b in enumerate(bars_1m):
        high = float(b["high"])
        low = float(b["low"])
        close = float(b["close"])
        hold_bars = idx + 1
        mfe_r = max(mfe_r, (high - entry_price) / max(1e-9, risk_per_unit))
        mae_r = max(mae_r, (entry_price - low) / max(1e-9, risk_per_unit))
        if mfe_r >= 0.40:
            impulse_confirmed = True

        # Hard invalidation has top priority.
        if low <= invalidation_price:
            px = invalidation_price
            gross = (px - entry_price) * qty_left
            fee = (entry_price * qty_left + px * qty_left) * fee_rate
            realized_pnl += gross - fee
            exit_price_used = px
            stop_hit = True
            break

        if tp1_r is not None and (not tp1_hit) and high >= tp1_price:
            tp1_hit = True
            tp1_hit_bars = hold_bars
            part_qty = qty_left * max(0.0, min(1.0, tp1_partial_ratio))
            if part_qty > 0:
                gross = (tp1_price - entry_price) * part_qty
                fee = (entry_price * part_qty + tp1_price * part_qty) * fee_rate
                realized_pnl += gross - fee
                qty_left -= part_qty

        if decay_bars is not None and hold_bars == decay_bars and qty_left > 0 and (not tp1_hit):
            decay_trigger = (mfe_r < (0.30 * (tp1_r if tp1_r is not None else 0.30))) and (not impulse_confirmed)
            if decay_trigger:
                part_qty = qty_left * max(0.0, min(1.0, decay_partial_ratio))
                if part_qty > 0:
                    gross = (close - entry_price) * part_qty
                    fee = (entry_price * part_qty + close * part_qty) * fee_rate
                    realized_pnl += gross - fee
                    qty_left -= part_qty
                    decay_partial_applied = True

        if tight_time_exit_bars is not None and hold_bars >= tight_time_exit_bars and qty_left > 0 and (not tp1_hit):
            px = close
            gross = (px - entry_price) * qty_left
            fee = (entry_price * qty_left + px * qty_left) * fee_rate
            realized_pnl += gross - fee
            qty_left = 0.0
            exit_price_used = px
            fail_fast = True
            break

        if max_hold_bars is not None and hold_bars >= max_hold_bars and qty_left > 0:
            px = close
            gross = (px - entry_price) * qty_left
            fee = (entry_price * qty_left + px * qty_left) * fee_rate
            realized_pnl += gross - fee
            qty_left = 0.0
            exit_price_used = px
            break

    if qty_left > 0:
        gross = (actual_exit_price - entry_price) * qty_left
        fee = (entry_price * qty_left + actual_exit_price * qty_left) * fee_rate
        realized_pnl += gross - fee
        exit_price_used = actual_exit_price
        hold_bars = max(hold_bars, actual_hold_bars)
        if scenario == "ghost_no_tp_full_hold":
            stop_hit, structure_exit, fail_fast = _ghost_stop_or_structure_flags(actual_reason)

    if exit_price_used >= break_even_price:
        be_hit = True

    # Improvement baseline for decay experiments: full-hold without any decay/tp1.
    if scenario.startswith("ghost_decay_partial"):
        full_hold_gross = (actual_exit_price - entry_price) * entry_qty
        full_hold_fee = (entry_price * entry_qty + actual_exit_price * entry_qty) * fee_rate
        full_hold_pnl = full_hold_gross - full_hold_fee
        decay_improvement_vs_full = realized_pnl - full_hold_pnl

    if scenario.startswith("ghost_L3_decay"):
        fail_fast = fail_fast or decay_partial_applied

    return {
        "scenario": scenario,
        "tp1_hit": int(tp1_hit),
        "tp1_hit_bars": tp1_hit_bars,
        "ghost_final_pnl": realized_pnl,
        "ghost_hold_bars": hold_bars,
        "stop_hit": int(stop_hit),
        "structure_exit": int(structure_exit),
        "fail_fast": int(fail_fast),
        "be_hit": int(be_hit),
        "partial_reduction_applied": int(decay_partial_applied),
        "decay_improvement_vs_full": decay_improvement_vs_full,
        "ghost_mfe_r": mfe_r,
        "ghost_mae_r": mae_r,
    }


async def fetch_1m_candles_for_days(
    rest: UpbitRestClient,
    market: str,
    days: int = 90,
    page_count: int = 200,
    end_to_utc: str | None = None,
) -> list[dict[str, Any]]:
    target_points = max(1, days * 24 * 60)
    collected: list[dict[str, Any]] = []
    to_cursor: str | None = end_to_utc

    while len(collected) < target_points:
        chunk = await rest.get_candles_minutes(market=market, unit=1, count=min(page_count, 200), to=to_cursor)
        if not chunk:
            break
        collected.extend(chunk)

        oldest = chunk[-1].get("candle_date_time_utc")
        if not oldest:
            break
        oldest_dt = _parse_upbit_utc(str(oldest)) - timedelta(minutes=1)
        to_cursor = _format_upbit_to(oldest_dt)

        if len(chunk) < min(page_count, 200):
            break

    collected = collected[:target_points]
    # API returns newest first, convert to oldest -> newest.
    collected.reverse()

    mapped = [
        {
            "ts": c["candle_date_time_utc"],
            "open": float(c["opening_price"]),
            "high": float(c["high_price"]),
            "low": float(c["low_price"]),
            "close": float(c["trade_price"]),
            "volume": float(c["candle_acc_trade_volume"]),
        }
        for c in collected
    ]
    return mapped


class MinuteReplayBacktester:
    def __init__(self, settings: Settings) -> None:
        self.settings = settings
        self.score_engine = ScoreEngine()
        self.strategy = RegimeRouterStrategy(settings.strategy)

    @staticmethod
    def required_context_days() -> int:
        return required_context_days()

    @staticmethod
    def required_context_warmup_days(user_warmup_days: int, safety_days: int = 10) -> int:
        return required_context_warmup_days(user_warmup_days, safety_days)

    def run(
        self,
        market: str,
        candles_1m: list[dict[str, Any]],
        output_dir: str,
        btc_candles_1m: list[dict[str, Any]] | None = None,
        market_data_1m: dict[str, list[dict[str, Any]]] | None = None,
        start_equity: float = 1_000_000.0,
        entry_splits: tuple[float, float] = (0.4, 0.6),
        trading_days: int | None = None,
        fee_rate: float = 0.0005,
        slippage: float = 0.001,
        min_edge_multiple: float = 1.4,
        min_break_even_buffer: float = 0.0005,
        strong_trend_adx: float = 22.0,
        strong_momentum_rsi: float = 55.0,
        trail_tight_atr_mult: float = 1.5,
        trail_loose_atr_mult: float = 2.2,
        warmup_days: int = 15,
        risk_per_trade_pct: float = 0.02,
        max_notional_pct: float = 0.6,
        enable_shallow_hold_execution: bool = False,
        enabled_execution_setups: tuple[str, ...] = ("sweep_reclaim",),
        enable_sweep_l3_edge_band: bool = False,
        enable_sweep_l3_quality_conditional: bool = False,
        l3_cautious_sweep_exit_experiment: str = "baseline",
        enable_context_filters: bool = True,
        context_safety_days: int = 10,
    ) -> ReplayResult:
        def classify_liquidity_class(avg_notional: float, spread: float, atr_ratio: float) -> str:
            if avg_notional >= 3_000_000_000 and spread <= 0.0018 and atr_ratio <= 0.02:
                return "L1"
            if avg_notional >= 700_000_000 and spread <= 0.0040 and atr_ratio <= 0.035:
                return "L2"
            return "L3"

        def setup_type_factors(setup_type: str) -> tuple[float, float]:
            # (target factor, size factor)
            if setup_type == "classic_retest":
                return 0.92, 1.00
            if setup_type == "breakout_retest":
                return 0.96, 0.90
            if setup_type == "sweep_reclaim":
                return 1.00, 0.80
            if setup_type == "shallow_hold":
                return 1.12, 0.22
            return 1.00, 0.80

        effective_warmup_days = max(1, warmup_days)
        context_required_days = 0
        context_auto_extended = False
        if enable_context_filters:
            context_required_days = required_context_days()
            expanded = required_context_warmup_days(warmup_days, context_safety_days)
            context_auto_extended = expanded > warmup_days
            effective_warmup_days = expanded

        # Speed path: only keep warmup + trading window when trading_days is specified.
        if trading_days is not None and trading_days > 0:
            keep_bars = max(60 * 240, (trading_days + effective_warmup_days) * 24 * 60)
            candles_1m = candles_1m[-keep_bars:]
            if btc_candles_1m:
                btc_candles_1m = btc_candles_1m[-keep_bars:]

        c5, c5_count = _resample_closes(candles_1m, 5)
        c15, c15_count = _resample_closes(candles_1m, 15)
        c60, c60_count = _resample_closes(candles_1m, 60)
        c240, c240_count = _resample_closes(candles_1m, 240)
        btc_1m = btc_candles_1m if btc_candles_1m else candles_1m
        btc60, btc60_count = _resample_closes(btc_1m, 60)
        btc240, btc240_count = _resample_closes(btc_1m, 240)

        equity = start_equity
        peak = equity
        max_dd = 0.0

        in_pos = False
        entry_price = 0.0
        qty = 0.0
        entry_legs = 0
        second_entry_done = False
        entry_idx = 0
        entry_regime = "trend_long"
        entry_atr = 0.0
        stop_price = 0.0
        took_partial = False
        peak_price = 0.0
        trough_price = 0.0

        pnl_list: list[float] = []
        roundtrip_pnl: list[float] = []
        events: list[TradeEvent] = []
        exit_reason_counts: Counter[str] = Counter()
        estimated_cost_total = 0.0
        roundtrip_start_equity = equity
        gate_counts: Counter[str] = Counter()
        setup_count = 0
        trigger_count = 0
        first_resistance_fail_count = 0
        same_zone_reentry_count = 0
        dynamic_stop_count = 0
        hard_stop_count = 0
        time_exit_count = 0
        first_tp_hit_count = 0
        trade_count = 0
        mfe_before_stop_values: list[float] = []
        mae_after_entry_values: list[float] = []
        last_entry_price = 0.0
        last_entry_atr = 0.0
        last_exit_idx = -10_000
        tp1_hit_but_roundtrip_loss_count = 0
        tp1_hit_but_final_be_count = 0
        dynamic_stop_before_1r_count = 0
        reclaim_fail_after_entry_count = 0
        entry_after_chase_count = 0
        close_below_trigger_low_count = 0
        tp1_r_values: list[float] = []
        stop_r_values: list[float] = []
        pnl_by_archetype: dict[str, float] = {}
        pnl_by_regime: dict[str, float] = {}
        entry_archetype = "none"
        entry_mode = "none"
        entry_setup_type = "none"
        entry_liquidity_class = "L2"
        entry_micro_base_mid = 0.0
        entry_a2_zone_key = ""
        initial_stop_price = 0.0
        initial_risk_per_unit = 1e-9
        entry_trigger_low = 0.0
        close_below_trigger_low_seen = False
        tp1_hit = False
        pending_setup = False
        pending_expires_idx = -1
        pending_trigger_low = 0.0
        pending_trigger_high = 0.0
        pending_anchor_price = 0.0
        pending_entry_atr = 0.0
        pending_meta: dict[str, Any] = {}
        pending_reasons: list[str] = []
        pending_score = 0
        pending_regime = "trend_long"
        pending_start_n5 = 0
        entry_type = "none"
        entry_type_a_count = 0
        entry_type_b_count = 0
        entry_type_a1_count = 0
        entry_type_a2_count = 0
        entry_type_a_pnl = 0.0
        entry_type_b_pnl = 0.0
        retest_timeout_count = 0
        late_entry_rejected_count = 0
        continuation_allowed_count = 0
        zone_distance_at_entry_values: list[float] = []
        regime_counts: Counter[str] = Counter()
        retest_confirmed_count = 0
        continuation_near_zone_count = 0
        rejected_by_zone_distance_count = 0
        rejected_by_first_target_distance_count = 0
        rejected_by_1m_hl_missing_count = 0
        rejected_by_pullback_off_count = 0
        rejected_by_1m_hl_missing_a = 0
        rejected_by_1m_hl_missing_b = 0
        rejected_by_chase_a = 0
        rejected_by_chase_b = 0
        entry_type_b_zone_dist_values: list[float] = []
        entry_type_b_mfe_values: list[float] = []
        entry_type_b_mae_values: list[float] = []
        current_entry_zone_distance_atr = 0.0
        entry_micro_base_low = 0.0
        rejected_by_edge_a = 0
        rejected_by_edge_b = 0
        rejected_by_target_a = 0
        rejected_by_target_b = 0
        b_target_reject_count = 0
        b_target_required_r_sum = 0.0
        b_target_actual_r_sum = 0.0
        b_target_shortfall_sum = 0.0
        b_target_shortfall_small_count = 0
        b_target_shortfall_medium_count = 0
        b_target_shortfall_large_count = 0
        a2_hold_score_reject_count = 0
        a2_pre_entry_stabilization_reject_count = 0
        a2_chase_reject_count = 0
        a2_same_zone_block_reject_count = 0
        a2_blocked_zones: set[str] = set()
        pnl_by_setup_type: dict[str, float] = {}
        pnl_by_liquidity_class: dict[str, float] = {}
        trade_count_by_setup_type: Counter[str] = Counter()
        rejected_by_target_by_setup_type: Counter[str] = Counter()
        rejected_by_edge_by_setup_type: Counter[str] = Counter()
        rejected_by_chase_by_setup_type: Counter[str] = Counter()
        mfe_by_setup_type: dict[str, list[float]] = {}
        mae_by_setup_type: dict[str, list[float]] = {}
        hold_bars_by_setup_type: dict[str, list[float]] = {}
        tp1_hit_count_by_setup_type: Counter[str] = Counter()
        fail_fast_count_by_setup_type: Counter[str] = Counter()
        volume_context_score_values: list[float] = []
        high_volume_area_reaction_values: list[float] = []
        setup_quality_distribution: Counter[str] = Counter()
        sweep_trigger_to_entry_delay_bars_values: list[float] = []
        sweep_depth_values: list[float] = []
        sweep_reclaim_strength_values: list[float] = []
        sweep_entry_distance_from_reclaim_values: list[float] = []
        sweep_stop_distance_vs_first_target_values: list[float] = []
        sweep_fail_fast_count = 0
        sweep_tp1_then_be_count = 0
        sweep_tp2_reached_count = 0
        trade_count_by_liquidity_class: Counter[str] = Counter()
        tp1_hit_count_by_liquidity_class: Counter[str] = Counter()
        tp1_then_be_by_liquidity_class: Counter[str] = Counter()
        tp2_reached_by_liquidity_class: Counter[str] = Counter()
        fail_fast_count_by_liquidity_class: Counter[str] = Counter()
        hold_bars_by_liquidity_class: dict[str, list[float]] = {}
        runner_pnl_by_liquidity_class: dict[str, list[float]] = {}
        post_tp1_pnl_by_liquidity_class: dict[str, list[float]] = {}
        stop_after_tp1_hit_count = 0
        be_stop_count = 0
        structure_exit_count = 0
        time_cut_count = 0
        trailing_exit_count = 0
        tp1_before_exit_count = 0
        tp1_after_exit_count = 0
        post_tp1_time_exit_count = 0
        l3_cautious_sweep_trade_count = 0
        l3_cautious_sweep_tp1_hit_count = 0
        l3_cautious_sweep_mfe_values: list[float] = []
        l3_cautious_sweep_mae_values: list[float] = []
        l3_cautious_sweep_hold_bars_values: list[float] = []
        l3_cautious_sweep_decay_partial_count = 0
        l3_cautious_sweep_decay_full_count = 0
        l3_cautious_sweep_tp1_then_be_count = 0
        l3_cautious_sweep_tp2_reached_count = 0
        l3_cautious_sweep_fail_fast_count = 0
        l3_cautious_sweep_structure_exit_count = 0
        l3_cautious_sweep_time_cut_count = 0
        l3_cautious_sweep_trailing_exit_count = 0
        l3_cautious_sweep_runner_pnl_values: list[float] = []
        l3_cautious_sweep_post_tp1_pnl_values: list[float] = []
        partial_realized_pnl = 0.0
        sweep_candidate_rows: list[dict[str, Any]] = []
        sweep_candidate_seq = 0
        current_sweep_candidate_id: int | None = None
        ghost_rows: list[dict[str, Any]] = []
        trade_seq = 0
        entry_volume_context_score = 1.0
        entry_high_volume_reaction = 0.0
        entry_setup_quality_bucket = "medium"
        l3_decay_partial_done = False
        tp1_hit_bar_idx = -1
        entry_signal_id = ""
        trade_start_idx = 0
        if trading_days is not None and trading_days > 0:
            bars = trading_days * 24 * 60
            trade_start_idx = max(0, len(candles_1m) - bars)

        # Context-driven execution logs (stage-1/2/3 instrumentation)
        market_context_rows: list[dict[str, Any]] = []
        symbol_context_rows: list[dict[str, Any]] = []
        trade_plan_rows: list[dict[str, Any]] = []
        trade_manager_rows: list[dict[str, Any]] = []
        shadow_candidate_rows: list[dict[str, Any]] = []
        context_filter_stats: Counter[str] = Counter()
        context_state_stats: Counter[str] = Counter()

        # Build market context feed using available basket, fallback to market+BTC.
        feed_input: dict[str, list[dict[str, Any]]] = {}
        if market_data_1m:
            feed_input.update(market_data_1m)
        if market not in feed_input:
            feed_input[market] = candles_1m
        if "KRW-BTC" not in feed_input:
            feed_input["KRW-BTC"] = btc_1m
        market_context_feed = build_market_context_feed(feed_input, btc_market="KRW-BTC")

        symbol_days, symbol_daily_closes = _daily_closes_from_1m(candles_1m)
        btc_days, btc_daily_closes = _daily_closes_from_1m(btc_1m)
        symbol_day_to_idx = {d: i for i, d in enumerate(symbol_days)}
        btc_day_to_idx = {d: i for i, d in enumerate(btc_days)}
        current_market_ctx: MarketContextSnapshot | None = None
        current_symbol_ctx = None
        current_day = ""
        entry_validation_passed = False
        entry_validation_partial_done = False

        for i, c in enumerate(candles_1m):
            n5 = c5_count[i]
            n60 = c60_count[i]
            n15 = c15_count[i]
            n240 = c240_count[i]
            b60 = btc60_count[min(i, len(btc60_count) - 1)] if btc60_count else 0
            b240 = btc240_count[min(i, len(btc240_count) - 1)] if btc240_count else 0
            if n5 < 60 or n15 < 30 or n60 < 60 or n240 < 60 or b60 < 60 or b240 < 60:
                continue
            if i < trade_start_idx:
                continue

            # Keep windows compact to reduce per-bar indicator recomputation costs in replay.
            last_5 = c5[max(0, n5 - 120) : n5]
            last_15 = c15[max(0, n15 - 120) : n15]
            last_60 = c60[max(0, n60 - 90) : n60]
            last_240 = c240[max(0, n240 - 90) : n240]
            btc_last_60 = btc60[max(0, b60 - 90) : b60]
            btc_last_240 = btc240[max(0, b240 - 90) : b240]
            last_1 = candles_1m[max(0, i - 120) : i + 1]
            price = float(c["close"])
            ts = str(c["ts"])
            day_key = ts[:10]
            short_1m = candles_1m[max(0, i - 5) : i + 1]
            up_moves = 0
            for j in range(1, len(short_1m)):
                if float(short_1m[j]["close"]) > float(short_1m[j - 1]["close"]):
                    up_moves += 1
            trade_buy_ratio = (up_moves / max(1, len(short_1m) - 1)) if len(short_1m) > 1 else 0.5
            local_above = 1.0 if float(last_60[-1]["close"]) > float(last_60[-20]["close"]) else 0.0
            btc_above = 1.0 if float(btc_last_60[-1]["close"]) > float(btc_last_60[-20]["close"]) else 0.0
            breadth_proxy = (local_above + btc_above) / 2.0
            regime = RegimeRouterStrategy.classify_regime(btc_last_240, btc_last_60, breadth_proxy)
            regime_counts[regime.regime] += 1
            if regime.regime != "risk_off":
                gate_counts["regime_pass"] += 1
            m5_atr = atr(
                [float(x["high"]) for x in last_5],
                [float(x["low"]) for x in last_5],
                [float(x["close"]) for x in last_5],
                14,
            )[-1]
            m5_closes_base = [float(x["close"]) for x in last_5]
            m5_e20_base = ema(m5_closes_base, 20)
            m15_closes_base = [float(x["close"]) for x in last_15]
            m15_e20_base = ema(m15_closes_base, 20)
            m5_notional = [float(x["close"]) * float(x["volume"]) for x in last_5[-20:]]
            avg_notional_5m = sum(m5_notional) / max(1, len(m5_notional))
            spread_pct = (float(last_1[-1]["high"]) - float(last_1[-1]["low"])) / max(1e-9, float(last_1[-1]["close"]))

            if day_key != current_day:
                current_day = day_key
                context_day = _prev_day_key(day_key)
                current_market_ctx = market_context_feed.get(context_day)
                sym_idx = symbol_day_to_idx.get(context_day, -1)
                btc_idx = btc_day_to_idx.get(context_day, -1)
                if sym_idx >= 0 and btc_idx >= 0:
                    current_symbol_ctx = evaluate_symbol_context(
                        daily_closes_symbol=symbol_daily_closes[: sym_idx + 1],
                        daily_closes_btc=btc_daily_closes[: btc_idx + 1],
                        h4_closes=[float(x["close"]) for x in last_240],
                        avg_notional_5m=avg_notional_5m,
                        spread_pct=spread_pct,
                        atr_ratio_5m=max(1e-9, m5_atr / max(price, 1e-9)),
                    )
                else:
                    current_symbol_ctx = None

            if not in_pos:
                decision = self.strategy.evaluate(
                    market=market,
                    context={
                        "candles_1": last_1,
                        "candles_5": last_5,
                        "candles_15": last_15,
                        "candles_60": last_60,
                        "candles_240": last_240,
                        "trade_buy_ratio": trade_buy_ratio,
                        "orderbook_imbalance": 0.0,
                        "spread_pct": spread_pct,
                        "avg_notional_5m": avg_notional_5m,
                    },
                    regime=regime,
                )
                market_ok = bool(current_market_ctx.market_ok) if current_market_ctx else True
                symbol_ok = bool(current_symbol_ctx.symbol_ok) if current_symbol_ctx else True
                symbol_liq_class = (
                    str(current_symbol_ctx.liquidity_class)
                    if current_symbol_ctx is not None
                    else "L3"
                )
                rs_slope_20 = (
                    float(current_symbol_ctx.rs_slope_20)
                    if current_symbol_ctx is not None
                    else 0.0
                )
                h1_closes_ctx = [float(x["close"]) for x in last_60]
                h1_highs_ctx = [float(x["high"]) for x in last_60]
                h1_lows_ctx = [float(x["low"]) for x in last_60]
                h1_atr = atr(h1_highs_ctx, h1_lows_ctx, h1_closes_ctx, 14)[-1]
                support_1h = min(h1_lows_ctx[-20:])
                range_low_1h = min(h1_lows_ctx[-48:])
                range_high_1h = max(h1_highs_ctx[-48:])
                position_in_1h_range = (price - range_low_1h) / max(1e-9, range_high_1h - range_low_1h)
                near_support_zone = (price - support_1h) <= (0.5 * h1_atr)
                not_mid_range = position_in_1h_range <= 0.45
                # Provisional RR checks for location gate.
                provisional_stop = min(
                    support_1h - (0.10 * h1_atr),
                    min(float(x["low"]) for x in last_5[-10:]) - (0.10 * m5_atr),
                )
                stop_dist_loc = max(1e-9, price - provisional_stop)
                obj1 = max(float(x["high"]) for x in last_15[-20:-5]) if len(last_15) >= 25 else max(float(x["high"]) for x in last_15[-5:])
                obj2 = max(float(x["high"]) for x in last_60[-24:-3]) if len(last_60) >= 30 else max(float(x["high"]) for x in last_60[-8:])
                rr_to_obj1 = max(0.0, obj1 - price) / stop_dist_loc
                rr_to_obj2 = max(0.0, obj2 - price) / stop_dist_loc
                location_ok = near_support_zone and not_mid_range and rr_to_obj1 >= 1.2 and rr_to_obj2 >= 2.0
                location_score = (
                    (1.0 if near_support_zone else 0.0) * 35.0
                    + (1.0 if not_mid_range else 0.0) * 25.0
                    + min(2.0, rr_to_obj1 / 1.2) * 20.0
                    + min(2.0, rr_to_obj2 / 2.0) * 20.0
                )
                market_soft_score = float(current_market_ctx.market_soft_score) if current_market_ctx else 0.0
                btc_trend_state = current_market_ctx.btc_trend_state if current_market_ctx else "insufficient_history"
                house_index_state = current_market_ctx.house_index_state if current_market_ctx else "insufficient_history"
                breadth_state = current_market_ctx.breadth_state if current_market_ctx else "insufficient_history"
                vol_state = current_market_ctx.vol_state if current_market_ctx else "insufficient_history"
                symbol_trend_state = (
                    current_symbol_ctx.symbol_trend_state if current_symbol_ctx else "insufficient_history"
                )
                structure_4h_state = (
                    current_symbol_ctx.structure_4h_state if current_symbol_ctx else "insufficient_history"
                )
                rs_state = current_symbol_ctx.rs_state if current_symbol_ctx else "insufficient_history"
                liq_state = current_symbol_ctx.liq_state if current_symbol_ctx else "insufficient_history"
                context_state_stats[f"btc_trend_state_{btc_trend_state}"] += 1
                context_state_stats[f"house_index_state_{house_index_state}"] += 1
                context_state_stats[f"breadth_state_{breadth_state}"] += 1
                context_state_stats[f"vol_state_{vol_state}"] += 1
                context_state_stats[f"symbol_trend_state_{symbol_trend_state}"] += 1
                context_state_stats[f"structure_4h_state_{structure_4h_state}"] += 1
                context_state_stats[f"rs_state_{rs_state}"] += 1
                context_state_stats[f"liq_state_{liq_state}"] += 1
                market_context_rows.append(
                    {
                        "timestamp": ts,
                        "market": market,
                        "market_ok": int(market_ok),
                        "btc_trend_ok": int(current_market_ctx.btc_trend_ok) if current_market_ctx else 0,
                        "house_index_ok": int(current_market_ctx.house_index_ok) if current_market_ctx else 0,
                        "breadth_ok": int(current_market_ctx.breadth_ok) if current_market_ctx else 0,
                        "vol_ok": int(current_market_ctx.vol_ok) if current_market_ctx else 0,
                        "risk_mode": current_market_ctx.risk_mode if current_market_ctx else "off",
                        "breadth": current_market_ctx.breadth if current_market_ctx else 0.0,
                        "btc_vol_pct": current_market_ctx.btc_vol_pct if current_market_ctx else 0.0,
                        "market_soft_score": market_soft_score,
                        "btc_trend_state": btc_trend_state,
                        "btc_trend_valid": int(current_market_ctx.btc_trend_valid) if current_market_ctx else 0,
                        "btc_trend_required_days": int(current_market_ctx.btc_trend_required_days) if current_market_ctx else required_context_days(),
                        "btc_trend_available_days": int(current_market_ctx.btc_trend_available_days) if current_market_ctx else 0,
                        "btc_trend_reason": current_market_ctx.btc_trend_reason if current_market_ctx else "insufficient_history(no_prior_daily_context)",
                        "house_index_state": house_index_state,
                        "house_index_valid": int(current_market_ctx.house_index_valid) if current_market_ctx else 0,
                        "house_index_required_days": int(current_market_ctx.house_index_required_days) if current_market_ctx else required_context_days(),
                        "house_index_available_days": int(current_market_ctx.house_index_available_days) if current_market_ctx else 0,
                        "house_index_reason": current_market_ctx.house_index_reason if current_market_ctx else "insufficient_history(no_prior_daily_context)",
                        "breadth_state": breadth_state,
                        "breadth_valid": int(current_market_ctx.breadth_valid) if current_market_ctx else 0,
                        "breadth_required_days": int(current_market_ctx.breadth_required_days) if current_market_ctx else required_context_days(),
                        "breadth_available_days": int(current_market_ctx.breadth_available_days) if current_market_ctx else 0,
                        "breadth_reason": current_market_ctx.breadth_reason if current_market_ctx else "insufficient_history(no_prior_daily_context)",
                        "vol_state": vol_state,
                        "vol_valid": int(current_market_ctx.vol_valid) if current_market_ctx else 0,
                        "vol_required_days": int(current_market_ctx.vol_required_days) if current_market_ctx else required_context_days(),
                        "vol_available_days": int(current_market_ctx.vol_available_days) if current_market_ctx else 0,
                        "vol_reason": current_market_ctx.vol_reason if current_market_ctx else "insufficient_history(no_prior_daily_context)",
                    }
                )
                symbol_context_rows.append(
                    {
                        "timestamp": ts,
                        "market": market,
                        "symbol_ok": int(symbol_ok),
                        "symbol_trend_ok": int(current_symbol_ctx.symbol_trend_ok) if current_symbol_ctx else 0,
                        "structure_4h_ok": int(current_symbol_ctx.structure_4h_ok) if current_symbol_ctx else 0,
                        "rs_ok": int(current_symbol_ctx.rs_ok) if current_symbol_ctx else 0,
                        "liq_ok": int(current_symbol_ctx.liq_ok) if current_symbol_ctx else 0,
                        "liquidity_class": symbol_liq_class,
                        "rs_slope_20": rs_slope_20,
                        "near_support_zone": int(near_support_zone),
                        "not_mid_range": int(not_mid_range),
                        "rr1_ok": int(rr_to_obj1 >= 1.2),
                        "rr2_ok": int(rr_to_obj2 >= 2.0),
                        "rr_to_obj1": rr_to_obj1,
                        "rr_to_obj2": rr_to_obj2,
                        "location_score": location_score,
                        "symbol_trend_state": symbol_trend_state,
                        "symbol_trend_valid": int(current_symbol_ctx.symbol_trend_valid) if current_symbol_ctx else 0,
                        "symbol_trend_required_days": int(current_symbol_ctx.symbol_trend_required_days) if current_symbol_ctx else required_context_days(),
                        "symbol_trend_available_days": int(current_symbol_ctx.symbol_trend_available_days) if current_symbol_ctx else 0,
                        "symbol_trend_reason": current_symbol_ctx.symbol_trend_reason if current_symbol_ctx else "insufficient_history(no_prior_daily_context)",
                        "structure_4h_state": structure_4h_state,
                        "structure_4h_valid": int(current_symbol_ctx.structure_4h_valid) if current_symbol_ctx else 0,
                        "structure_4h_required_bars": int(current_symbol_ctx.structure_4h_required_bars) if current_symbol_ctx else 50,
                        "structure_4h_available_bars": int(current_symbol_ctx.structure_4h_available_bars) if current_symbol_ctx else len(last_240),
                        "structure_4h_reason": current_symbol_ctx.structure_4h_reason if current_symbol_ctx else "insufficient_history(no_prior_daily_context)",
                        "rs_state": rs_state,
                        "rs_valid": int(current_symbol_ctx.rs_valid) if current_symbol_ctx else 0,
                        "rs_required_days": int(current_symbol_ctx.rs_required_days) if current_symbol_ctx else 30,
                        "rs_available_days": int(current_symbol_ctx.rs_available_days) if current_symbol_ctx else 0,
                        "rs_reason": current_symbol_ctx.rs_reason if current_symbol_ctx else "insufficient_history(no_prior_daily_context)",
                        "liq_state": liq_state,
                        "liq_valid": int(current_symbol_ctx.liq_valid) if current_symbol_ctx else 0,
                        "liq_reason": current_symbol_ctx.liq_reason if current_symbol_ctx else "insufficient_history(no_prior_daily_context)",
                    }
                )

                blocked_by: list[str] = []
                if enable_context_filters:
                    if not market_ok:
                        blocked_by.append("market_context")
                    if not symbol_ok:
                        blocked_by.append("symbol_context")
                    if not location_ok:
                        blocked_by.append("location_context")

                if blocked_by:
                    if decision.meta.get("setup_ready"):
                        shadow_structure_support = min(float(x["low"]) for x in last_5[-10:])
                        shadow_sweep_low = min(float(x["low"]) for x in last_5[-6:])
                        shadow_obj1 = obj1
                        shadow_obj2 = obj2
                        shadow_plan = build_trade_plan(
                            entry_price=price,
                            structure_support=shadow_structure_support,
                            sweep_low=shadow_sweep_low,
                            atr_5m=max(m5_atr, price * 0.001),
                            objective1=shadow_obj1,
                            objective2=shadow_obj2,
                            risk_amount=equity * max(0.001, min(0.05, risk_per_trade_pct)),
                            validation_window=3,
                            max_hold_bars=36 if regime.regime == "trend_long" else 24,
                        )
                        trade_plan_rows.append(
                            {
                                "timestamp": ts,
                                "market": market,
                                "setup_type": "sweep_reclaim",
                                "plan_valid": int(shadow_plan.valid),
                                "entry_price": shadow_plan.entry_price,
                                "stop_price": shadow_plan.stop_price,
                                "tp1_price": shadow_plan.tp1_price,
                                "tp2_price": shadow_plan.tp2_price,
                                "planned_size": shadow_plan.size,
                                "actual_size": 0.0,
                                "rr_to_obj1": shadow_plan.rr_to_obj1,
                                "rr_to_obj2": shadow_plan.rr_to_obj2,
                                "validation_window": shadow_plan.validation_window,
                                "max_hold_bars": shadow_plan.max_hold_bars,
                                "invalidation_rule": shadow_plan.invalidation_rule,
                                "time_stop_rule": shadow_plan.time_stop_rule,
                                "regime": regime.regime,
                                "liquidity_class": symbol_liq_class,
                                "shadow_flag": 1,
                                "blocked_by": "|".join(blocked_by),
                            }
                        )
                        shadow_candidate_rows.append(
                            {
                                "timestamp": ts,
                                "market": market,
                                "blocked_by": "|".join(blocked_by),
                                "market_ok": int(market_ok),
                                "symbol_ok": int(symbol_ok),
                                "location_ok": int(location_ok),
                                "regime": regime.regime,
                                "score": int(decision.score),
                                "should_enter": int(decision.should_enter),
                                "setup_ready": int(bool(decision.meta.get("setup_ready"))),
                                "structure_signals": int(decision.meta.get("structure_signals", 0)),
                                "reasons": ",".join(decision.reasons),
                                "btc_trend_state": btc_trend_state,
                                "house_index_state": house_index_state,
                                "breadth_state": breadth_state,
                                "vol_state": vol_state,
                                "symbol_trend_state": symbol_trend_state,
                                "structure_4h_state": structure_4h_state,
                                "rs_state": rs_state,
                                "liq_state": liq_state,
                                "market_soft_score": market_soft_score,
                                "rr_to_obj1": rr_to_obj1,
                                "rr_to_obj2": rr_to_obj2,
                                "plan_valid": int(shadow_plan.valid),
                            }
                        )
                    for b in blocked_by:
                        context_filter_stats[f"{b}_reject"] += 1
                    continue

                if decision.meta.get("setup_ready"):
                    setup_count += 1
                    gate_counts["setup_detected"] += 1
                if int(decision.meta.get("structure_signals", 0)) >= 2:
                    gate_counts["structure_2plus"] += 1
                if decision.score >= int(decision.meta.get("total_threshold", 0)):
                    gate_counts["score_pass"] += 1
                if decision.should_enter:
                    trigger_count += 1
                    # Reclaim/trigger detection and entry are separated:
                    # we never enter on the same signal bar, only on retest in next 1~3 bars.
                    if not pending_setup:
                        pending_setup = True
                        pending_expires_idx = i + 5
                        pending_trigger_low = float(last_5[-1]["low"])
                        pending_trigger_high = float(last_5[-1]["high"])
                        pending_anchor_price = float(last_5[-1]["close"])
                        pending_entry_atr = max(m5_atr, price * 0.001)
                        pending_meta = dict(decision.meta)
                        pending_reasons = list(decision.reasons)
                        pending_score = int(decision.score)
                        pending_regime = regime.regime
                        pending_start_n5 = n5
                        gate_counts["await_retest"] += 1

                if pending_setup:
                    if i > pending_expires_idx:
                        pending_setup = False
                        gate_counts["retest_timeout"] += 1
                        retest_timeout_count += 1
                        continue
                    if float(last_5[-1]["low"]) < pending_trigger_low:
                        pending_setup = False
                        gate_counts["retest_fail"] += 1
                        continue
                    m1_lows = [float(x["low"]) for x in last_1[-3:]]
                    m1_closes = [float(x["close"]) for x in last_1[-3:]]
                    one_min_higher_low = len(m1_lows) >= 3 and m1_lows[-1] >= m1_lows[-2] and m1_closes[-1] >= m1_closes[-2]
                    one_min_break = len(m1_closes) >= 4 and m1_closes[-1] > max(m1_closes[-4:-1])
                    retest_zone_low = pending_anchor_price - (0.50 * pending_entry_atr)
                    retest_zone_high = pending_anchor_price - (0.05 * pending_entry_atr)
                    retest_entry_ok = retest_zone_low <= price <= retest_zone_high
                    m5_e20_now = m5_e20_base[-1]
                    ob_fvg_edge_retest = abs(price - m5_e20_now) <= (0.25 * pending_entry_atr)
                    sr_level_now = max(float(x["high"]) for x in last_5[-24:-6]) if len(last_5) >= 25 else max(float(x["high"]) for x in last_5[-6:])
                    sr_flip_retest = abs(price - sr_level_now) <= (0.25 * pending_entry_atr)
                    trigger_range = max(1e-9, pending_trigger_high - pending_trigger_low)
                    retrace_ratio = (pending_trigger_high - price) / trigger_range
                    trigger_retrace_ok = 0.30 <= retrace_ratio <= 0.60
                    retest_signal_ok = ob_fvg_edge_retest or sr_flip_retest or trigger_retrace_ok
                    zone_mid = (pending_trigger_low + pending_trigger_high) * 0.5
                    zone_upper = pending_trigger_high
                    origin_zone_distance_atr = (price - zone_upper) / max(1e-9, pending_entry_atr)
                    zone_distance_atr = origin_zone_distance_atr
                    if origin_zone_distance_atr > 0.60:
                        pending_setup = False
                        gate_counts["late_entry_reject"] += 1
                        late_entry_rejected_count += 1
                        rejected_by_zone_distance_count += 1
                        continue

                    m5_structure_hold = m5_closes_base[-1] >= m5_e20_base[-1] and m5_closes_base[-1] >= m5_closes_base[-2]
                    mini_break_bonus = one_min_break
                    bars_since_trigger_5m = max(0, n5 - pending_start_n5)

                    entry_type_candidate = "none"
                    entry_mode_label = "none"
                    setup_type_candidate = "none"
                    liquidity_class_candidate = classify_liquidity_class(
                        avg_notional_5m,
                        spread_pct,
                        max(1e-9, pending_entry_atr / max(price, 1e-9)),
                    )
                    micro_base_low = pending_trigger_low
                    micro_base_high = pending_trigger_high
                    a2_base_low = pending_trigger_low
                    a2_base_high = pending_trigger_high
                    a_variant = "none"
                    # Unified setup classification (coin-agnostic).
                    a1_confirmed = retest_entry_ok and retest_signal_ok and one_min_higher_low
                    a2_confirmed = False
                    a2_zone_key = ""
                    if not a1_confirmed:
                        shallow_len = 3 if bars_since_trigger_5m >= 3 else max(1, bars_since_trigger_5m + 1)
                        shallow_slice = last_5[-shallow_len:]
                        shallow_lows = [float(x["low"]) for x in shallow_slice]
                        shallow_highs = [float(x["high"]) for x in shallow_slice]
                        shallow_closes = [float(x["close"]) for x in shallow_slice]
                        shallow_opens = [float(x["open"]) for x in shallow_slice]
                        a2_base_low = min(shallow_lows)
                        a2_base_high = max(shallow_highs)
                        shallow_window_ok = bars_since_trigger_5m <= 3

                        c_close_hold_mid = shallow_closes[-1] >= (zone_mid - 0.02 * pending_entry_atr)
                        c_trigger_not_broken = a2_base_low >= pending_trigger_low
                        c_range_tight = (a2_base_high - a2_base_low) <= (1.40 * pending_entry_atr)
                        c_ema_hold = shallow_closes[-1] >= (m5_e20_base[-1] - 0.08 * pending_entry_atr)
                        bearish_bodies = sum(1 for o, cl in zip(shallow_opens, shallow_closes) if cl < o)
                        c_not_heavy_bear = bearish_bodies < 2
                        c_base_above_zone_low = a2_base_low > (pending_trigger_low - 0.08 * pending_entry_atr)
                        shallow_vol_now = float(shallow_slice[-1]["volume"])
                        shallow_vol_ma = mean(float(x["volume"]) for x in last_5[-20:]) if len(last_5) >= 20 else max(1e-9, shallow_vol_now)
                        c_volume_context_ok = (shallow_vol_now / max(1e-9, shallow_vol_ma)) >= 0.95
                        h1_closes_now = [float(x["close"]) for x in last_60]
                        h1_e20_now = ema(h1_closes_now, 20)[-1]
                        c_htf_support = (m15_closes_base[-1] > m15_e20_base[-1]) and (h1_closes_now[-1] > h1_e20_now)
                        local_vwap = sum(float(x["close"]) * float(x["volume"]) for x in last_5[-20:]) / max(
                            1e-9, sum(float(x["volume"]) for x in last_5[-20:])
                        )
                        c_hva_reaction_ok = abs(price - local_vwap) <= (0.55 * pending_entry_atr)
                        hold_score = (
                            int(c_close_hold_mid)
                            + int(c_base_above_zone_low)
                            + int(c_range_tight)
                            + int(c_not_heavy_bear)
                            + int(c_ema_hold)
                            + int(c_volume_context_ok)
                            + int(c_hva_reaction_ok)
                            + int(c_htf_support)
                        )
                        context_support = c_volume_context_ok or c_hva_reaction_ok or c_htf_support
                        a2_confirmed = shallow_window_ok and hold_score >= 4 and context_support
                        a2_zone_key = f"{pending_trigger_low:.1f}|{pending_trigger_high:.1f}"
                        if a2_confirmed and a2_zone_key in a2_blocked_zones:
                            a2_confirmed = False
                            a2_same_zone_block_reject_count += 1
                        if shallow_window_ok and (hold_score < 4 or (not context_support)):
                            a2_hold_score_reject_count += 1

                    if a1_confirmed:
                        entry_type_candidate = "A"
                        entry_mode_label = "classic_retest"
                        setup_type_candidate = "classic_retest"
                        if "liquidity_sweep" in pending_reasons:
                            setup_type_candidate = "sweep_reclaim"
                        elif sr_flip_retest:
                            setup_type_candidate = "breakout_retest"
                        a_variant = "A1"
                        retest_confirmed_count += 1
                    elif a2_confirmed:
                        entry_type_candidate = "A"
                        entry_mode_label = "shallow_hold"
                        setup_type_candidate = "shallow_hold"
                        a_variant = "A2"
                        retest_confirmed_count += 1
                    else:
                        if retest_entry_ok and retest_signal_ok and (not one_min_higher_low):
                            rejected_by_1m_hl_missing_a += 1
                        if bars_since_trigger_5m > 3:
                            pending_setup = False
                            gate_counts["b_ttl_expire"] += 1
                            continue

                    # keep historical counters for compatibility
                    if entry_type_candidate == "A":
                        if setup_type_candidate in {"classic_retest", "breakout_retest", "sweep_reclaim"}:
                            a_variant = "A1"
                        else:
                            a_variant = "A2"

                    if entry_type_candidate == "none":
                        if (not one_min_higher_low) and (not one_min_break):
                            rejected_by_1m_hl_missing_count += 1
                        continue

                    # Keep shallow_hold as research-only by default:
                    # detect/log remains, but execution is skipped.
                    if setup_type_candidate == "shallow_hold" and not enable_shallow_hold_execution:
                        gate_counts["shallow_hold_research_skip"] += 1
                        # keep pending setup alive within TTL so stronger classic/sweep/breakout
                        # confirmations can still trigger real execution.
                        continue

                    # Skip entries when projected move is too small versus round-trip trading costs.
                    roundtrip_cost_ratio = (2.0 * slippage) + (2.0 * fee_rate)
                    atr_ratio_now = max(1e-9, pending_entry_atr / max(price, 1e-9))
                    vol5_now = float(last_5[-1]["volume"])
                    vol5_ma20 = mean(float(x["volume"]) for x in last_5[-20:]) if len(last_5) >= 20 else max(1e-9, vol5_now)
                    vol15_now = sum(float(x["volume"]) for x in last_5[-3:])
                    vol15_ma = mean(
                        sum(float(y["volume"]) for y in last_5[k - 3 : k])
                        for k in range(6, len(last_5) + 1)
                    ) if len(last_5) >= 9 else max(1e-9, vol15_now)
                    vol60_now = float(last_60[-1]["volume"])
                    vol60_ma20 = mean(float(x["volume"]) for x in last_60[-20:]) if len(last_60) >= 20 else max(1e-9, vol60_now)
                    vol5_ratio = vol5_now / max(1e-9, vol5_ma20)
                    vol15_ratio = vol15_now / max(1e-9, vol15_ma)
                    vol60_ratio = vol60_now / max(1e-9, vol60_ma20)
                    volume_context_score = (
                        min(1.8, max(0.4, vol5_ratio)) * 0.45
                        + min(1.8, max(0.4, vol15_ratio)) * 0.35
                        + min(1.8, max(0.4, vol60_ratio)) * 0.20
                    )
                    sweep_reclaim_boost = 0.15 if ("liquidity_sweep" in pending_reasons and vol5_ratio >= 1.15) else 0.0
                    volume_context_score = min(1.8, max(0.5, volume_context_score + sweep_reclaim_boost))
                    vwap60 = sum(float(x["close"]) * float(x["volume"]) for x in last_60[-30:]) / max(
                        1e-9, sum(float(x["volume"]) for x in last_60[-30:])
                    )
                    high_volume_area_reaction = max(
                        0.0,
                        min(
                            1.5,
                            (1.0 - min(1.0, abs(price - vwap60) / max(1e-9, pending_entry_atr)))
                            * min(1.2, vol5_ratio),
                        ),
                    )
                    spread_factor = min(1.6, max(0.8, 1.0 + (spread_pct * 60.0)))
                    volatility_factor = min(1.4, max(0.85, 1.0 + ((atr_ratio_now - 0.01) * 8.0)))
                    liquidity_edge_factor = {"L1": 0.92, "L2": 1.0, "L3": 1.15}.get(liquidity_class_candidate, 1.0)
                    setup_edge_factor = {
                        "classic_retest": 0.92,
                        "breakout_retest": 0.96,
                        "sweep_reclaim": 1.00,
                        "shallow_hold": 1.10,
                    }.get(setup_type_candidate, 1.0)
                    regime_edge_factor = {"trend_long": 0.95, "range_rebound": 1.00, "cautious": 1.10}.get(pending_regime, 1.0)
                    volume_edge_factor = min(1.15, max(0.85, 1.05 - ((volume_context_score - 1.0) * 0.18)))
                    effective_edge_multiple = float(pending_meta.get("edge_mult", min_edge_multiple))
                    effective_edge_multiple *= (
                        spread_factor
                        * volatility_factor
                        * liquidity_edge_factor
                        * setup_edge_factor
                        * regime_edge_factor
                        * volume_edge_factor
                    )
                    effective_edge_multiple = min(2.2, max(0.60, effective_edge_multiple))
                    target_atr_mult = 3.0 if pending_regime == "trend_long" else 1.8
                    projected_edge_ratio = (target_atr_mult * max(pending_entry_atr, price * 0.001)) / max(price, 1e-9)
                    required_edge_ratio = roundtrip_cost_ratio * effective_edge_multiple
                    sweep_candidate_row: dict[str, Any] | None = None
                    if setup_type_candidate == "sweep_reclaim":
                        sweep_candidate_seq += 1
                        sweep_candidate_row = {
                            "timestamp": ts,
                            "market": market,
                            "liquidity_class": liquidity_class_candidate,
                            "regime": pending_regime,
                            "setup_type": setup_type_candidate,
                            "candidate_id": sweep_candidate_seq,
                            "accepted": "rejected",
                            "rejection_reason": "",
                            "quality_ratio": 0.0,
                            "reclaim_strength": 0.0,
                            "sweep_depth": 0.0,
                            "entry_distance_from_reclaim": 0.0,
                            "stop_distance_vs_first_target": 0.0,
                            "required_r": 0.0,
                            "actual_r": 0.0,
                            "required_edge": required_edge_ratio,
                            "actual_edge": projected_edge_ratio,
                            "edge_fill_ratio": projected_edge_ratio / max(1e-9, required_edge_ratio),
                            "base_edge": float(pending_meta.get("edge_mult", min_edge_multiple)),
                            "spread_factor": spread_factor,
                            "volatility_factor": volatility_factor,
                            "liquidity_factor": liquidity_edge_factor,
                            "setup_quality_factor": setup_edge_factor,
                            "volume_context_factor": volume_edge_factor,
                            "volume_context_score": volume_context_score,
                            "high_volume_area_score": high_volume_area_reaction,
                            "stabilization_pass": "",
                            "stabilization_fail_reason": "",
                            "stabilization_context_1m5m": "",
                            "first_target_distance": 0.0,
                            "stop_distance": 0.0,
                            "final_size": 0.0,
                            "realized_pnl": "",
                            "mfe": "",
                            "mae": "",
                            "tp1_hit": "",
                            "tp2_hit": "",
                            "fail_fast": "",
                        }
                    edge_size_relax_mult = 1.0
                    edge_conditional_tiny_pending = False
                    edge_fill_ratio_now = projected_edge_ratio / max(1e-9, required_edge_ratio)
                    if projected_edge_ratio < required_edge_ratio:
                        # sweep_reclaim core gate uses edge_fill_ratio>=0.85 as the execution floor.
                        # Do not hard reject sweep here; let core gate below decide.
                        if setup_type_candidate == "sweep_reclaim":
                            pass
                        else:
                            allow_edge_relax = (
                                setup_type_candidate == "sweep_reclaim"
                                and liquidity_class_candidate == "L3"
                            )
                            if allow_edge_relax and enable_sweep_l3_edge_band:
                                if edge_fill_ratio_now >= 0.85:
                                    edge_size_relax_mult = 0.25
                                    gate_counts["sweep_edge_soft_allow"] += 1
                                elif edge_fill_ratio_now >= 0.70:
                                    edge_conditional_tiny_pending = True
                                else:
                                    gate_counts["edge_reject"] += 1
                                    if entry_type_candidate == "A":
                                        rejected_by_edge_a += 1
                                    else:
                                        rejected_by_edge_b += 1
                                    rejected_by_edge_by_setup_type[setup_type_candidate] += 1
                                    if sweep_candidate_row is not None:
                                        sweep_candidate_row["rejection_reason"] = "edge_reject"
                                        sweep_candidate_rows.append(sweep_candidate_row)
                                    pending_setup = False
                                    continue
                            else:
                                gate_counts["edge_reject"] += 1
                                if entry_type_candidate == "A":
                                    rejected_by_edge_a += 1
                                else:
                                    rejected_by_edge_b += 1
                                rejected_by_edge_by_setup_type[setup_type_candidate] += 1
                                if sweep_candidate_row is not None:
                                    sweep_candidate_row["rejection_reason"] = "edge_reject"
                                    sweep_candidate_rows.append(sweep_candidate_row)
                                pending_setup = False
                                continue

                    budget = equity * max(0.0, min(1.0, max_notional_pct))
                    qty_cap = OrderManager.calc_quantity(budget, price, fee_rate=fee_rate, slippage_buffer=slippage)
                    entry_price = price * (1 + slippage)
                    structure_stop = (
                        min(float(x["low"]) for x in last_5[-10:])
                        if pending_regime == "trend_long"
                        else min(float(x["low"]) for x in last_5[-6:])
                    )
                    min_atr_stop = entry_price - (0.8 * max(pending_entry_atr, price * 0.001))
                    stop_price_candidate = min(structure_stop, min_atr_stop)
                    stop_distance = max(1e-9, entry_price - stop_price_candidate)
                    if entry_type_candidate == "A":
                        # pre-entry stabilization for shallow setups
                        if setup_type_candidate in {"shallow_hold", "sweep_reclaim"}:
                            last_1m_close = float(last_1[-1]["close"])
                            a2_base_mid = (a2_base_low + a2_base_high) * 0.5
                            if sweep_candidate_row is not None:
                                sweep_candidate_row["stabilization_context_1m5m"] = (
                                    f"last_1m_close={last_1m_close:.6f};trigger_low={pending_trigger_low:.6f};"
                                    f"base_mid={a2_base_mid:.6f};m5_close={m5_closes_base[-1]:.6f};m5_e20={m5_e20_base[-1]:.6f}"
                                )
                            if last_1m_close < pending_trigger_low or last_1m_close < a2_base_mid:
                                pending_setup = False
                                a2_pre_entry_stabilization_reject_count += 1
                                if sweep_candidate_row is not None:
                                    sweep_candidate_row["stabilization_pass"] = False
                                    sweep_candidate_row["stabilization_fail_reason"] = "below_trigger_or_base_mid"
                                    sweep_candidate_row["rejection_reason"] = "pre_entry_stabilization_reject"
                                    sweep_candidate_rows.append(sweep_candidate_row)
                                continue
                            if sweep_candidate_row is not None:
                                sweep_candidate_row["stabilization_pass"] = True
                        # Unified chase based on base-edge > trigger > origin.
                        base_edge = max(a2_base_high, zone_upper)
                        chase_atr = max(0.0, (entry_price - base_edge) / max(1e-9, pending_entry_atr))
                        if chase_atr > 0.30:
                            pending_setup = False
                            gate_counts["chase_reject"] += 1
                            rejected_by_chase_a += 1
                            rejected_by_chase_by_setup_type[setup_type_candidate] += 1
                            if setup_type_candidate == "shallow_hold":
                                a2_chase_reject_count += 1
                            if sweep_candidate_row is not None:
                                sweep_candidate_row["rejection_reason"] = "chase_reject"
                                sweep_candidate_rows.append(sweep_candidate_row)
                            continue
                    if (entry_price - pending_trigger_low) > (1.20 * stop_distance):
                        pending_setup = False
                        gate_counts["distance_reject"] += 1
                        if sweep_candidate_row is not None:
                            sweep_candidate_row["rejection_reason"] = "distance_reject"
                            sweep_candidate_rows.append(sweep_candidate_row)
                        continue
                    if entry_type_candidate == "A" and setup_type_candidate in {"shallow_hold", "sweep_reclaim"}:
                        # shallow/sweep use tighter invalidation
                        a2_struct_stop = max(pending_trigger_low, a2_base_low)
                        a2_atr_stop = entry_price - (0.35 * max(pending_entry_atr, price * 0.001))
                        stop_price_candidate = max(a2_struct_stop, a2_atr_stop)
                        stop_distance = max(1e-9, entry_price - stop_price_candidate)

                    first_res_15 = max(float(x["high"]) for x in last_15[-20:-5]) if len(last_15) >= 25 else max(float(x["high"]) for x in last_15[-5:])
                    first_liquidity = max(float(x["high"]) for x in last_5[-25:-5]) if len(last_5) >= 25 else max(float(x["high"]) for x in last_5[-5:])
                    sweep_depth = 0.0
                    reclaim_strength = 0.0
                    reclaim_quality_ratio = 0.0
                    sweep_entry_distance_from_reclaim = 0.0
                    if entry_type_candidate == "A":
                        first_target = min(first_res_15, first_liquidity)
                        target_distance = max(0.0, first_target - entry_price)
                        target_r_multiple = target_distance / max(1e-9, stop_distance)
                        base_required_r = 1.00 if pending_regime == "trend_long" else 0.85
                        target_factor, _ = setup_type_factors(setup_type_candidate)
                        liquidity_target_factor = {"L1": 0.90, "L2": 1.00, "L3": 1.15}.get(liquidity_class_candidate, 1.0)
                        regime_target_factor = {"trend_long": 0.95, "range_rebound": 1.00, "cautious": 1.15}.get(pending_regime, 1.0)
                        setup_quality_factor = {
                            "classic_retest": 0.92,
                            "breakout_retest": 0.96,
                            "sweep_reclaim": 1.00,
                            "shallow_hold": 1.10,
                        }.get(setup_type_candidate, 1.0)
                        volume_target_factor = min(1.12, max(0.90, 1.03 - ((volume_context_score - 1.0) * 0.18)))
                        min_target_r = (
                            base_required_r
                            * target_factor
                            * liquidity_target_factor
                            * regime_target_factor
                            * setup_quality_factor
                            * volume_target_factor
                        )
                        min_target_r = min(1.60, max(0.60, min_target_r))
                        if setup_type_candidate == "sweep_reclaim":
                            prev_range_low = min(float(x["low"]) for x in last_5[-12:-2]) if len(last_5) >= 12 else min(float(x["low"]) for x in last_5[-6:])
                            sweep_low = min(float(x["low"]) for x in last_5[-6:])
                            sweep_depth = max(0.0, (prev_range_low - sweep_low) / max(1e-9, pending_entry_atr))
                            reclaim_strength = max(0.0, (price - zone_mid) / max(1e-9, pending_entry_atr))
                            reclaim_quality_ratio = reclaim_strength / max(1e-9, sweep_depth)
                            sweep_entry_distance_from_reclaim = max(
                                0.0, (entry_price - pending_anchor_price) / max(1e-9, pending_entry_atr)
                            )
                    else:
                        # Step-1: B target uses micro-base TP1 feasibility, not origin-zone resistance.
                        tp1_base = micro_base_high + ((0.55 if pending_regime == "trend_long" else 0.45) * pending_entry_atr)
                        recent_swing = max(float(x["high"]) for x in last_5[-8:-1]) if len(last_5) >= 8 else float(last_5[-1]["high"])
                        tp1_floor = entry_price + ((0.35 if pending_regime == "trend_long" else 0.28) * pending_entry_atr)
                        b_tp1_candidate = max(tp1_base, recent_swing, tp1_floor)
                        target_distance = max(0.0, b_tp1_candidate - entry_price)
                        target_r_multiple = target_distance / max(1e-9, stop_distance)
                        if zone_distance_atr <= 0.18:
                            min_target_r = 0.72 if pending_regime == "trend_long" else 0.62
                        elif zone_distance_atr <= 0.28:
                            min_target_r = 0.62 if pending_regime == "trend_long" else 0.55
                        else:
                            min_target_r = 0.52 if pending_regime == "trend_long" else 0.48
                    quality_size_relax_mult = 1.0

                    if setup_type_candidate == "sweep_reclaim":
                        stop_to_target_ratio = stop_distance / max(1e-9, target_distance)
                        if sweep_candidate_row is not None:
                            sweep_candidate_row["quality_ratio"] = reclaim_quality_ratio
                            sweep_candidate_row["reclaim_strength"] = reclaim_strength
                            sweep_candidate_row["sweep_depth"] = sweep_depth
                            sweep_candidate_row["entry_distance_from_reclaim"] = sweep_entry_distance_from_reclaim
                            sweep_candidate_row["stop_distance_vs_first_target"] = stop_to_target_ratio
                            sweep_candidate_row["required_r"] = min_target_r
                            sweep_candidate_row["actual_r"] = target_r_multiple
                            sweep_candidate_row["first_target_distance"] = target_distance
                            sweep_candidate_row["stop_distance"] = stop_distance
                        # Quality filter 1: reclaim_strength / sweep_depth
                        if reclaim_quality_ratio < 0.60:
                            allow_quality_relax = (
                                enable_sweep_l3_quality_conditional
                                and liquidity_class_candidate == "L3"
                                and reclaim_quality_ratio >= 0.50
                                and sweep_entry_distance_from_reclaim <= 0.18
                                and stop_to_target_ratio <= 2.0
                            )
                            if allow_quality_relax:
                                quality_size_relax_mult = 0.35
                                gate_counts["sweep_quality_ratio_soft_allow"] += 1
                            else:
                                pending_setup = False
                                gate_counts["sweep_quality_ratio_reject"] += 1
                                rejected_by_target_a += 1
                                rejected_by_target_by_setup_type[setup_type_candidate] += 1
                                if sweep_candidate_row is not None:
                                    sweep_candidate_row["rejection_reason"] = "sweep_quality_ratio_reject"
                                    sweep_candidate_rows.append(sweep_candidate_row)
                                continue
                        # Quality filter 2: entry too far from reclaim
                        if sweep_entry_distance_from_reclaim > 0.25:
                            pending_setup = False
                            gate_counts["sweep_entry_distance_reject"] += 1
                            rejected_by_chase_a += 1
                            rejected_by_chase_by_setup_type[setup_type_candidate] += 1
                            if sweep_candidate_row is not None:
                                sweep_candidate_row["rejection_reason"] = "sweep_entry_distance_reject"
                                sweep_candidate_rows.append(sweep_candidate_row)
                            continue
                        # Quality filter 3: stop distance vs first target
                        if stop_to_target_ratio > 2.5:
                            pending_setup = False
                            gate_counts["sweep_stop_target_reject"] += 1
                            rejected_by_target_a += 1
                            rejected_by_target_by_setup_type[setup_type_candidate] += 1
                            if sweep_candidate_row is not None:
                                sweep_candidate_row["rejection_reason"] = "sweep_stop_target_reject"
                                sweep_candidate_rows.append(sweep_candidate_row)
                            continue
                        # Sweep execution core hard criteria:
                        # stabilization_pass=1, quality_ratio>=0.8, edge_fill_ratio>=0.85
                        stabilization_ok = bool(sweep_candidate_row.get("stabilization_pass", False) if sweep_candidate_row is not None else True)
                        trigger_snapshot = evaluate_sweep_reclaim_trigger(
                            setup_type=setup_type_candidate,
                            stabilization_pass=stabilization_ok,
                            quality_ratio=reclaim_quality_ratio,
                            edge_fill_ratio=edge_fill_ratio_now,
                            reclaim_strength=reclaim_strength,
                            sweep_depth=sweep_depth,
                            reclaim_anchor=pending_anchor_price,
                            sweep_low=pending_trigger_low,
                        )
                        if sweep_candidate_row is not None:
                            sweep_candidate_row["trigger_score"] = trigger_snapshot.trigger_score
                        if not trigger_snapshot.trigger_ok:
                            pending_setup = False
                            a2_pre_entry_stabilization_reject_count += 1
                            if sweep_candidate_row is not None:
                                sweep_candidate_row["rejection_reason"] = "trigger_not_ok"
                                sweep_candidate_rows.append(sweep_candidate_row)
                            continue
                        if reclaim_quality_ratio < 0.8:
                            pending_setup = False
                            gate_counts["sweep_quality_ratio_reject"] += 1
                            rejected_by_target_a += 1
                            rejected_by_target_by_setup_type[setup_type_candidate] += 1
                            if sweep_candidate_row is not None:
                                sweep_candidate_row["rejection_reason"] = "sweep_quality_ratio_reject"
                                sweep_candidate_rows.append(sweep_candidate_row)
                            continue
                        if edge_fill_ratio_now < 0.85:
                            pending_setup = False
                            gate_counts["edge_reject"] += 1
                            rejected_by_edge_a += 1
                            rejected_by_edge_by_setup_type[setup_type_candidate] += 1
                            if sweep_candidate_row is not None:
                                sweep_candidate_row["rejection_reason"] = "edge_reject"
                                sweep_candidate_rows.append(sweep_candidate_row)
                            continue
                        if edge_conditional_tiny_pending:
                            conditional_ok = (
                                reclaim_quality_ratio >= 0.8
                                and sweep_entry_distance_from_reclaim <= 0.18
                                and stop_to_target_ratio <= 1.2
                                and bool(sweep_candidate_row.get("stabilization_pass", False) if sweep_candidate_row is not None else True)
                            )
                            if conditional_ok:
                                edge_size_relax_mult = 0.12
                                gate_counts["sweep_edge_conditional_allow"] += 1
                            else:
                                pending_setup = False
                                gate_counts["edge_reject"] += 1
                                rejected_by_edge_a += 1
                                rejected_by_edge_by_setup_type[setup_type_candidate] += 1
                                if sweep_candidate_row is not None:
                                    sweep_candidate_row["rejection_reason"] = "edge_conditional_reject"
                                    sweep_candidate_rows.append(sweep_candidate_row)
                                continue
                    gate_counts["edge_pass"] += 1
                    if target_r_multiple < min_target_r:
                        pending_setup = False
                        gate_counts["target_r_reject"] += 1
                        rejected_by_first_target_distance_count += 1
                        if entry_type_candidate == "A":
                            rejected_by_target_a += 1
                            rejected_by_target_by_setup_type[setup_type_candidate] += 1
                        else:
                            rejected_by_target_b += 1
                            shortfall = max(0.0, min_target_r - target_r_multiple)
                            b_target_reject_count += 1
                            b_target_required_r_sum += min_target_r
                            b_target_actual_r_sum += target_r_multiple
                            b_target_shortfall_sum += shortfall
                            if shortfall <= 0.05:
                                b_target_shortfall_small_count += 1
                            elif shortfall <= 0.15:
                                b_target_shortfall_medium_count += 1
                            else:
                                b_target_shortfall_large_count += 1
                        if sweep_candidate_row is not None:
                            sweep_candidate_row["rejection_reason"] = "target_r_reject"
                            sweep_candidate_rows.append(sweep_candidate_row)
                        continue

                    # Trade planner: entry/stop/tp/time/invalidation must be resolved pre-entry.
                    structure_support_5m = min(float(x["low"]) for x in last_5[-10:])
                    objective1 = first_target if entry_type_candidate == "A" else b_tp1_candidate
                    objective2 = (
                        max(float(x["high"]) for x in last_60[-20:-3])
                        if len(last_60) >= 24
                        else max(float(x["high"]) for x in last_60[-8:])
                    )
                    plan_risk_amount = equity * max(0.001, min(0.05, risk_per_trade_pct))
                    trade_plan = build_trade_plan(
                        entry_price=entry_price,
                        structure_support=structure_support_5m,
                        sweep_low=pending_trigger_low,
                        atr_5m=max(pending_entry_atr, price * 0.001),
                        objective1=objective1,
                        objective2=objective2,
                        risk_amount=plan_risk_amount,
                        validation_window=3 if setup_type_candidate == "sweep_reclaim" else 2,
                        max_hold_bars=36 if pending_regime == "trend_long" else 24,
                    )
                    if not trade_plan.valid:
                        context_filter_stats["planner_reject"] += 1
                        pending_setup = False
                        if sweep_candidate_row is not None:
                            sweep_candidate_row["rejection_reason"] = "plan_invalid"
                            sweep_candidate_rows.append(sweep_candidate_row)
                        trade_plan_rows.append(
                            {
                                "timestamp": ts,
                                "market": market,
                                "setup_type": setup_type_candidate,
                                "plan_valid": 0,
                                "entry_price": entry_price,
                                "stop_price": trade_plan.stop_price,
                                "tp1_price": trade_plan.tp1_price,
                                "tp2_price": trade_plan.tp2_price,
                                "rr_to_obj1": trade_plan.rr_to_obj1,
                                "rr_to_obj2": trade_plan.rr_to_obj2,
                                "validation_window": trade_plan.validation_window,
                                "max_hold_bars": trade_plan.max_hold_bars,
                                "invalidation_rule": trade_plan.invalidation_rule,
                                "time_stop_rule": trade_plan.time_stop_rule,
                            }
                        )
                        continue

                    stop_price_candidate = trade_plan.stop_price
                    stop_distance = max(1e-9, entry_price - stop_price_candidate)

                    size_scale = max(0.2, min(1.2, float(pending_meta.get("size_scale", 1.0))))
                    if entry_type_candidate == "A":
                        base_edge = max(a2_base_high, zone_upper)
                        chase_atr = max(0.0, (entry_price - base_edge) / max(1e-9, pending_entry_atr))
                        if setup_type_candidate == "shallow_hold":
                            if chase_atr <= 0.08:
                                distance_mult = 0.55
                            elif chase_atr <= 0.14:
                                distance_mult = 0.35
                            elif chase_atr <= 0.20:
                                distance_mult = 0.18
                            else:
                                distance_mult = 0.0
                        else:
                            if chase_atr <= 0.10:
                                distance_mult = 0.6
                            elif chase_atr <= 0.16:
                                distance_mult = 0.4
                            elif chase_atr <= 0.22:
                                distance_mult = 0.2
                            else:
                                distance_mult = 0.0
                        if distance_mult <= 0:
                            pending_setup = False
                            gate_counts["chase_reject"] += 1
                            rejected_by_chase_a += 1
                            rejected_by_chase_by_setup_type[setup_type_candidate] += 1
                            if sweep_candidate_row is not None:
                                sweep_candidate_row["rejection_reason"] = "chase_reject"
                                sweep_candidate_rows.append(sweep_candidate_row)
                            continue
                        _, setup_size_factor = setup_type_factors(setup_type_candidate)
                        liquidity_size_factor = {"L1": 1.00, "L2": 0.80, "L3": 0.60}.get(liquidity_class_candidate, 0.80)
                        regime_size_factor = {"trend_long": 1.00, "range_rebound": 0.85, "cautious": 0.60}.get(pending_regime, 0.70)
                        size_scale *= setup_size_factor * liquidity_size_factor * regime_size_factor * distance_mult
                        if one_min_higher_low:
                            size_scale *= 1.15
                        if one_min_break:
                            size_scale *= 1.05
                        if setup_type_candidate == "shallow_hold":
                            size_scale = min(size_scale, 0.25)
                            size_scale = max(size_scale, 0.15)
                        if setup_type_candidate == "sweep_reclaim":
                            if reclaim_quality_ratio < 1.0:
                                size_scale *= 0.65
                            if sweep_entry_distance_from_reclaim > 0.18:
                                size_scale *= 0.65
                            stop_to_target_ratio = stop_distance / max(1e-9, target_distance)
                            if stop_to_target_ratio > 2.0:
                                size_scale *= 0.60
                            size_scale *= edge_size_relax_mult
                            size_scale *= quality_size_relax_mult
                    if entry_type_candidate == "B":
                        # Soft-band size scaling for continuation distance from micro-base
                        if zone_distance_atr <= 0.22:
                            b_size_mult = 0.50
                        elif zone_distance_atr <= 0.30:
                            b_size_mult = 0.35
                        else:
                            b_size_mult = 0.22
                        # 1m confirmations are boosts, not hard gates.
                        if one_min_higher_low:
                            b_size_mult = min(0.50, b_size_mult + 0.05)
                        if one_min_break:
                            b_size_mult = min(0.50, b_size_mult + 0.05)
                        size_scale *= b_size_mult
                    if pending_regime == "cautious":
                        size_scale *= 0.50 if entry_type_candidate == "A" else 0.25
                    volume_size_factor = min(1.25, max(0.60, 0.95 + ((volume_context_score - 1.0) * 0.35)))
                    size_scale *= volume_size_factor
                    risk_amount = equity * max(0.001, min(0.05, risk_per_trade_pct * size_scale))
                    qty_risk = risk_amount / stop_distance
                    qty = min(qty_cap, qty_risk) * 0.30
                    if qty <= 0:
                        pending_setup = False
                        if sweep_candidate_row is not None:
                            sweep_candidate_row["rejection_reason"] = "qty_zero_reject"
                            sweep_candidate_rows.append(sweep_candidate_row)
                        continue

                    # Execution allowlist by setup type (detection/log stays active).
                    if setup_type_candidate not in set(enabled_execution_setups):
                        gate_counts["execution_setup_disabled"] += 1
                        if sweep_candidate_row is not None:
                            sweep_candidate_row["rejection_reason"] = "execution_setup_disabled"
                            sweep_candidate_rows.append(sweep_candidate_row)
                        continue

                    in_pos = True
                    pending_setup = False
                    entry_validation_passed = False
                    entry_validation_partial_done = False
                    entry_type = entry_type_candidate
                    entry_mode = entry_mode_label
                    entry_a2_zone_key = ""
                    entry_legs = 1
                    second_entry_done = False
                    entry_idx = i
                    entry_regime = pending_regime
                    entry_atr = max(pending_entry_atr, price * 0.001)
                    stop_price = stop_price_candidate
                    initial_stop_price = stop_price_candidate
                    initial_risk_per_unit = max(1e-9, entry_price - initial_stop_price)
                    peak_price = entry_price
                    trough_price = entry_price
                    took_partial = False
                    tp1_hit = False
                    partial_realized_pnl = 0.0
                    close_below_trigger_low_seen = False
                    entry_trigger_low = pending_trigger_low
                    entry_micro_base_low = a2_base_low if setup_type_candidate in {"shallow_hold", "sweep_reclaim"} else pending_trigger_low
                    entry_micro_base_mid = ((a2_base_low + a2_base_high) * 0.5) if setup_type_candidate in {"shallow_hold", "sweep_reclaim"} else pending_trigger_low
                    entry_archetype = str(pending_meta.get("archetype", "none"))
                    entry_setup_type = setup_type_candidate
                    entry_liquidity_class = liquidity_class_candidate
                    entry_volume_context_score = volume_context_score
                    entry_high_volume_reaction = high_volume_area_reaction
                    setup_quality_raw = (
                        (pending_score / max(1.0, float(pending_meta.get("total_threshold", 70)))) * 0.55
                        + (volume_context_score / 1.5) * 0.30
                        + min(1.0, high_volume_area_reaction / 1.2) * 0.15
                    ) * 100.0
                    if setup_quality_raw >= 75.0:
                        entry_setup_quality_bucket = "high"
                    elif setup_quality_raw >= 55.0:
                        entry_setup_quality_bucket = "medium"
                    else:
                        entry_setup_quality_bucket = "low"
                    setup_quality_distribution[entry_setup_quality_bucket] += 1
                    volume_context_score_values.append(volume_context_score)
                    high_volume_area_reaction_values.append(high_volume_area_reaction)
                    l3_decay_partial_done = False
                    tp1_hit_bar_idx = -1
                    entry_signal_id = (
                        f"{market}:{current_sweep_candidate_id}"
                        if current_sweep_candidate_id is not None
                        else f"{market}:{ts}:{i}"
                    )
                    roundtrip_start_equity = equity
                    estimated_cost_total += price * slippage * qty
                    trade_count += 1
                    trade_count_by_liquidity_class[entry_liquidity_class] += 1
                    if entry_type == "A":
                        entry_type_a_count += 1
                        trade_count_by_setup_type[entry_setup_type] += 1
                        if entry_mode_label in {"classic_retest", "breakout_retest", "sweep_reclaim"}:
                            entry_type_a1_count += 1
                        elif entry_mode_label == "shallow_hold":
                            entry_type_a2_count += 1
                            entry_a2_zone_key = a2_zone_key
                    else:
                        entry_type_b_count += 1
                        entry_type_b_zone_dist_values.append(abs(zone_distance_atr))
                    if entry_setup_type == "sweep_reclaim":
                        sweep_trigger_to_entry_delay_bars_values.append(float(bars_since_trigger_5m))
                        sweep_depth_values.append(sweep_depth)
                        sweep_reclaim_strength_values.append(reclaim_strength)
                        sweep_entry_distance_from_reclaim_values.append(sweep_entry_distance_from_reclaim)
                        sweep_stop_distance_vs_first_target_values.append(stop_distance / max(1e-9, target_distance))
                        if sweep_candidate_row is not None:
                            sweep_candidate_row["accepted"] = "accepted"
                            sweep_candidate_row["rejection_reason"] = ""
                            sweep_candidate_row["final_size"] = qty * entry_price
                            sweep_candidate_rows.append(sweep_candidate_row)
                            current_sweep_candidate_id = int(sweep_candidate_row["candidate_id"])
                    current_entry_zone_distance_atr = zone_distance_atr
                    zone_distance_at_entry_values.append(abs(zone_distance_atr))
                    chase_entry = entry_price >= (m5_e20_base[-1] + (0.8 * entry_atr))
                    if chase_entry:
                        entry_after_chase_count += 1
                    if abs(entry_price - last_entry_price) <= max(1e-9, 0.5 * max(entry_atr, last_entry_atr)) and (i - last_exit_idx) <= 12:
                        same_zone_reentry_count += 1
                    last_entry_price = entry_price
                    last_entry_atr = entry_atr
                    trade_plan_rows.append(
                        {
                            "timestamp": ts,
                            "market": market,
                            "setup_type": setup_type_candidate,
                            "plan_valid": 1,
                            "entry_price": trade_plan.entry_price,
                            "stop_price": trade_plan.stop_price,
                            "tp1_price": trade_plan.tp1_price,
                            "tp2_price": trade_plan.tp2_price,
                            "planned_size": trade_plan.size,
                            "actual_size": qty,
                            "rr_to_obj1": trade_plan.rr_to_obj1,
                            "rr_to_obj2": trade_plan.rr_to_obj2,
                            "validation_window": trade_plan.validation_window,
                            "max_hold_bars": trade_plan.max_hold_bars,
                            "invalidation_rule": trade_plan.invalidation_rule,
                            "time_stop_rule": trade_plan.time_stop_rule,
                            "regime": pending_regime,
                            "liquidity_class": liquidity_class_candidate,
                            "shadow_flag": 0,
                            "blocked_by": "",
                        }
                    )
                    events.append(
                        TradeEvent(
                            ts=ts,
                            event="BUY",
                            price=entry_price,
                            qty=qty,
                            score=pending_score,
                            reasons=",".join(pending_reasons)
                            + f";entry_mode={(entry_mode_label if entry_type == 'A' else 'continuation_near_zone')}"
                            + f";setup_type={setup_type_candidate}"
                            + f";liquidity_class={liquidity_class_candidate}"
                            + f";volume_context_score={volume_context_score:.3f}"
                            + f";hva_reaction={high_volume_area_reaction:.3f}"
                            + f";setup_quality_bucket={entry_setup_quality_bucket}"
                            + f";mini_break={int(mini_break_bonus)}"
                            + f";target_r={target_r_multiple:.3f}"
                            + f";required_target_r={min_target_r:.3f}"
                            + f";target_shortfall={max(0.0, min_target_r - target_r_multiple):.3f}"
                            + f";edge_mult={effective_edge_multiple:.3f}"
                            + f";sweep_quality_ratio={reclaim_quality_ratio:.3f}"
                            + f";sweep_entry_distance={sweep_entry_distance_from_reclaim:.3f}"
                            + f";sweep_stop_to_target={stop_distance / max(1e-9, target_distance):.3f}"
                            + f";signal_id={entry_signal_id}",
                            equity_after=equity,
                        )
                    )
                    gate_counts["orders"] += 1
            else:
                peak_price = max(peak_price, price)
                trough_price = min(trough_price, price)
                if price < entry_trigger_low:
                    close_below_trigger_low_seen = True
                ret = (price - entry_price) / entry_price
                delta = price - entry_price
                hold_bars = i - entry_idx
                break_even_price = entry_price * (1.0 + (2.0 * slippage) + (2.0 * fee_rate) + min_break_even_buffer)
                h1_closes = [float(x["close"]) for x in last_60]
                h1_highs = [float(x["high"]) for x in last_60]
                h1_lows = [float(x["low"]) for x in last_60]
                m5_closes = [float(x["close"]) for x in last_5]
                m5_e20 = ema(m5_closes, 20)
                h1_ema20 = ema(h1_closes, 20)[-1]
                h1_ema50 = ema(h1_closes, 50)[-1]
                h1_adx_series = adx(h1_highs, h1_lows, h1_closes, 14)
                h1_adx = h1_adx_series[-1]
                h1_adx_prev = h1_adx_series[-2] if len(h1_adx_series) > 1 else h1_adx
                m5_rsi = rsi(m5_closes, 14)[-1]
                trend_continuation = (
                    entry_regime == "trend_long"
                    and h1_ema20 > h1_ema50
                    and h1_adx >= strong_trend_adx
                    and m5_rsi >= strong_momentum_rsi
                )
                weak_trend = (h1_adx < max(15.0, strong_trend_adx - 3.0) and h1_adx < h1_adx_prev) or (h1_ema20 <= h1_ema50)
                unrealized_r = delta / max(1e-9, initial_risk_per_unit)
                # Breakeven protection after modest favorable move.
                if entry_regime == "trend_long" and delta >= (0.8 * entry_atr):
                    stop_price = max(stop_price, break_even_price)
                decision_live = self.strategy.evaluate(
                    market=market,
                    context={
                        "candles_1": last_1,
                        "candles_5": last_5,
                        "candles_15": last_15,
                        "candles_60": last_60,
                        "candles_240": last_240,
                        "trade_buy_ratio": trade_buy_ratio,
                        "orderbook_imbalance": 0.0,
                        "spread_pct": spread_pct,
                        "avg_notional_5m": avg_notional_5m,
                    },
                    regime=regime,
                )
                manager_validation_window = 3 if entry_setup_type == "sweep_reclaim" else 2
                manager_max_hold = 36 if entry_regime == "trend_long" else 24
                manager_decision = evaluate_trade_manager_state(
                    hold_bars=hold_bars,
                    validation_window=manager_validation_window,
                    max_hold_bars=manager_max_hold,
                    price=price,
                    reclaim_anchor=entry_micro_base_mid if entry_micro_base_mid > 0 else entry_price,
                    invalidation_price=initial_stop_price,
                    unrealized_r=unrealized_r,
                    tp1_hit=tp1_hit,
                    validated=entry_validation_passed,
                )
                if manager_decision.validated:
                    entry_validation_passed = True
                trade_manager_rows.append(
                    {
                        "timestamp": ts,
                        "market": market,
                        "setup_type": entry_setup_type,
                        "regime": entry_regime,
                        "liquidity_class": entry_liquidity_class,
                        "state": manager_decision.state,
                        "action": manager_decision.action,
                        "reason": manager_decision.reason,
                        "hold_bars": hold_bars,
                        "unrealized_r": unrealized_r,
                        "validation_pass": int(entry_validation_passed),
                        "tp1_hit": int(tp1_hit),
                    }
                )
                manager_forced_exit = False
                manager_forced_reason = ""
                if (
                    manager_decision.action == "reduce"
                    and (not entry_validation_partial_done)
                    and (not tp1_hit)
                    and qty > 0
                ):
                    part_qty = qty * 0.50
                    if part_qty > 0:
                        exit_price = price * (1 - slippage)
                        gross = (exit_price - entry_price) * part_qty
                        fee = (entry_price * part_qty + exit_price * part_qty) * fee_rate
                        pnl = gross - fee
                        partial_realized_pnl += pnl
                        equity += pnl
                        pnl_list.append(pnl)
                        estimated_cost_total += fee + (price * slippage * part_qty)
                        qty -= part_qty
                        entry_validation_partial_done = True
                        events.append(
                            TradeEvent(
                                ts=ts,
                                event="SELL_PARTIAL",
                                price=exit_price,
                                qty=part_qty,
                                score=0,
                                reasons="thesis_not_confirmed",
                                equity_after=equity,
                            )
                        )
                if manager_decision.action == "exit_all":
                    manager_forced_exit = True
                    manager_forced_reason = manager_decision.reason

                # Second entry: only once, and condition differs by regime.
                # trend_long: add on confirmation strength (avoid blind averaging down)
                # range_rebound: add on additional oversold dip before mean reversion
                trend_add_ok = (
                    (not manager_forced_exit)
                    and (not entry_validation_partial_done)
                    and entry_regime == "trend_long"
                    and decision_live.should_enter
                    and decision_live.score >= 66
                    and price >= entry_price * 1.001
                    and m5_closes[-1] > m5_closes[-2]
                )
                range_add_ok = (
                    (not manager_forced_exit)
                    and (not entry_validation_partial_done)
                    and entry_regime == "range_rebound"
                    and decision_live.should_enter
                    and price >= entry_price * 0.999
                )
                if (
                    not second_entry_done
                    and entry_legs == 1
                    and (trend_add_ok or range_add_ok)
                ):
                    budget2 = equity * max(0.0, min(1.0, entry_splits[1]))
                    add_qty = OrderManager.calc_quantity(budget2, price, fee_rate=fee_rate, slippage_buffer=slippage)
                    if add_qty > 0:
                        add_qty *= 0.35
                        add_price = price * (1 + slippage)
                        total_cost = (entry_price * qty) + (add_price * add_qty)
                        qty = qty + add_qty
                        entry_price = total_cost / qty
                        second_entry_done = True
                        entry_legs = 2
                        events.append(
                            TradeEvent(
                                ts=ts,
                                event="BUY_ADD",
                                price=add_price,
                                qty=add_qty,
                                score=decision_live.score,
                                reasons="second_entry_50pct",
                                equity_after=equity,
                            )
                        )
                        gate_counts["orders"] += 1

                # stage-3 confirmation add
                third_add_ok = (
                    (not manager_forced_exit)
                    and (not entry_validation_partial_done)
                    and entry_legs == 2
                    and decision_live.should_enter
                    and m5_closes[-1] > m5_closes[-2]
                    and price >= entry_price * 1.0005
                )
                if third_add_ok:
                    budget3 = equity * max(0.0, min(1.0, entry_splits[1]))
                    add3_qty = OrderManager.calc_quantity(budget3, price, fee_rate=fee_rate, slippage_buffer=slippage)
                    if add3_qty > 0:
                        add3_qty *= 0.35
                        add3_price = price * (1 + slippage)
                        total_cost = (entry_price * qty) + (add3_price * add3_qty)
                        qty = qty + add3_qty
                        entry_price = total_cost / qty
                        entry_legs = 3
                        events.append(
                            TradeEvent(
                                ts=ts,
                                event="BUY_ADD",
                                price=add3_price,
                                qty=add3_qty,
                                score=decision_live.score,
                                reasons="third_entry_confirm",
                                equity_after=equity,
                            )
                        )
                        gate_counts["orders"] += 1

                should_exit = False
                reason = ""
                exit_qty = qty
                if manager_forced_exit:
                    should_exit = True
                    reason = manager_forced_reason
                if entry_setup_type == "sweep_reclaim":
                    last_15_high = [float(x["high"]) for x in last_15]
                    first_res_15 = max(last_15_high[-20:-5]) if len(last_15_high) >= 25 else max(last_15_high[-5:])
                    first_liquidity = max(float(x["high"]) for x in last_5[-25:-5])
                    bearish_m5_reversal = (
                        float(last_5[-1]["close"]) < float(last_5[-1]["open"])
                        and float(last_5[-1]["close"]) < float(last_5[-2]["low"])
                    )
                    is_l3 = entry_liquidity_class == "L3"
                    is_l3_cautious_sweep = is_l3 and entry_regime == "cautious"
                    exp = str(l3_cautious_sweep_exit_experiment or "baseline").upper()
                    tp1_r_threshold = 0.85 if is_l3 else 1.0
                    tp1_take_ratio = 0.82 if is_l3 else 0.58
                    tp2_atr_multiple = 1.9 if is_l3 else 3.0
                    max_hold_bars = 22 if is_l3 else 36
                    fail_fast_bars = 4 if is_l3 else 8
                    fail_fast_r = 0.18 if is_l3 else 0.22
                    dynamic_stop_enable_r = 0.80 if is_l3 else 1.0
                    decay_partial_bars: int | None = None
                    decay_partial_mfe_r = 0.10
                    decay_partial_ratio = 0.50
                    decay_full_bars: int | None = None
                    decay_full_mfe_r = 0.15
                    decay_full_exit_mode = "full"  # full | tighten
                    post_tp1_max_hold_bars: int | None = None
                    if is_l3_cautious_sweep and exp in {"B1", "B2", "B3"}:
                        # B-family experiments: L3+cautious+sweep_reclaim only.
                        tp1_r_threshold = 0.20
                        tp1_take_ratio = 0.80 if exp == "B3" else 0.75
                        dynamic_stop_enable_r = 0.35
                        # Keep runner small and reduce hold.
                        max_hold_bars = 16
                        decay_partial_bars = 2
                        decay_partial_mfe_r = 0.10
                        decay_full_bars = 3
                        decay_full_mfe_r = 0.15
                        decay_full_exit_mode = "tighten"
                        post_tp1_max_hold_bars = 3
                    dynamic_stop_enabled = tp1_hit or unrealized_r >= dynamic_stop_enable_r
                    tp1_exit_price = price * (1 - slippage)
                    tp1_net_r_now = (
                        (tp1_exit_price - entry_price) - ((entry_price + tp1_exit_price) * fee_rate)
                    ) / max(1e-9, initial_risk_per_unit)

                    if dynamic_stop_enabled and m5_closes[-1] > m5_e20[-1]:
                        pullback_buffer = 0.15 if is_l3 else 0.20
                        stop_price = max(stop_price, m5_e20[-1] - (pullback_buffer * entry_atr))
                    if tp1_hit:
                        # L3: lock gains aggressively after TP1.
                        if is_l3_cautious_sweep and exp in {"B1", "B2", "B3"}:
                            if exp == "B2":
                                # BE - 0.05R buffer for B2.
                                stop_price = max(stop_price, entry_price - (0.05 * initial_risk_per_unit))
                            else:
                                stop_price = max(stop_price, break_even_price)
                        else:
                            be_lift = 0.03 * entry_atr if is_l3 else 0.0
                            stop_price = max(stop_price, break_even_price + be_lift)

                    if price <= initial_stop_price:
                        should_exit = True
                        reason = "sweep_hard_stop"
                    elif dynamic_stop_enabled and m5_closes[-1] <= stop_price:
                        should_exit = True
                        reason = "sweep_dynamic_stop"
                    elif (
                        is_l3_cautious_sweep
                        and exp in {"B1", "B2", "B3"}
                        and (not tp1_hit)
                        and (not l3_decay_partial_done)
                        and (decay_partial_bars is not None)
                        and hold_bars >= decay_partial_bars
                        and unrealized_r < decay_partial_mfe_r
                    ):
                        part_qty = qty * decay_partial_ratio
                        if part_qty > 0:
                            exit_price = price * (1 - slippage)
                            gross = (exit_price - entry_price) * part_qty
                            fee = (entry_price * part_qty + exit_price * part_qty) * fee_rate
                            pnl = gross - fee
                            partial_realized_pnl += pnl
                            equity += pnl
                            pnl_list.append(pnl)
                            estimated_cost_total += fee + (price * slippage * part_qty)
                            qty -= part_qty
                            l3_decay_partial_done = True
                            l3_cautious_sweep_decay_partial_count += 1
                            events.append(
                                TradeEvent(
                                    ts=ts,
                                    event="SELL_PARTIAL",
                                    price=exit_price,
                                    qty=part_qty,
                                    score=0,
                                    reasons=f"L3_decay_{decay_partial_bars}bars",
                                    equity_after=equity,
                                )
                            )
                        if qty <= 0:
                            should_exit = True
                            reason = f"L3_decay_full_{decay_partial_bars}bars"
                    elif (
                        is_l3_cautious_sweep
                        and exp in {"B1", "B2", "B3"}
                        and (not tp1_hit)
                        and (decay_full_bars is not None)
                        and hold_bars >= decay_full_bars
                        and unrealized_r < decay_full_mfe_r
                    ):
                        if decay_full_exit_mode == "tighten":
                            stop_price = max(stop_price, entry_price - (0.10 * entry_atr))
                            reason = "L3_decay_tighten_3bars"
                        else:
                            should_exit = True
                            reason = f"L3_decay_full_{decay_full_bars}bars"
                    elif (
                        is_l3_cautious_sweep
                        and exp in {"B1", "B2", "B3"}
                        and tp1_hit
                        and (post_tp1_max_hold_bars is not None)
                        and (tp1_hit_bar_idx >= 0)
                        and ((hold_bars - tp1_hit_bar_idx) >= post_tp1_max_hold_bars)
                    ):
                        should_exit = True
                        reason = "L3_post_tp1_time_exit"
                    elif (not took_partial) and (
                        tp1_net_r_now >= tp1_r_threshold
                        or (price >= first_liquidity and tp1_net_r_now >= (0.45 if is_l3 else 0.50))
                        or (price >= first_res_15 and tp1_net_r_now >= (0.45 if is_l3 else 0.50))
                    ):
                        part_qty = qty * tp1_take_ratio
                        exit_price = price * (1 - slippage)
                        gross = (exit_price - entry_price) * part_qty
                        fee = (entry_price * part_qty + exit_price * part_qty) * fee_rate
                        pnl = gross - fee
                        partial_realized_pnl += pnl
                        equity += pnl
                        pnl_list.append(pnl)
                        estimated_cost_total += fee + (price * slippage * part_qty)
                        qty -= part_qty
                        took_partial = True
                        first_tp_hit_count += 1
                        tp1_hit = True
                        tp1_hit_bar_idx = hold_bars
                        tp1_r_values.append(((exit_price - entry_price) - ((entry_price + exit_price) * fee_rate)) / max(1e-9, initial_risk_per_unit))
                        if is_l3_cautious_sweep and exp in {"B1", "B2", "B3"}:
                            if exp == "B2":
                                stop_price = max(stop_price, entry_price - (0.05 * initial_risk_per_unit))
                            else:
                                stop_price = max(stop_price, break_even_price)
                        else:
                            be_lift = 0.03 * entry_atr if is_l3 else 0.0
                            stop_price = max(stop_price, break_even_price + be_lift)
                        events.append(
                            TradeEvent(
                                ts=ts,
                                event="SELL_PARTIAL",
                                price=exit_price,
                                qty=part_qty,
                                score=0,
                                reasons="sweep_tp1_adaptive",
                                equity_after=equity,
                            )
                        )
                    elif delta >= (tp2_atr_multiple * entry_atr):
                        should_exit = True
                        reason = "sweep_tp2_adaptive"
                    elif hold_bars >= max_hold_bars and (unrealized_r < (0.35 if is_l3 else 0.45) or weak_trend):
                        should_exit = True
                        reason = "sweep_time_cut_adaptive"
                    elif hold_bars >= fail_fast_bars and unrealized_r < fail_fast_r:
                        should_exit = True
                        reason = "sweep_fail_fast_adaptive"
                    elif m5_closes[-1] < entry_micro_base_mid:
                        should_exit = True
                        reason = "sweep_structure_exit"
                    elif weak_trend or bearish_m5_reversal:
                        should_exit = True
                        reason = "sweep_structure_exit"
                    elif (not is_l3) and (peak_price - price) >= (trail_tight_atr_mult * entry_atr) and price >= break_even_price and delta >= (1.0 * entry_atr):
                        should_exit = True
                        reason = "sweep_trailing_after_profit"
                elif entry_setup_type == "shallow_hold":
                    tp1_exit_price = price * (1 - slippage)
                    tp1_net_r_now = (
                        (tp1_exit_price - entry_price) - ((entry_price + tp1_exit_price) * fee_rate)
                    ) / max(1e-9, initial_risk_per_unit)
                    if price <= initial_stop_price:
                        should_exit = True
                        reason = "shallow_hold_hard_stop"
                    elif m5_closes[-1] < entry_micro_base_mid:
                        should_exit = True
                        reason = "shallow_hold_base_mid_break"
                    elif (not took_partial) and tp1_net_r_now >= 0.60:
                        part_qty = qty * 0.78
                        exit_price = price * (1 - slippage)
                        gross = (exit_price - entry_price) * part_qty
                        fee = (entry_price * part_qty + exit_price * part_qty) * fee_rate
                        pnl = gross - fee
                        partial_realized_pnl += pnl
                        equity += pnl
                        pnl_list.append(pnl)
                        estimated_cost_total += fee + (price * slippage * part_qty)
                        qty -= part_qty
                        took_partial = True
                        first_tp_hit_count += 1
                        tp1_hit = True
                        tp1_r_values.append(((exit_price - entry_price) - ((entry_price + exit_price) * fee_rate)) / max(1e-9, initial_risk_per_unit))
                        stop_price = max(stop_price, break_even_price)
                        events.append(
                            TradeEvent(
                                ts=ts,
                                event="SELL_PARTIAL",
                                price=exit_price,
                                qty=part_qty,
                                score=0,
                                reasons="shallow_hold_tp1",
                                equity_after=equity,
                            )
                        )
                    elif hold_bars >= 20:
                        should_exit = True
                        reason = "shallow_hold_time_cap"
                    elif hold_bars >= 10 and unrealized_r < 0.20:
                        should_exit = True
                        reason = "shallow_hold_fail_fast"
                elif entry_regime == "trend_long":
                    last_15_high = [float(x["high"]) for x in last_15]
                    first_res_15 = max(last_15_high[-20:-5]) if len(last_15_high) >= 25 else max(last_15_high[-5:])
                    first_liquidity = max(float(x["high"]) for x in last_5[-25:-5])
                    bearish_m5_reversal = (
                        float(last_5[-1]["close"]) < float(last_5[-1]["open"])
                        and float(last_5[-1]["close"]) < float(last_5[-2]["low"])
                    )
                    # Dynamic stop only after TP1 or >=1R is achieved; before that use hard stop only.
                    dynamic_stop_enabled = tp1_hit or unrealized_r >= 1.0
                    tp1_exit_price = price * (1 - slippage)
                    tp1_net_r_now = (
                        (tp1_exit_price - entry_price) - ((entry_price + tp1_exit_price) * fee_rate)
                    ) / max(1e-9, initial_risk_per_unit)
                    if dynamic_stop_enabled and m5_closes[-1] > m5_e20[-1]:
                        stop_price = max(stop_price, m5_e20[-1] - 0.2 * entry_atr)
                    if price <= initial_stop_price:
                        should_exit = True
                        reason = "trend_hard_stop"
                    elif dynamic_stop_enabled and m5_closes[-1] <= stop_price:
                        should_exit = True
                        reason = "trend_dynamic_stop"
                    elif (not took_partial) and (
                        tp1_net_r_now >= 1.0 or (price >= first_liquidity and tp1_net_r_now >= 0.5) or (price >= first_res_15 and tp1_net_r_now >= 0.5)
                    ):
                        part_qty = qty * 0.65
                        exit_price = price * (1 - slippage)
                        gross = (exit_price - entry_price) * part_qty
                        fee = (entry_price * part_qty + exit_price * part_qty) * fee_rate
                        pnl = gross - fee
                        partial_realized_pnl += pnl
                        equity += pnl
                        pnl_list.append(pnl)
                        estimated_cost_total += fee + (price * slippage * part_qty)
                        qty -= part_qty
                        took_partial = True
                        first_tp_hit_count += 1
                        tp1_hit = True
                        tp1_r_values.append(((exit_price - entry_price) - ((entry_price + exit_price) * fee_rate)) / max(1e-9, initial_risk_per_unit))
                        stop_price = max(stop_price, break_even_price)
                        events.append(
                            TradeEvent(
                                ts=ts,
                                event="SELL_PARTIAL",
                                price=exit_price,
                                qty=part_qty,
                                score=0,
                                reasons="trend_tp1_hybrid",
                                equity_after=equity,
                            )
                        )
                    elif delta >= (3.5 * entry_atr):
                        should_exit = True
                        reason = "trend_tp2_hybrid"
                    elif weak_trend or bearish_m5_reversal:
                        should_exit = True
                        reason = "trend_structure_exit"
                    elif (peak_price - price) >= (
                        (trail_loose_atr_mult if trend_continuation else trail_tight_atr_mult) * entry_atr
                    ) and price >= break_even_price and delta >= (1.2 * entry_atr):
                        should_exit = True
                        reason = "trend_trailing_after_profit"
                    elif hold_bars >= 30 and weak_trend and price < h1_ema20:
                        should_exit = True
                        reason = "trend_time_cut_weak_trend"
                else:
                    if delta <= -(1.0 * entry_atr):
                        should_exit = True
                        reason = "range_sl_1atr"
                    elif (not took_partial) and unrealized_r >= 0.8 and price > entry_price:
                        part_qty = qty * 0.70
                        exit_price = price * (1 - slippage)
                        gross = (exit_price - entry_price) * part_qty
                        fee = (entry_price * part_qty + exit_price * part_qty) * fee_rate
                        pnl = gross - fee
                        partial_realized_pnl += pnl
                        equity += pnl
                        pnl_list.append(pnl)
                        estimated_cost_total += fee + (price * slippage * part_qty)
                        qty -= part_qty
                        took_partial = True
                        first_tp_hit_count += 1
                        tp1_hit = True
                        tp1_r_values.append(((exit_price - entry_price) - ((entry_price + exit_price) * fee_rate)) / max(1e-9, initial_risk_per_unit))
                        stop_price = max(stop_price, break_even_price)
                        events.append(
                            TradeEvent(
                                ts=ts,
                                event="SELL_PARTIAL",
                                price=exit_price,
                                qty=part_qty,
                                score=0,
                                reasons="range_tp1_hybrid",
                                equity_after=equity,
                            )
                        )
                    elif delta >= (1.8 * entry_atr):
                        should_exit = True
                        reason = "range_tp_1p8atr"
                    elif hold_bars >= 20 and (price <= (entry_price - (0.2 * entry_atr)) or m5_closes[-1] < m5_e20[-1]):
                        should_exit = True
                        reason = "range_time_cut_weak_rebound"

                # Shallow setup fail fast if early follow-through is weak.
                if (not should_exit) and entry_setup_type == "shallow_hold":
                    if hold_bars >= 20 and unrealized_r < 0.25:
                        should_exit = True
                        reason = "b_time_exit_slow"
                    elif hold_bars >= 10 and m5_closes[-1] < entry_micro_base_low:
                        should_exit = True
                        reason = "b_micro_base_break"

                if should_exit and exit_qty > 0:
                    exit_price = price * (1 - slippage)
                    gross_pnl = (exit_price - entry_price) * exit_qty
                    fee = (entry_price * exit_qty + exit_price * exit_qty) * fee_rate
                    pnl = gross_pnl - fee
                    equity += pnl
                    pnl_list.append(pnl)
                    estimated_cost_total += fee + (price * slippage * exit_qty)
                    exit_reason_counts[reason] += 1
                    trade_roundtrip_pnl = equity - roundtrip_start_equity
                    roundtrip_pnl.append(trade_roundtrip_pnl)
                    is_stop_reason = reason in {
                        "trend_dynamic_stop",
                        "trend_hard_stop",
                        "range_sl_1atr",
                        "sweep_dynamic_stop",
                        "sweep_hard_stop",
                    }
                    is_time_cut_reason = reason in {
                        "trend_time_cut_weak_trend",
                        "range_time_cut_weak_rebound",
                        "b_time_exit_slow",
                        "shallow_hold_time_cap",
                        "sweep_time_cut_adaptive",
                    }
                    is_structure_reason = reason in {
                        "trend_structure_exit",
                        "b_micro_base_break",
                        "shallow_hold_base_mid_break",
                        "sweep_structure_exit",
                    }
                    is_fail_fast_reason = reason in {
                        "b_time_exit_slow",
                        "b_micro_base_break",
                        "shallow_hold_time_cap",
                        "shallow_hold_base_mid_break",
                        "shallow_hold_fail_fast",
                        "sweep_fail_fast_adaptive",
                    }
                    is_tp2_reason = reason in {"trend_tp2_hybrid", "range_tp_1p8atr", "sweep_tp2_adaptive"}
                    mae_after_entry_values.append(max(0.0, (entry_price - trough_price) / max(entry_price, 1e-9)))
                    if is_stop_reason:
                        mfe_before_stop_values.append(max(0.0, (peak_price - entry_price) / max(entry_price, 1e-9)))
                        stop_r_values.append((exit_price - entry_price) / max(1e-9, initial_risk_per_unit))
                    if entry_type == "B":
                        entry_type_b_mfe_values.append(max(0.0, (peak_price - entry_price) / max(entry_price, 1e-9)))
                        entry_type_b_mae_values.append(max(0.0, (entry_price - trough_price) / max(entry_price, 1e-9)))
                    if reason == "trend_dynamic_stop":
                        if stop_price >= entry_price:
                            dynamic_stop_count += 1
                        else:
                            hard_stop_count += 1
                        max_r_before_stop = (peak_price - entry_price) / max(1e-9, initial_risk_per_unit)
                        if max_r_before_stop < 1.0:
                            dynamic_stop_before_1r_count += 1
                    elif reason == "trend_hard_stop":
                        hard_stop_count += 1
                    elif reason == "range_sl_1atr":
                        hard_stop_count += 1
                    elif reason == "sweep_hard_stop":
                        hard_stop_count += 1
                    elif reason == "sweep_dynamic_stop":
                        dynamic_stop_count += 1
                    if is_time_cut_reason:
                        time_exit_count += 1
                    if is_time_cut_reason:
                        time_cut_count += 1
                    if reason == "L3_post_tp1_time_exit":
                        post_tp1_time_exit_count += 1
                    if is_structure_reason:
                        structure_exit_count += 1
                    if reason in {"trend_trailing_after_profit", "sweep_trailing_after_profit"}:
                        trailing_exit_count += 1
                    if (not took_partial) and reason in {"trend_dynamic_stop", "trend_hard_stop", "trend_tp2_hybrid", "trend_time_cut_weak_trend"}:
                        first_resistance_fail_count += 1
                    if tp1_hit and trade_roundtrip_pnl < 0:
                        tp1_hit_but_roundtrip_loss_count += 1
                    be_eps = max(100.0, roundtrip_start_equity * 0.0005)
                    if tp1_hit and abs(trade_roundtrip_pnl) <= be_eps:
                        tp1_hit_but_final_be_count += 1
                        be_stop_count += 1
                        if entry_setup_type == "sweep_reclaim":
                            sweep_tp1_then_be_count += 1
                    if tp1_hit and is_stop_reason:
                        stop_after_tp1_hit_count += 1
                    if tp1_hit:
                        tp1_after_exit_count += 1
                    else:
                        tp1_before_exit_count += 1
                    if entry_setup_type == "sweep_reclaim" and is_tp2_reason:
                        sweep_tp2_reached_count += 1
                        tp2_reached_by_liquidity_class[entry_liquidity_class] += 1
                    if close_below_trigger_low_seen:
                        close_below_trigger_low_count += 1
                    if reason in {
                        "trend_dynamic_stop",
                        "trend_hard_stop",
                        "trend_time_cut_weak_trend",
                        "range_sl_1atr",
                        "range_time_cut_weak_rebound",
                        "sweep_dynamic_stop",
                        "sweep_hard_stop",
                        "sweep_time_cut_adaptive",
                        "sweep_fail_fast_adaptive",
                    } and (i - entry_idx) <= 6:
                        if entry_archetype in {"pullback_continuation", "liquidity_sweep_reclaim"}:
                            reclaim_fail_after_entry_count += 1
                    pnl_by_archetype[entry_archetype] = pnl_by_archetype.get(entry_archetype, 0.0) + trade_roundtrip_pnl
                    pnl_by_regime[entry_regime] = pnl_by_regime.get(entry_regime, 0.0) + trade_roundtrip_pnl
                    pnl_by_setup_type[entry_setup_type] = pnl_by_setup_type.get(entry_setup_type, 0.0) + trade_roundtrip_pnl
                    pnl_by_liquidity_class[entry_liquidity_class] = pnl_by_liquidity_class.get(entry_liquidity_class, 0.0) + trade_roundtrip_pnl
                    mfe_by_setup_type.setdefault(entry_setup_type, []).append(
                        max(0.0, (peak_price - entry_price) / max(entry_price, 1e-9))
                    )
                    mae_by_setup_type.setdefault(entry_setup_type, []).append(
                        max(0.0, (entry_price - trough_price) / max(entry_price, 1e-9))
                    )
                    hold_bars_by_setup_type.setdefault(entry_setup_type, []).append(float(hold_bars))
                    hold_bars_by_liquidity_class.setdefault(entry_liquidity_class, []).append(float(hold_bars))
                    is_l3_cautious_sweep_trade = (
                        entry_setup_type == "sweep_reclaim"
                        and entry_liquidity_class == "L3"
                        and entry_regime == "cautious"
                    )
                    if is_l3_cautious_sweep_trade:
                        l3_cautious_sweep_trade_count += 1
                        l3_cautious_sweep_mfe_values.append(
                            max(0.0, (peak_price - entry_price) / max(entry_price, 1e-9))
                        )
                        l3_cautious_sweep_mae_values.append(
                            max(0.0, (entry_price - trough_price) / max(entry_price, 1e-9))
                        )
                        l3_cautious_sweep_hold_bars_values.append(float(hold_bars))
                    if tp1_hit:
                        tp1_hit_count_by_setup_type[entry_setup_type] += 1
                        tp1_hit_count_by_liquidity_class[entry_liquidity_class] += 1
                        runner_pnl = trade_roundtrip_pnl - partial_realized_pnl
                        runner_pnl_by_liquidity_class.setdefault(entry_liquidity_class, []).append(runner_pnl)
                        post_tp1_pnl_by_liquidity_class.setdefault(entry_liquidity_class, []).append(runner_pnl)
                        if is_l3_cautious_sweep_trade:
                            l3_cautious_sweep_tp1_hit_count += 1
                            l3_cautious_sweep_runner_pnl_values.append(runner_pnl)
                            l3_cautious_sweep_post_tp1_pnl_values.append(runner_pnl)
                        if abs(trade_roundtrip_pnl) <= be_eps:
                            tp1_then_be_by_liquidity_class[entry_liquidity_class] += 1
                            if is_l3_cautious_sweep_trade:
                                l3_cautious_sweep_tp1_then_be_count += 1
                    if is_fail_fast_reason:
                        fail_fast_count_by_setup_type[entry_setup_type] += 1
                        fail_fast_count_by_liquidity_class[entry_liquidity_class] += 1
                        if entry_setup_type == "sweep_reclaim":
                            sweep_fail_fast_count += 1
                        if is_l3_cautious_sweep_trade:
                            l3_cautious_sweep_fail_fast_count += 1
                    if is_l3_cautious_sweep_trade:
                        if reason.startswith("L3_decay_full_"):
                            l3_cautious_sweep_decay_full_count += 1
                        if is_structure_reason:
                            l3_cautious_sweep_structure_exit_count += 1
                        if is_time_cut_reason:
                            l3_cautious_sweep_time_cut_count += 1
                        if reason in {"trend_trailing_after_profit", "sweep_trailing_after_profit"}:
                            l3_cautious_sweep_trailing_exit_count += 1
                        if is_tp2_reason:
                            l3_cautious_sweep_tp2_reached_count += 1
                    if entry_setup_type == "sweep_reclaim" and current_sweep_candidate_id is not None:
                        for row in sweep_candidate_rows:
                            if int(row.get("candidate_id", -1)) == current_sweep_candidate_id and row.get("accepted") == "accepted":
                                row["realized_pnl"] = trade_roundtrip_pnl
                                row["mfe"] = max(0.0, (peak_price - entry_price) / max(entry_price, 1e-9))
                                row["mae"] = max(0.0, (entry_price - trough_price) / max(entry_price, 1e-9))
                                row["tp1_hit"] = bool(tp1_hit)
                                row["tp2_hit"] = bool(reason in {"trend_tp2_hybrid", "range_tp_1p8atr", "sweep_tp2_adaptive"})
                                row["fail_fast"] = bool(
                                    reason in {
                                        "b_time_exit_slow",
                                        "b_micro_base_break",
                                        "shallow_hold_time_cap",
                                        "shallow_hold_base_mid_break",
                                        "shallow_hold_fail_fast",
                                        "sweep_fail_fast_adaptive",
                                    }
                                )
                                break
                    trade_seq += 1
                    trade_path = candles_1m[entry_idx : i + 1]
                    actual_mfe_r = (peak_price - entry_price) / max(1e-9, initial_risk_per_unit)
                    actual_mae_r = (entry_price - trough_price) / max(1e-9, initial_risk_per_unit)
                    actual_hold_bars = i - entry_idx + 1
                    entry_atr_ratio = entry_atr / max(1e-9, entry_price)
                    vol_bucket = _volatility_bucket(entry_atr_ratio)
                    invalidation_price = min(entry_trigger_low, entry_micro_base_low if entry_micro_base_low > 0 else entry_trigger_low)
                    break_even_price_for_ghost = entry_price * (1.0 + (2.0 * slippage) + (2.0 * fee_rate) + min_break_even_buffer)
                    ghost_scenarios: list[dict[str, Any]] = [
                        {"name": "ghost_tp1_0p20R", "tp1_r": 0.20, "tp1_partial_ratio": 0.50},
                        {"name": "ghost_tp1_0p25R", "tp1_r": 0.25, "tp1_partial_ratio": 0.50},
                        {"name": "ghost_tp1_0p30R", "tp1_r": 0.30, "tp1_partial_ratio": 0.50},
                        {"name": "ghost_tp1_0p35R", "tp1_r": 0.35, "tp1_partial_ratio": 0.50},
                        {"name": "ghost_tp1_0p40R", "tp1_r": 0.40, "tp1_partial_ratio": 0.50},
                        {"name": "ghost_tp1_0p50R", "tp1_r": 0.50, "tp1_partial_ratio": 0.50},
                        {"name": "ghost_no_tp_full_hold", "tp1_r": None, "tp1_partial_ratio": 0.00},
                        {"name": "ghost_decay_partial", "tp1_r": 0.30, "tp1_partial_ratio": 0.50, "decay_bars": 2, "decay_partial_ratio": 0.50},
                        {"name": "ghost_tight_time_exit", "tp1_r": 0.30, "tp1_partial_ratio": 0.50, "tight_time_exit_bars": 3},
                        {"name": "ghost_decay_partial_2bars_50pct", "tp1_r": 0.30, "tp1_partial_ratio": 0.50, "decay_bars": 2, "decay_partial_ratio": 0.50},
                        {"name": "ghost_decay_partial_3bars_50pct", "tp1_r": 0.30, "tp1_partial_ratio": 0.50, "decay_bars": 3, "decay_partial_ratio": 0.50},
                    ]
                    if entry_liquidity_class == "L3":
                        ghost_scenarios.extend(
                            [
                                {"name": "ghost_L3_tp1_0p25R_80pct", "tp1_r": 0.25, "tp1_partial_ratio": 0.80, "max_hold_bars": 20},
                                {"name": "ghost_L3_tp1_0p30R_75pct", "tp1_r": 0.30, "tp1_partial_ratio": 0.75, "max_hold_bars": 20},
                                {"name": "ghost_L3_decay_2bars", "tp1_r": 0.25, "tp1_partial_ratio": 0.80, "decay_bars": 2, "decay_partial_ratio": 0.50, "max_hold_bars": 15},
                                {"name": "ghost_L3_decay_3bars", "tp1_r": 0.30, "tp1_partial_ratio": 0.75, "decay_bars": 3, "decay_partial_ratio": 0.50, "max_hold_bars": 15},
                            ]
                        )
                    for gs in ghost_scenarios:
                        sim = _simulate_ghost_scenario(
                            scenario=str(gs["name"]),
                            bars_1m=trade_path,
                            entry_price=entry_price,
                            entry_qty=exit_qty,
                            risk_per_unit=max(1e-9, initial_risk_per_unit),
                            actual_exit_price=exit_price,
                            actual_hold_bars=actual_hold_bars,
                            actual_reason=reason,
                            break_even_price=break_even_price_for_ghost,
                            invalidation_price=invalidation_price,
                            fee_rate=fee_rate,
                            tp1_r=gs.get("tp1_r"),
                            tp1_partial_ratio=float(gs.get("tp1_partial_ratio", 0.5)),
                            decay_bars=gs.get("decay_bars"),
                            decay_partial_ratio=float(gs.get("decay_partial_ratio", 0.5)),
                            tight_time_exit_bars=gs.get("tight_time_exit_bars"),
                            max_hold_bars=gs.get("max_hold_bars"),
                        )
                        ghost_rows.append(
                            {
                                "trade_id": f"{market}:{trade_seq}",
                                "timestamp": ts,
                                "market": market,
                                "liquidity_class": entry_liquidity_class,
                                "regime": entry_regime,
                                "setup_type": entry_setup_type,
                                "volatility_bucket": vol_bucket,
                                "actual_entry_price": entry_price,
                                "actual_exit_price": exit_price,
                                "actual_pnl": trade_roundtrip_pnl,
                                "actual_hold_bars": actual_hold_bars,
                                "actual_exit_reason": reason,
                                "actual_mfe_r": actual_mfe_r,
                                "actual_mae_r": actual_mae_r,
                                **sim,
                            }
                        )
                    if entry_type == "A":
                        entry_type_a_pnl += trade_roundtrip_pnl
                    elif entry_type == "B":
                        entry_type_b_pnl += trade_roundtrip_pnl
                    in_pos = False
                    qty = 0.0
                    entry_type = "none"
                    if entry_mode == "shallow_hold" and reason in {"trend_hard_stop", "trend_dynamic_stop", "trend_structure_exit", "range_sl_1atr", "range_time_cut_weak_rebound"}:
                        if entry_a2_zone_key:
                            a2_blocked_zones.add(entry_a2_zone_key)
                    entry_mode = "none"
                    entry_a2_zone_key = ""
                    entry_micro_base_low = 0.0
                    entry_micro_base_mid = 0.0
                    entry_setup_type = "none"
                    entry_liquidity_class = "L2"
                    partial_realized_pnl = 0.0
                    current_sweep_candidate_id = None
                    entry_volume_context_score = 1.0
                    entry_high_volume_reaction = 0.0
                    entry_setup_quality_bucket = "medium"
                    l3_decay_partial_done = False
                    tp1_hit_bar_idx = -1
                    entry_validation_passed = False
                    entry_validation_partial_done = False
                    last_exit_idx = i
                    events.append(
                        TradeEvent(
                            ts=ts,
                            event="SELL",
                            price=exit_price,
                            qty=exit_qty,
                            score=0,
                            reasons=f"{reason};ret={ret:.4f};signal_id={entry_signal_id}",
                            equity_after=equity,
                        )
                    )

            peak = max(peak, equity)
            dd = (peak - equity) / peak if peak > 0 else 0.0
            max_dd = max(max_dd, dd)

        wins = sum(1 for p in pnl_list if p > 0)
        losses = sum(1 for p in pnl_list if p <= 0)
        trades = wins + losses
        total = max(1, trades)
        win_rate = wins / total
        gross_profit = sum(p for p in pnl_list if p > 0)
        gross_loss = abs(sum(p for p in pnl_list if p < 0))
        profit_factor = (gross_profit / gross_loss) if gross_loss > 0 else 0.0
        avg = mean(pnl_list) if pnl_list else 0.0
        variance = mean([(p - avg) ** 2 for p in pnl_list]) if pnl_list else 0.0
        stdev = variance ** 0.5
        sharpe_like = (avg / stdev) if stdev > 0 else 0.0
        rt_wins = [p for p in roundtrip_pnl if p > 0]
        rt_losses = [p for p in roundtrip_pnl if p <= 0]
        roundtrip_win_rate = (len(rt_wins) / len(roundtrip_pnl)) if roundtrip_pnl else 0.0
        avg_win = mean(rt_wins) if rt_wins else 0.0
        avg_loss = mean(rt_losses) if rt_losses else 0.0
        expectancy = mean(roundtrip_pnl) if roundtrip_pnl else 0.0
        first_tp_hit_rate = (first_tp_hit_count / trade_count) if trade_count > 0 else 0.0
        mfe_before_stop = mean(mfe_before_stop_values) if mfe_before_stop_values else 0.0
        mae_after_entry = mean(mae_after_entry_values) if mae_after_entry_values else 0.0
        avg_r_at_tp1 = mean(tp1_r_values) if tp1_r_values else 0.0
        avg_r_at_stop = mean(stop_r_values) if stop_r_values else 0.0
        zone_distance_at_entry_avg = mean(zone_distance_at_entry_values) if zone_distance_at_entry_values else 0.0
        entry_type_b_avg_zone_distance = mean(entry_type_b_zone_dist_values) if entry_type_b_zone_dist_values else 0.0
        entry_type_b_avg_mfe = mean(entry_type_b_mfe_values) if entry_type_b_mfe_values else 0.0
        entry_type_b_avg_mae = mean(entry_type_b_mae_values) if entry_type_b_mae_values else 0.0
        b_target_required_r_avg = (b_target_required_r_sum / b_target_reject_count) if b_target_reject_count > 0 else 0.0
        b_target_actual_r_avg = (b_target_actual_r_sum / b_target_reject_count) if b_target_reject_count > 0 else 0.0
        b_target_shortfall_avg = (b_target_shortfall_sum / b_target_reject_count) if b_target_reject_count > 0 else 0.0
        avg_mfe_by_setup_type = {
            k: (mean(v) if v else 0.0)
            for k, v in mfe_by_setup_type.items()
        }
        avg_mae_by_setup_type = {
            k: (mean(v) if v else 0.0)
            for k, v in mae_by_setup_type.items()
        }
        avg_hold_bars_by_setup_type = {
            k: (mean(v) if v else 0.0)
            for k, v in hold_bars_by_setup_type.items()
        }
        tp1_hit_rate_by_setup_type = {
            k: (tp1_hit_count_by_setup_type.get(k, 0) / max(1, trade_count_by_setup_type.get(k, 0)))
            for k in trade_count_by_setup_type.keys()
        }
        tp1_hit_rate_by_liquidity_class = {
            k: (tp1_hit_count_by_liquidity_class.get(k, 0) / max(1, trade_count_by_liquidity_class.get(k, 0)))
            for k in trade_count_by_liquidity_class.keys()
        }
        avg_hold_bars_by_liquidity_class = {
            k: (mean(v) if v else 0.0)
            for k, v in hold_bars_by_liquidity_class.items()
        }
        avg_runner_pnl_by_liquidity_class = {
            k: (mean(v) if v else 0.0)
            for k, v in runner_pnl_by_liquidity_class.items()
        }
        avg_post_tp1_pnl_by_liquidity_class = {
            k: (mean(v) if v else 0.0)
            for k, v in post_tp1_pnl_by_liquidity_class.items()
        }
        volume_context_score_stats = {
            "mean": mean(volume_context_score_values) if volume_context_score_values else 0.0,
            "min": min(volume_context_score_values) if volume_context_score_values else 0.0,
            "max": max(volume_context_score_values) if volume_context_score_values else 0.0,
        }
        high_volume_area_reaction_stats = {
            "mean": mean(high_volume_area_reaction_values) if high_volume_area_reaction_values else 0.0,
            "min": min(high_volume_area_reaction_values) if high_volume_area_reaction_values else 0.0,
            "max": max(high_volume_area_reaction_values) if high_volume_area_reaction_values else 0.0,
        }
        sweep_depth_vs_reclaim_strength = {
            "sweep_depth_avg": mean(sweep_depth_values) if sweep_depth_values else 0.0,
            "reclaim_strength_avg": mean(sweep_reclaim_strength_values) if sweep_reclaim_strength_values else 0.0,
            "strength_minus_depth_avg": (
                (mean(sweep_reclaim_strength_values) - mean(sweep_depth_values))
                if (sweep_reclaim_strength_values and sweep_depth_values)
                else 0.0
            ),
        }

        exit_counts = dict(exit_reason_counts)
        for k, v in gate_counts.items():
            exit_counts[f"gate_{k}"] = int(v)
        for k, v in context_filter_stats.items():
            exit_counts[f"context_{k}"] = int(v)
        for k, v in context_state_stats.items():
            exit_counts[f"context_state_{k}"] = int(v)
        l3_cautious_sweep_metrics = {
            "trade_count": float(l3_cautious_sweep_trade_count),
            "tp1_hit_rate": (
                l3_cautious_sweep_tp1_hit_count / max(1, l3_cautious_sweep_trade_count)
            ),
            "avg_MFE": mean(l3_cautious_sweep_mfe_values) if l3_cautious_sweep_mfe_values else 0.0,
            "avg_MAE": mean(l3_cautious_sweep_mae_values) if l3_cautious_sweep_mae_values else 0.0,
            "avg_hold_bars": (
                mean(l3_cautious_sweep_hold_bars_values) if l3_cautious_sweep_hold_bars_values else 0.0
            ),
            "decay_partial_count": float(l3_cautious_sweep_decay_partial_count),
            "decay_full_count": float(l3_cautious_sweep_decay_full_count),
            "tp1_then_be_count": float(l3_cautious_sweep_tp1_then_be_count),
            "tp2_reached_count": float(l3_cautious_sweep_tp2_reached_count),
            "fail_fast_count": float(l3_cautious_sweep_fail_fast_count),
            "structure_exit_count": float(l3_cautious_sweep_structure_exit_count),
            "time_cut_count": float(l3_cautious_sweep_time_cut_count),
            "trailing_exit_count": float(l3_cautious_sweep_trailing_exit_count),
            "avg_post_tp1_pnl": (
                mean(l3_cautious_sweep_post_tp1_pnl_values) if l3_cautious_sweep_post_tp1_pnl_values else 0.0
            ),
            "avg_runner_pnl": (
                mean(l3_cautious_sweep_runner_pnl_values) if l3_cautious_sweep_runner_pnl_values else 0.0
            ),
        }

        result = ReplayResult(
            market=market,
            period_days=max(1, len(candles_1m) // (24 * 60)),
            bars_1m=len(candles_1m),
            effective_warmup_days=effective_warmup_days,
            context_required_days=context_required_days,
            context_auto_extended=context_auto_extended,
            trades=trades,
            win_rate=win_rate,
            profit_factor=profit_factor,
            mdd=max_dd,
            sharpe_like=sharpe_like,
            total_return_pct=(equity - start_equity) / start_equity,
            roundtrip_win_rate=roundtrip_win_rate,
            avg_win=avg_win,
            avg_loss=avg_loss,
            expectancy=expectancy,
            cost_impact_estimate=estimated_cost_total,
            exit_reason_counts=exit_counts,
            setup_count=setup_count,
            trigger_count=trigger_count,
            first_resistance_fail_count=first_resistance_fail_count,
            same_zone_reentry_count=same_zone_reentry_count,
            dynamic_stop_count=dynamic_stop_count,
            hard_stop_count=hard_stop_count,
            time_exit_count=time_exit_count,
            first_tp_hit_rate=first_tp_hit_rate,
            mfe_before_stop=mfe_before_stop,
            mae_after_entry=mae_after_entry,
            tp1_hit_but_roundtrip_loss_count=tp1_hit_but_roundtrip_loss_count,
            tp1_hit_but_final_be_count=tp1_hit_but_final_be_count,
            avg_R_at_tp1=avg_r_at_tp1,
            avg_R_at_stop=avg_r_at_stop,
            dynamic_stop_before_1R_count=dynamic_stop_before_1r_count,
            reclaim_fail_after_entry_count=reclaim_fail_after_entry_count,
            entry_after_chase_count=entry_after_chase_count,
            close_below_trigger_low_count=close_below_trigger_low_count,
            pnl_by_archetype=pnl_by_archetype,
            pnl_by_regime=pnl_by_regime,
            entry_type_a_count=entry_type_a_count,
            entry_type_b_count=entry_type_b_count,
            entry_type_a1_count=entry_type_a1_count,
            entry_type_a2_count=entry_type_a2_count,
            entry_type_a_pnl=entry_type_a_pnl,
            entry_type_b_pnl=entry_type_b_pnl,
            retest_timeout_count=retest_timeout_count,
            zone_distance_at_entry_avg=zone_distance_at_entry_avg,
            late_entry_rejected_count=late_entry_rejected_count,
            continuation_allowed_count=continuation_allowed_count,
            regime_count=dict(regime_counts),
            retest_confirmed_count=retest_confirmed_count,
            continuation_near_zone_count=continuation_near_zone_count,
            rejected_by_zone_distance_count=rejected_by_zone_distance_count,
            rejected_by_first_target_distance_count=rejected_by_first_target_distance_count,
            rejected_by_1m_hl_missing_count=rejected_by_1m_hl_missing_count,
            rejected_by_pullback_off_count=rejected_by_pullback_off_count,
            rejected_by_1m_hl_missing_A=rejected_by_1m_hl_missing_a,
            rejected_by_1m_hl_missing_B=rejected_by_1m_hl_missing_b,
            rejected_by_chase_A=rejected_by_chase_a,
            rejected_by_chase_B=rejected_by_chase_b,
            entry_type_B_avg_zone_distance=entry_type_b_avg_zone_distance,
            entry_type_B_avg_MFE=entry_type_b_avg_mfe,
            entry_type_B_avg_MAE=entry_type_b_avg_mae,
            rejected_by_edge_A=rejected_by_edge_a,
            rejected_by_edge_B=rejected_by_edge_b,
            rejected_by_target_A=rejected_by_target_a,
            rejected_by_target_B=rejected_by_target_b,
            b_target_reject_count=b_target_reject_count,
            b_target_required_r_avg=b_target_required_r_avg,
            b_target_actual_r_avg=b_target_actual_r_avg,
            b_target_shortfall_avg=b_target_shortfall_avg,
            b_target_shortfall_small_count=b_target_shortfall_small_count,
            b_target_shortfall_medium_count=b_target_shortfall_medium_count,
            b_target_shortfall_large_count=b_target_shortfall_large_count,
            a2_hold_score_reject_count=a2_hold_score_reject_count,
            a2_pre_entry_stabilization_reject_count=a2_pre_entry_stabilization_reject_count,
            a2_chase_reject_count=a2_chase_reject_count,
            a2_same_zone_block_reject_count=a2_same_zone_block_reject_count,
            pnl_by_setup_type=pnl_by_setup_type,
            pnl_by_liquidity_class=pnl_by_liquidity_class,
            trade_count_by_setup_type=dict(trade_count_by_setup_type),
            rejected_by_target_by_setup_type=dict(rejected_by_target_by_setup_type),
            rejected_by_edge_by_setup_type=dict(rejected_by_edge_by_setup_type),
            rejected_by_chase_by_setup_type=dict(rejected_by_chase_by_setup_type),
            avg_MFE_by_setup_type=avg_mfe_by_setup_type,
            avg_MAE_by_setup_type=avg_mae_by_setup_type,
            avg_hold_bars_by_setup_type=avg_hold_bars_by_setup_type,
            tp1_hit_rate_by_setup_type=tp1_hit_rate_by_setup_type,
            fail_fast_count_by_setup_type=dict(fail_fast_count_by_setup_type),
            volume_context_score_stats=volume_context_score_stats,
            high_volume_area_reaction_stats=high_volume_area_reaction_stats,
            setup_quality_distribution=dict(setup_quality_distribution),
            sweep_trigger_to_entry_delay_bars_avg=(
                mean(sweep_trigger_to_entry_delay_bars_values) if sweep_trigger_to_entry_delay_bars_values else 0.0
            ),
            sweep_depth_vs_reclaim_strength=sweep_depth_vs_reclaim_strength,
            sweep_entry_distance_from_reclaim_avg=(
                mean(sweep_entry_distance_from_reclaim_values) if sweep_entry_distance_from_reclaim_values else 0.0
            ),
            sweep_stop_distance_vs_first_target_avg=(
                mean(sweep_stop_distance_vs_first_target_values) if sweep_stop_distance_vs_first_target_values else 0.0
            ),
            sweep_fail_fast_count=sweep_fail_fast_count,
            sweep_tp1_then_be_count=sweep_tp1_then_be_count,
            sweep_tp2_reached_count=sweep_tp2_reached_count,
            tp1_hit_rate_by_liquidity_class=tp1_hit_rate_by_liquidity_class,
            tp1_then_be_by_liquidity_class=dict(tp1_then_be_by_liquidity_class),
            tp2_reached_by_liquidity_class=dict(tp2_reached_by_liquidity_class),
            fail_fast_count_by_liquidity_class=dict(fail_fast_count_by_liquidity_class),
            avg_hold_bars_by_liquidity_class=avg_hold_bars_by_liquidity_class,
            avg_runner_pnl_by_liquidity_class=avg_runner_pnl_by_liquidity_class,
            avg_post_tp1_pnl_by_liquidity_class=avg_post_tp1_pnl_by_liquidity_class,
            stop_after_tp1_hit_count=stop_after_tp1_hit_count,
            be_stop_count=be_stop_count,
            structure_exit_count=structure_exit_count,
            time_cut_count=time_cut_count,
            trailing_exit_count=trailing_exit_count,
            tp1_before_exit_count=tp1_before_exit_count,
            tp1_after_exit_count=tp1_after_exit_count,
            post_tp1_time_exit_count=post_tp1_time_exit_count,
            l3_cautious_sweep_experiment=str(l3_cautious_sweep_exit_experiment),
            l3_cautious_sweep_metrics=l3_cautious_sweep_metrics,
            shadow_candidate_count=len(shadow_candidate_rows),
        )
        self._save_report(
            output_dir,
            result,
            events,
            sweep_candidate_rows,
            ghost_rows,
            market_context_rows=market_context_rows,
            symbol_context_rows=symbol_context_rows,
            trade_plan_rows=trade_plan_rows,
            trade_manager_rows=trade_manager_rows,
            shadow_candidate_rows=shadow_candidate_rows,
        )
        return result

    def _save_report(
        self,
        output_dir: str,
        result: ReplayResult,
        events: list[TradeEvent],
        sweep_candidate_rows: list[dict[str, Any]] | None = None,
        ghost_rows: list[dict[str, Any]] | None = None,
        market_context_rows: list[dict[str, Any]] | None = None,
        symbol_context_rows: list[dict[str, Any]] | None = None,
        trade_plan_rows: list[dict[str, Any]] | None = None,
        trade_manager_rows: list[dict[str, Any]] | None = None,
        shadow_candidate_rows: list[dict[str, Any]] | None = None,
    ) -> None:
        out = Path(output_dir)
        out.mkdir(parents=True, exist_ok=True)

        summary_csv = out / f"{result.market.replace('-', '_')}_replay_summary.csv"
        with summary_csv.open("w", newline="", encoding="utf-8") as f:
            w = csv.writer(f)
            w.writerow(["metric", "value"])
            w.writerow(["market", result.market])
            w.writerow(["period_days", result.period_days])
            w.writerow(["bars_1m", result.bars_1m])
            w.writerow(["effective_warmup_days", result.effective_warmup_days])
            w.writerow(["context_required_days", result.context_required_days])
            w.writerow(["context_auto_extended", int(result.context_auto_extended)])
            w.writerow(["trades", result.trades])
            w.writerow(["win_rate", result.win_rate])
            w.writerow(["profit_factor", result.profit_factor])
            w.writerow(["mdd", result.mdd])
            w.writerow(["sharpe_like", result.sharpe_like])
            w.writerow(["total_return_pct", result.total_return_pct])
            w.writerow(["roundtrip_win_rate", result.roundtrip_win_rate])
            w.writerow(["avg_win", result.avg_win])
            w.writerow(["avg_loss", result.avg_loss])
            w.writerow(["expectancy", result.expectancy])
            w.writerow(["cost_impact_estimate", result.cost_impact_estimate])
            w.writerow(["exit_reason_counts", json.dumps(result.exit_reason_counts, ensure_ascii=True, sort_keys=True)])
            w.writerow(["setup_count", result.setup_count])
            w.writerow(["trigger_count", result.trigger_count])
            w.writerow(["first_resistance_fail_count", result.first_resistance_fail_count])
            w.writerow(["same_zone_reentry_count", result.same_zone_reentry_count])
            w.writerow(["dynamic_stop_count", result.dynamic_stop_count])
            w.writerow(["hard_stop_count", result.hard_stop_count])
            w.writerow(["time_exit_count", result.time_exit_count])
            w.writerow(["first_tp_hit_rate", result.first_tp_hit_rate])
            w.writerow(["MFE_before_stop", result.mfe_before_stop])
            w.writerow(["MAE_after_entry", result.mae_after_entry])
            w.writerow(["tp1_hit_but_roundtrip_loss_count", result.tp1_hit_but_roundtrip_loss_count])
            w.writerow(["tp1_hit_but_final_be_count", result.tp1_hit_but_final_be_count])
            w.writerow(["avg_R_at_tp1", result.avg_R_at_tp1])
            w.writerow(["avg_R_at_stop", result.avg_R_at_stop])
            w.writerow(["dynamic_stop_before_1R_count", result.dynamic_stop_before_1R_count])
            w.writerow(["reclaim_fail_after_entry_count", result.reclaim_fail_after_entry_count])
            w.writerow(["entry_after_chase_count", result.entry_after_chase_count])
            w.writerow(["close_below_trigger_low_count", result.close_below_trigger_low_count])
            w.writerow(["pnl_by_archetype", json.dumps(result.pnl_by_archetype, ensure_ascii=True, sort_keys=True)])
            w.writerow(["pnl_by_regime", json.dumps(result.pnl_by_regime, ensure_ascii=True, sort_keys=True)])
            w.writerow(["entry_type_A_count", result.entry_type_a_count])
            w.writerow(["entry_type_B_count", result.entry_type_b_count])
            w.writerow(["entry_type_A1_count", result.entry_type_a1_count])
            w.writerow(["entry_type_A2_count", result.entry_type_a2_count])
            w.writerow(["entry_type_A_pnl", result.entry_type_a_pnl])
            w.writerow(["entry_type_B_pnl", result.entry_type_b_pnl])
            w.writerow(["retest_timeout_count", result.retest_timeout_count])
            w.writerow(["zone_distance_at_entry_avg", result.zone_distance_at_entry_avg])
            w.writerow(["late_entry_rejected_count", result.late_entry_rejected_count])
            w.writerow(["continuation_allowed_count", result.continuation_allowed_count])
            w.writerow(["regime_count", json.dumps(result.regime_count, ensure_ascii=True, sort_keys=True)])
            w.writerow(["retest_confirmed_count", result.retest_confirmed_count])
            w.writerow(["continuation_near_zone_count", result.continuation_near_zone_count])
            w.writerow(["rejected_by_zone_distance_count", result.rejected_by_zone_distance_count])
            w.writerow(["rejected_by_first_target_distance_count", result.rejected_by_first_target_distance_count])
            w.writerow(["rejected_by_1m_hl_missing_count", result.rejected_by_1m_hl_missing_count])
            w.writerow(["rejected_by_pullback_off_count", result.rejected_by_pullback_off_count])
            w.writerow(["rejected_by_1m_hl_missing_A", result.rejected_by_1m_hl_missing_A])
            w.writerow(["rejected_by_1m_hl_missing_B", result.rejected_by_1m_hl_missing_B])
            w.writerow(["rejected_by_chase_A", result.rejected_by_chase_A])
            w.writerow(["rejected_by_chase_B", result.rejected_by_chase_B])
            w.writerow(["entry_type_B_avg_zone_distance", result.entry_type_B_avg_zone_distance])
            w.writerow(["entry_type_B_avg_MFE", result.entry_type_B_avg_MFE])
            w.writerow(["entry_type_B_avg_MAE", result.entry_type_B_avg_MAE])
            w.writerow(["rejected_by_edge_A", result.rejected_by_edge_A])
            w.writerow(["rejected_by_edge_B", result.rejected_by_edge_B])
            w.writerow(["rejected_by_target_A", result.rejected_by_target_A])
            w.writerow(["rejected_by_target_B", result.rejected_by_target_B])
            w.writerow(["b_target_reject_count", result.b_target_reject_count])
            w.writerow(["b_target_required_r_avg", result.b_target_required_r_avg])
            w.writerow(["b_target_actual_r_avg", result.b_target_actual_r_avg])
            w.writerow(["b_target_shortfall_avg", result.b_target_shortfall_avg])
            w.writerow(["b_target_shortfall_small_count", result.b_target_shortfall_small_count])
            w.writerow(["b_target_shortfall_medium_count", result.b_target_shortfall_medium_count])
            w.writerow(["b_target_shortfall_large_count", result.b_target_shortfall_large_count])
            w.writerow(["a2_hold_score_reject_count", result.a2_hold_score_reject_count])
            w.writerow(["a2_pre_entry_stabilization_reject_count", result.a2_pre_entry_stabilization_reject_count])
            w.writerow(["a2_chase_reject_count", result.a2_chase_reject_count])
            w.writerow(["a2_same_zone_block_reject_count", result.a2_same_zone_block_reject_count])
            w.writerow(["pnl_by_setup_type", json.dumps(result.pnl_by_setup_type, ensure_ascii=True, sort_keys=True)])
            w.writerow(["pnl_by_liquidity_class", json.dumps(result.pnl_by_liquidity_class, ensure_ascii=True, sort_keys=True)])
            w.writerow(["trade_count_by_setup_type", json.dumps(result.trade_count_by_setup_type, ensure_ascii=True, sort_keys=True)])
            w.writerow(["rejected_by_target_by_setup_type", json.dumps(result.rejected_by_target_by_setup_type, ensure_ascii=True, sort_keys=True)])
            w.writerow(["rejected_by_edge_by_setup_type", json.dumps(result.rejected_by_edge_by_setup_type, ensure_ascii=True, sort_keys=True)])
            w.writerow(["rejected_by_chase_by_setup_type", json.dumps(result.rejected_by_chase_by_setup_type, ensure_ascii=True, sort_keys=True)])
            w.writerow(["avg_MFE_by_setup_type", json.dumps(result.avg_MFE_by_setup_type, ensure_ascii=True, sort_keys=True)])
            w.writerow(["avg_MAE_by_setup_type", json.dumps(result.avg_MAE_by_setup_type, ensure_ascii=True, sort_keys=True)])
            w.writerow(["avg_hold_bars_by_setup_type", json.dumps(result.avg_hold_bars_by_setup_type, ensure_ascii=True, sort_keys=True)])
            w.writerow(["tp1_hit_rate_by_setup_type", json.dumps(result.tp1_hit_rate_by_setup_type, ensure_ascii=True, sort_keys=True)])
            w.writerow(["fail_fast_count_by_setup_type", json.dumps(result.fail_fast_count_by_setup_type, ensure_ascii=True, sort_keys=True)])
            w.writerow(["volume_context_score_stats", json.dumps(result.volume_context_score_stats, ensure_ascii=True, sort_keys=True)])
            w.writerow(["high_volume_area_reaction_stats", json.dumps(result.high_volume_area_reaction_stats, ensure_ascii=True, sort_keys=True)])
            w.writerow(["setup_quality_distribution", json.dumps(result.setup_quality_distribution, ensure_ascii=True, sort_keys=True)])
            w.writerow(["sweep_trigger_to_entry_delay_bars_avg", result.sweep_trigger_to_entry_delay_bars_avg])
            w.writerow(["sweep_depth_vs_reclaim_strength", json.dumps(result.sweep_depth_vs_reclaim_strength, ensure_ascii=True, sort_keys=True)])
            w.writerow(["sweep_entry_distance_from_reclaim_avg", result.sweep_entry_distance_from_reclaim_avg])
            w.writerow(["sweep_stop_distance_vs_first_target_avg", result.sweep_stop_distance_vs_first_target_avg])
            w.writerow(["sweep_fail_fast_count", result.sweep_fail_fast_count])
            w.writerow(["sweep_tp1_then_be_count", result.sweep_tp1_then_be_count])
            w.writerow(["sweep_tp2_reached_count", result.sweep_tp2_reached_count])
            w.writerow(["tp1_hit_rate_by_liquidity_class", json.dumps(result.tp1_hit_rate_by_liquidity_class, ensure_ascii=True, sort_keys=True)])
            w.writerow(["tp1_then_be_by_liquidity_class", json.dumps(result.tp1_then_be_by_liquidity_class, ensure_ascii=True, sort_keys=True)])
            w.writerow(["tp2_reached_by_liquidity_class", json.dumps(result.tp2_reached_by_liquidity_class, ensure_ascii=True, sort_keys=True)])
            w.writerow(["fail_fast_count_by_liquidity_class", json.dumps(result.fail_fast_count_by_liquidity_class, ensure_ascii=True, sort_keys=True)])
            w.writerow(["avg_hold_bars_by_liquidity_class", json.dumps(result.avg_hold_bars_by_liquidity_class, ensure_ascii=True, sort_keys=True)])
            w.writerow(["avg_runner_pnl_by_liquidity_class", json.dumps(result.avg_runner_pnl_by_liquidity_class, ensure_ascii=True, sort_keys=True)])
            w.writerow(["avg_post_tp1_pnl_by_liquidity_class", json.dumps(result.avg_post_tp1_pnl_by_liquidity_class, ensure_ascii=True, sort_keys=True)])
            w.writerow(["stop_after_tp1_hit_count", result.stop_after_tp1_hit_count])
            w.writerow(["be_stop_count", result.be_stop_count])
            w.writerow(["structure_exit_count", result.structure_exit_count])
            w.writerow(["time_cut_count", result.time_cut_count])
            w.writerow(["trailing_exit_count", result.trailing_exit_count])
            w.writerow(["tp1_before_exit_count", result.tp1_before_exit_count])
            w.writerow(["tp1_after_exit_count", result.tp1_after_exit_count])
            w.writerow(["post_tp1_time_exit_count", result.post_tp1_time_exit_count])
            w.writerow(["l3_cautious_sweep_experiment", result.l3_cautious_sweep_experiment])
            w.writerow(["shadow_candidate_count", result.shadow_candidate_count])
            w.writerow(
                [
                    "l3_cautious_sweep_metrics",
                    json.dumps(result.l3_cautious_sweep_metrics, ensure_ascii=True, sort_keys=True),
                ]
            )

        trades_csv = out / f"{result.market.replace('-', '_')}_replay_trades.csv"
        with trades_csv.open("w", newline="", encoding="utf-8") as f:
            w = csv.writer(f)
            w.writerow(["ts", "event", "price", "qty", "score", "reasons", "equity_after"])
            for e in events:
                w.writerow([e.ts, e.event, e.price, e.qty, e.score, e.reasons, e.equity_after])

        report_txt = out / f"{result.market.replace('-', '_')}_replay_report.txt"
        report_txt.write_text(
            "\n".join(
                [
                    f"Market: {result.market}",
                    f"Period(days): {result.period_days}",
                    f"1m bars: {result.bars_1m}",
                    f"effective_warmup_days: {result.effective_warmup_days}",
                    f"context_required_days: {result.context_required_days}",
                    f"context_auto_extended: {int(result.context_auto_extended)}",
                    f"Trades: {result.trades}",
                    f"Win rate: {result.win_rate:.2%}",
                    f"Profit factor: {result.profit_factor:.2f}",
                    f"MDD: {result.mdd:.2%}",
                    f"Sharpe-like: {result.sharpe_like:.2f}",
                    f"Total return: {result.total_return_pct:.2%}",
                    f"Roundtrip win rate: {result.roundtrip_win_rate:.2%}",
                    f"Avg win: {result.avg_win:.2f}",
                    f"Avg loss: {result.avg_loss:.2f}",
                    f"Expectancy: {result.expectancy:.2f}",
                    f"Cost impact estimate: {result.cost_impact_estimate:.2f}",
                    f"Exit reasons: {json.dumps(result.exit_reason_counts, ensure_ascii=True, sort_keys=True)}",
                    f"setup_count: {result.setup_count}",
                    f"trigger_count: {result.trigger_count}",
                    f"first_resistance_fail_count: {result.first_resistance_fail_count}",
                    f"same_zone_reentry_count: {result.same_zone_reentry_count}",
                    f"dynamic_stop_count: {result.dynamic_stop_count}",
                    f"hard_stop_count: {result.hard_stop_count}",
                    f"time_exit_count: {result.time_exit_count}",
                    f"first_tp_hit_rate: {result.first_tp_hit_rate:.2%}",
                    f"MFE_before_stop: {result.mfe_before_stop:.4f}",
                    f"MAE_after_entry: {result.mae_after_entry:.4f}",
                    f"tp1_hit_but_roundtrip_loss_count: {result.tp1_hit_but_roundtrip_loss_count}",
                    f"tp1_hit_but_final_be_count: {result.tp1_hit_but_final_be_count}",
                    f"avg_R_at_tp1: {result.avg_R_at_tp1:.4f}",
                    f"avg_R_at_stop: {result.avg_R_at_stop:.4f}",
                    f"dynamic_stop_before_1R_count: {result.dynamic_stop_before_1R_count}",
                    f"reclaim_fail_after_entry_count: {result.reclaim_fail_after_entry_count}",
                    f"entry_after_chase_count: {result.entry_after_chase_count}",
                    f"close_below_trigger_low_count: {result.close_below_trigger_low_count}",
                    f"pnl_by_archetype: {json.dumps(result.pnl_by_archetype, ensure_ascii=True, sort_keys=True)}",
                    f"pnl_by_regime: {json.dumps(result.pnl_by_regime, ensure_ascii=True, sort_keys=True)}",
                    f"entry_type_A_count: {result.entry_type_a_count}",
                    f"entry_type_B_count: {result.entry_type_b_count}",
                    f"entry_type_A1_count: {result.entry_type_a1_count}",
                    f"entry_type_A2_count: {result.entry_type_a2_count}",
                    f"entry_type_A_pnl: {result.entry_type_a_pnl:.2f}",
                    f"entry_type_B_pnl: {result.entry_type_b_pnl:.2f}",
                    f"retest_timeout_count: {result.retest_timeout_count}",
                    f"zone_distance_at_entry_avg: {result.zone_distance_at_entry_avg:.4f}",
                    f"late_entry_rejected_count: {result.late_entry_rejected_count}",
                    f"continuation_allowed_count: {result.continuation_allowed_count}",
                    f"regime_count: {json.dumps(result.regime_count, ensure_ascii=True, sort_keys=True)}",
                    f"retest_confirmed_count: {result.retest_confirmed_count}",
                    f"continuation_near_zone_count: {result.continuation_near_zone_count}",
                    f"rejected_by_zone_distance_count: {result.rejected_by_zone_distance_count}",
                    f"rejected_by_first_target_distance_count: {result.rejected_by_first_target_distance_count}",
                    f"rejected_by_1m_hl_missing_count: {result.rejected_by_1m_hl_missing_count}",
                    f"rejected_by_pullback_off_count: {result.rejected_by_pullback_off_count}",
                    f"rejected_by_1m_hl_missing_A: {result.rejected_by_1m_hl_missing_A}",
                    f"rejected_by_1m_hl_missing_B: {result.rejected_by_1m_hl_missing_B}",
                    f"rejected_by_chase_A: {result.rejected_by_chase_A}",
                    f"rejected_by_chase_B: {result.rejected_by_chase_B}",
                    f"entry_type_B_avg_zone_distance: {result.entry_type_B_avg_zone_distance:.4f}",
                    f"entry_type_B_avg_MFE: {result.entry_type_B_avg_MFE:.4f}",
                    f"entry_type_B_avg_MAE: {result.entry_type_B_avg_MAE:.4f}",
                    f"rejected_by_edge_A: {result.rejected_by_edge_A}",
                    f"rejected_by_edge_B: {result.rejected_by_edge_B}",
                    f"rejected_by_target_A: {result.rejected_by_target_A}",
                    f"rejected_by_target_B: {result.rejected_by_target_B}",
                    f"b_target_reject_count: {result.b_target_reject_count}",
                    f"b_target_required_r_avg: {result.b_target_required_r_avg:.4f}",
                    f"b_target_actual_r_avg: {result.b_target_actual_r_avg:.4f}",
                    f"b_target_shortfall_avg: {result.b_target_shortfall_avg:.4f}",
                    f"b_target_shortfall_small_count: {result.b_target_shortfall_small_count}",
                    f"b_target_shortfall_medium_count: {result.b_target_shortfall_medium_count}",
                    f"b_target_shortfall_large_count: {result.b_target_shortfall_large_count}",
                    f"a2_hold_score_reject_count: {result.a2_hold_score_reject_count}",
                    f"a2_pre_entry_stabilization_reject_count: {result.a2_pre_entry_stabilization_reject_count}",
                    f"a2_chase_reject_count: {result.a2_chase_reject_count}",
                    f"a2_same_zone_block_reject_count: {result.a2_same_zone_block_reject_count}",
                    f"pnl_by_setup_type: {json.dumps(result.pnl_by_setup_type, ensure_ascii=True, sort_keys=True)}",
                    f"pnl_by_liquidity_class: {json.dumps(result.pnl_by_liquidity_class, ensure_ascii=True, sort_keys=True)}",
                    f"trade_count_by_setup_type: {json.dumps(result.trade_count_by_setup_type, ensure_ascii=True, sort_keys=True)}",
                    f"rejected_by_target_by_setup_type: {json.dumps(result.rejected_by_target_by_setup_type, ensure_ascii=True, sort_keys=True)}",
                    f"rejected_by_edge_by_setup_type: {json.dumps(result.rejected_by_edge_by_setup_type, ensure_ascii=True, sort_keys=True)}",
                    f"rejected_by_chase_by_setup_type: {json.dumps(result.rejected_by_chase_by_setup_type, ensure_ascii=True, sort_keys=True)}",
                    f"avg_MFE_by_setup_type: {json.dumps(result.avg_MFE_by_setup_type, ensure_ascii=True, sort_keys=True)}",
                    f"avg_MAE_by_setup_type: {json.dumps(result.avg_MAE_by_setup_type, ensure_ascii=True, sort_keys=True)}",
                    f"avg_hold_bars_by_setup_type: {json.dumps(result.avg_hold_bars_by_setup_type, ensure_ascii=True, sort_keys=True)}",
                    f"tp1_hit_rate_by_setup_type: {json.dumps(result.tp1_hit_rate_by_setup_type, ensure_ascii=True, sort_keys=True)}",
                    f"fail_fast_count_by_setup_type: {json.dumps(result.fail_fast_count_by_setup_type, ensure_ascii=True, sort_keys=True)}",
                    f"volume_context_score_stats: {json.dumps(result.volume_context_score_stats, ensure_ascii=True, sort_keys=True)}",
                    f"high_volume_area_reaction_stats: {json.dumps(result.high_volume_area_reaction_stats, ensure_ascii=True, sort_keys=True)}",
                    f"setup_quality_distribution: {json.dumps(result.setup_quality_distribution, ensure_ascii=True, sort_keys=True)}",
                    f"sweep_trigger_to_entry_delay_bars_avg: {result.sweep_trigger_to_entry_delay_bars_avg:.4f}",
                    f"sweep_depth_vs_reclaim_strength: {json.dumps(result.sweep_depth_vs_reclaim_strength, ensure_ascii=True, sort_keys=True)}",
                    f"sweep_entry_distance_from_reclaim_avg: {result.sweep_entry_distance_from_reclaim_avg:.4f}",
                    f"sweep_stop_distance_vs_first_target_avg: {result.sweep_stop_distance_vs_first_target_avg:.4f}",
                    f"sweep_fail_fast_count: {result.sweep_fail_fast_count}",
                    f"sweep_tp1_then_be_count: {result.sweep_tp1_then_be_count}",
                    f"sweep_tp2_reached_count: {result.sweep_tp2_reached_count}",
                    f"tp1_hit_rate_by_liquidity_class: {json.dumps(result.tp1_hit_rate_by_liquidity_class, ensure_ascii=True, sort_keys=True)}",
                    f"tp1_then_be_by_liquidity_class: {json.dumps(result.tp1_then_be_by_liquidity_class, ensure_ascii=True, sort_keys=True)}",
                    f"tp2_reached_by_liquidity_class: {json.dumps(result.tp2_reached_by_liquidity_class, ensure_ascii=True, sort_keys=True)}",
                    f"fail_fast_count_by_liquidity_class: {json.dumps(result.fail_fast_count_by_liquidity_class, ensure_ascii=True, sort_keys=True)}",
                    f"avg_hold_bars_by_liquidity_class: {json.dumps(result.avg_hold_bars_by_liquidity_class, ensure_ascii=True, sort_keys=True)}",
                    f"avg_runner_pnl_by_liquidity_class: {json.dumps(result.avg_runner_pnl_by_liquidity_class, ensure_ascii=True, sort_keys=True)}",
                    f"avg_post_tp1_pnl_by_liquidity_class: {json.dumps(result.avg_post_tp1_pnl_by_liquidity_class, ensure_ascii=True, sort_keys=True)}",
                    f"stop_after_tp1_hit_count: {result.stop_after_tp1_hit_count}",
                    f"be_stop_count: {result.be_stop_count}",
                    f"structure_exit_count: {result.structure_exit_count}",
                    f"time_cut_count: {result.time_cut_count}",
                    f"trailing_exit_count: {result.trailing_exit_count}",
                    f"tp1_before_exit_count: {result.tp1_before_exit_count}",
                    f"tp1_after_exit_count: {result.tp1_after_exit_count}",
                    f"post_tp1_time_exit_count: {result.post_tp1_time_exit_count}",
                    f"l3_cautious_sweep_experiment: {result.l3_cautious_sweep_experiment}",
                    f"shadow_candidate_count: {result.shadow_candidate_count}",
                    f"l3_cautious_sweep_metrics: {json.dumps(result.l3_cautious_sweep_metrics, ensure_ascii=True, sort_keys=True)}",
                ]
            ),
            encoding="utf-8",
        )

        drilldown_txt = out / f"{result.market.replace('-', '_')}_trade_drilldown.txt"
        lines: list[str] = []
        buy_event: TradeEvent | None = None
        for e in events:
            if e.event == "BUY":
                buy_event = e
                continue
            if e.event == "SELL" and buy_event is not None:
                try:
                    hold_min = int((datetime.fromisoformat(e.ts) - datetime.fromisoformat(buy_event.ts)).total_seconds() // 60)
                except Exception:
                    hold_min = -1
                eq_delta = e.equity_after - buy_event.equity_after
                lines.extend(
                    [
                        f"entry_ts={buy_event.ts}",
                        f"exit_ts={e.ts}",
                        f"hold_min={hold_min}",
                        f"entry_price={buy_event.price:.4f}",
                        f"exit_price={e.price:.4f}",
                        f"qty={buy_event.qty:.8f}",
                        f"entry_score={buy_event.score}",
                        f"entry_reasons={buy_event.reasons}",
                        f"exit_reasons={e.reasons}",
                        f"equity_delta={eq_delta:.6f}",
                        "",
                    ]
                )
                buy_event = None
        if not lines:
            lines = ["no_roundtrip_trade"]
        drilldown_txt.write_text("\n".join(lines), encoding="utf-8")

        # Candidate-level sweep_reclaim diagnostics (raw + funnel + cut analysis)
        rows = sweep_candidate_rows or []
        candidate_raw_csv = out / "candidate_raw.csv"
        candidate_raw_edge_csv = out / "candidate_raw_edge_decomposed.csv"
        candidate_cols = [
            "timestamp",
            "market",
            "liquidity_class",
            "regime",
            "setup_type",
            "candidate_id",
            "accepted",
            "rejection_reason",
            "quality_ratio",
            "reclaim_strength",
            "sweep_depth",
            "entry_distance_from_reclaim",
            "stop_distance_vs_first_target",
            "required_r",
            "actual_r",
            "required_edge",
            "actual_edge",
            "edge_fill_ratio",
            "base_edge",
            "spread_factor",
            "volatility_factor",
            "liquidity_factor",
            "setup_quality_factor",
            "volume_context_factor",
            "volume_context_score",
            "high_volume_area_score",
            "stabilization_pass",
            "stabilization_fail_reason",
            "stabilization_context_1m5m",
            "first_target_distance",
            "stop_distance",
            "final_size",
            "realized_pnl",
            "mfe",
            "mae",
            "tp1_hit",
            "tp2_hit",
            "fail_fast",
        ]
        with candidate_raw_csv.open("w", newline="", encoding="utf-8") as f:
            w = csv.DictWriter(f, fieldnames=candidate_cols)
            w.writeheader()
            for r in rows:
                w.writerow({k: r.get(k, "") for k in candidate_cols})
        with candidate_raw_edge_csv.open("w", newline="", encoding="utf-8") as f:
            w = csv.DictWriter(f, fieldnames=candidate_cols)
            w.writeheader()
            for r in rows:
                w.writerow({k: r.get(k, "") for k in candidate_cols})

        def _num(v: Any) -> float:
            try:
                return float(v)
            except Exception:
                return 0.0

        accepted_rows = [r for r in rows if str(r.get("accepted", "")) == "accepted"]
        rejected_rows = [r for r in rows if str(r.get("accepted", "")) != "accepted"]
        quality_reject_count = sum(1 for r in rows if str(r.get("rejection_reason", "")) == "sweep_quality_ratio_reject")
        edge_reject_count = sum(1 for r in rows if str(r.get("rejection_reason", "")) == "edge_reject")
        target_reject_count = sum(1 for r in rows if str(r.get("rejection_reason", "")) in {"target_r_reject", "sweep_stop_target_reject"})
        chase_reject_count = sum(1 for r in rows if str(r.get("rejection_reason", "")) in {"chase_reject", "sweep_entry_distance_reject"})

        def _avg(rows_in: list[dict[str, Any]], key: str) -> float:
            vals = [_num(r.get(key, 0.0)) for r in rows_in]
            return mean(vals) if vals else 0.0

        reject_funnel_csv = out / "reject_funnel_summary.csv"
        reject_funnel_edge_csv = out / "reject_funnel_summary_edge_decomposed.csv"
        with reject_funnel_csv.open("w", newline="", encoding="utf-8") as f:
            w = csv.writer(f)
            w.writerow(
                [
                    "market",
                    "total_sweep_candidates",
                    "quality_reject_count",
                    "target_reject_count",
                    "edge_reject_count",
                    "chase_reject_count",
                    "accepted_count",
                    "accepted_quality_ratio_avg",
                    "accepted_edge_fill_ratio_avg",
                    "accepted_stop_vs_target_avg",
                    "rejected_quality_ratio_avg",
                    "rejected_edge_fill_ratio_avg",
                    "rejected_stop_vs_target_avg",
                ]
            )
            w.writerow(
                [
                    result.market,
                    len(rows),
                    quality_reject_count,
                    target_reject_count,
                    edge_reject_count,
                    chase_reject_count,
                    len(accepted_rows),
                    _avg(accepted_rows, "quality_ratio"),
                    _avg(accepted_rows, "edge_fill_ratio"),
                    _avg(accepted_rows, "stop_distance_vs_first_target"),
                    _avg(rejected_rows, "quality_ratio"),
                    _avg(rejected_rows, "edge_fill_ratio"),
                    _avg(rejected_rows, "stop_distance_vs_first_target"),
                ]
            )
        with reject_funnel_edge_csv.open("w", newline="", encoding="utf-8") as f:
            w = csv.writer(f)
            w.writerow(
                [
                    "market",
                    "total_sweep_candidates",
                    "quality_reject_count",
                    "target_reject_count",
                    "edge_reject_count",
                    "chase_reject_count",
                    "pre_entry_stabilization_reject_count",
                    "accepted_count",
                    "accepted_quality_ratio_avg",
                    "accepted_edge_fill_ratio_avg",
                    "accepted_entry_distance_avg",
                    "accepted_stop_vs_target_avg",
                    "rejected_quality_ratio_avg",
                    "rejected_edge_fill_ratio_avg",
                    "rejected_entry_distance_avg",
                    "rejected_stop_vs_target_avg",
                ]
            )
            w.writerow(
                [
                    result.market,
                    len(rows),
                    quality_reject_count,
                    target_reject_count,
                    edge_reject_count,
                    chase_reject_count,
                    sum(1 for r in rows if str(r.get("rejection_reason", "")) == "pre_entry_stabilization_reject"),
                    len(accepted_rows),
                    _avg(accepted_rows, "quality_ratio"),
                    _avg(accepted_rows, "edge_fill_ratio"),
                    _avg(accepted_rows, "entry_distance_from_reclaim"),
                    _avg(accepted_rows, "stop_distance_vs_first_target"),
                    _avg(rejected_rows, "quality_ratio"),
                    _avg(rejected_rows, "edge_fill_ratio"),
                    _avg(rejected_rows, "entry_distance_from_reclaim"),
                    _avg(rejected_rows, "stop_distance_vs_first_target"),
                ]
            )

        def _bucket_rate(rows_in: list[dict[str, Any]], key: str, bins: list[float]) -> list[tuple[str, int, float]]:
            out_rows: list[tuple[str, int, float]] = []
            values = [_num(r.get(key, 0.0)) for r in rows_in]
            for i in range(len(bins) - 1):
                lo = bins[i]
                hi = bins[i + 1]
                idx = [j for j, v in enumerate(values) if (v >= lo and (v < hi or (i == len(bins) - 2 and v <= hi)))]
                cnt = len(idx)
                if cnt == 0:
                    out_rows.append((f"[{lo:.2f},{hi:.2f}{']' if i == len(bins)-2 else ')'}", 0, 0.0))
                    continue
                acc = sum(1 for j in idx if str(rows_in[j].get("accepted", "")) == "accepted")
                out_rows.append((f"[{lo:.2f},{hi:.2f}{']' if i == len(bins)-2 else ')'}", cnt, acc / cnt))
            return out_rows

        edge_cut_txt = out / "edge_cut_analysis.txt"
        edge_formula_txt = out / "edge_formula_analysis.txt"
        lines2: list[str] = []
        lines2.append(f"market={result.market}")
        lines2.append(f"total_sweep_candidates={len(rows)}")
        lines2.append(f"accepted_count={len(accepted_rows)}")
        lines2.append(f"quality_reject_count={quality_reject_count}")
        lines2.append(f"target_reject_count={target_reject_count}")
        lines2.append(f"edge_reject_count={edge_reject_count}")
        lines2.append(f"chase_reject_count={chase_reject_count}")
        lines2.append("")
        lines2.append("distribution_means:")
        lines2.append(f"  accepted_quality_ratio_avg={_avg(accepted_rows, 'quality_ratio'):.6f}")
        lines2.append(f"  rejected_quality_ratio_avg={_avg(rejected_rows, 'quality_ratio'):.6f}")
        lines2.append(f"  accepted_edge_fill_ratio_avg={_avg(accepted_rows, 'edge_fill_ratio'):.6f}")
        lines2.append(f"  rejected_edge_fill_ratio_avg={_avg(rejected_rows, 'edge_fill_ratio'):.6f}")
        lines2.append(f"  accepted_stop_vs_target_avg={_avg(accepted_rows, 'stop_distance_vs_first_target'):.6f}")
        lines2.append(f"  rejected_stop_vs_target_avg={_avg(rejected_rows, 'stop_distance_vs_first_target'):.6f}")
        lines2.append(f"  accepted_entry_distance_avg={_avg(accepted_rows, 'entry_distance_from_reclaim'):.6f}")
        lines2.append(f"  rejected_entry_distance_avg={_avg(rejected_rows, 'entry_distance_from_reclaim'):.6f}")
        lines2.append(f"  pre_entry_stabilization_reject_count={sum(1 for r in rows if str(r.get('rejection_reason', '')) == 'pre_entry_stabilization_reject')}")
        lines2.append("")
        lines2.append("pass_rate_by_quality_ratio:")
        for b, c, r in _bucket_rate(rows, "quality_ratio", [0.0, 0.4, 0.6, 0.8, 1.0, 2.0]):
            lines2.append(f"  {b}: count={c}, pass_rate={r:.4f}")
        lines2.append("")
        lines2.append("pass_rate_by_edge_fill_ratio:")
        for b, c, r in _bucket_rate(rows, "edge_fill_ratio", [0.0, 0.6, 0.8, 1.0, 1.2, 3.0]):
            lines2.append(f"  {b}: count={c}, pass_rate={r:.4f}")
        lines2.append("")
        lines2.append("pass_rate_by_stop_distance_vs_first_target:")
        for b, c, r in _bucket_rate(rows, "stop_distance_vs_first_target", [0.0, 0.5, 1.0, 1.5, 2.5, 10.0]):
            lines2.append(f"  {b}: count={c}, pass_rate={r:.4f}")
        lines2.append("")
        lines2.append("pass_rate_by_entry_distance_from_reclaim:")
        for b, c, r in _bucket_rate(rows, "entry_distance_from_reclaim", [0.0, 0.1, 0.18, 0.25, 0.4, 1.0]):
            lines2.append(f"  {b}: count={c}, pass_rate={r:.4f}")
        edge_cut_txt.write_text("\n".join(lines2), encoding="utf-8")
        lines3: list[str] = []
        lines3.append(f"market={result.market}")
        lines3.append(f"total_sweep_candidates={len(rows)}")
        lines3.append(f"accepted_count={len(accepted_rows)}")
        lines3.append("")
        lines3.append("edge_formula_component_avgs_accepted:")
        lines3.append(f"  base_edge={_avg(accepted_rows, 'base_edge'):.6f}")
        lines3.append(f"  spread_factor={_avg(accepted_rows, 'spread_factor'):.6f}")
        lines3.append(f"  volatility_factor={_avg(accepted_rows, 'volatility_factor'):.6f}")
        lines3.append(f"  liquidity_factor={_avg(accepted_rows, 'liquidity_factor'):.6f}")
        lines3.append(f"  setup_quality_factor={_avg(accepted_rows, 'setup_quality_factor'):.6f}")
        lines3.append(f"  volume_context_factor={_avg(accepted_rows, 'volume_context_factor'):.6f}")
        lines3.append(f"  required_edge={_avg(accepted_rows, 'required_edge'):.6f}")
        lines3.append(f"  actual_edge={_avg(accepted_rows, 'actual_edge'):.6f}")
        lines3.append(f"  edge_fill_ratio={_avg(accepted_rows, 'edge_fill_ratio'):.6f}")
        lines3.append("")
        lines3.append("edge_formula_component_avgs_rejected:")
        lines3.append(f"  base_edge={_avg(rejected_rows, 'base_edge'):.6f}")
        lines3.append(f"  spread_factor={_avg(rejected_rows, 'spread_factor'):.6f}")
        lines3.append(f"  volatility_factor={_avg(rejected_rows, 'volatility_factor'):.6f}")
        lines3.append(f"  liquidity_factor={_avg(rejected_rows, 'liquidity_factor'):.6f}")
        lines3.append(f"  setup_quality_factor={_avg(rejected_rows, 'setup_quality_factor'):.6f}")
        lines3.append(f"  volume_context_factor={_avg(rejected_rows, 'volume_context_factor'):.6f}")
        lines3.append(f"  required_edge={_avg(rejected_rows, 'required_edge'):.6f}")
        lines3.append(f"  actual_edge={_avg(rejected_rows, 'actual_edge'):.6f}")
        lines3.append(f"  edge_fill_ratio={_avg(rejected_rows, 'edge_fill_ratio'):.6f}")
        lines3.append("")
        lines3.append("rejection_reason_counts:")
        rr_counter: Counter[str] = Counter(str(r.get("rejection_reason", "")) for r in rows if str(r.get("rejection_reason", "")))
        for k, v in sorted(rr_counter.items()):
            lines3.append(f"  {k}={v}")
        edge_formula_txt.write_text("\n".join(lines3), encoding="utf-8")

        # Context-driven planned execution logs.
        m_rows = market_context_rows or []
        s_rows = symbol_context_rows or []
        p_rows = trade_plan_rows or []
        tm_rows = trade_manager_rows or []

        market_ctx_csv = out / "market_context_log.csv"
        market_ctx_cols = [
            "timestamp",
            "market",
            "market_ok",
            "btc_trend_ok",
            "house_index_ok",
            "breadth_ok",
            "vol_ok",
            "risk_mode",
            "breadth",
            "btc_vol_pct",
            "market_soft_score",
            "btc_trend_state",
            "btc_trend_valid",
            "btc_trend_required_days",
            "btc_trend_available_days",
            "btc_trend_reason",
            "house_index_state",
            "house_index_valid",
            "house_index_required_days",
            "house_index_available_days",
            "house_index_reason",
            "breadth_state",
            "breadth_valid",
            "breadth_required_days",
            "breadth_available_days",
            "breadth_reason",
            "vol_state",
            "vol_valid",
            "vol_required_days",
            "vol_available_days",
            "vol_reason",
        ]
        with market_ctx_csv.open("w", newline="", encoding="utf-8") as f:
            w = csv.DictWriter(f, fieldnames=market_ctx_cols)
            w.writeheader()
            for r in m_rows:
                w.writerow({k: r.get(k, "") for k in market_ctx_cols})

        symbol_ctx_csv = out / "symbol_context_log.csv"
        symbol_ctx_cols = [
            "timestamp",
            "market",
            "symbol_ok",
            "symbol_trend_ok",
            "structure_4h_ok",
            "rs_ok",
            "liq_ok",
            "liquidity_class",
            "rs_slope_20",
            "near_support_zone",
            "not_mid_range",
            "rr1_ok",
            "rr2_ok",
            "rr_to_obj1",
            "rr_to_obj2",
            "location_score",
            "symbol_trend_state",
            "symbol_trend_valid",
            "symbol_trend_required_days",
            "symbol_trend_available_days",
            "symbol_trend_reason",
            "structure_4h_state",
            "structure_4h_valid",
            "structure_4h_required_bars",
            "structure_4h_available_bars",
            "structure_4h_reason",
            "rs_state",
            "rs_valid",
            "rs_required_days",
            "rs_available_days",
            "rs_reason",
            "liq_state",
            "liq_valid",
            "liq_reason",
        ]
        with symbol_ctx_csv.open("w", newline="", encoding="utf-8") as f:
            w = csv.DictWriter(f, fieldnames=symbol_ctx_cols)
            w.writeheader()
            for r in s_rows:
                w.writerow({k: r.get(k, "") for k in symbol_ctx_cols})

        plan_csv = out / "trade_plan_log.csv"
        plan_cols = [
            "timestamp",
            "market",
            "setup_type",
            "plan_valid",
            "entry_price",
            "stop_price",
            "tp1_price",
            "tp2_price",
            "planned_size",
            "actual_size",
            "rr_to_obj1",
            "rr_to_obj2",
            "validation_window",
            "max_hold_bars",
            "invalidation_rule",
            "time_stop_rule",
            "regime",
            "liquidity_class",
            "shadow_flag",
            "blocked_by",
        ]
        with plan_csv.open("w", newline="", encoding="utf-8") as f:
            w = csv.DictWriter(f, fieldnames=plan_cols)
            w.writeheader()
            for r in p_rows:
                w.writerow({k: r.get(k, "") for k in plan_cols})

        manager_csv = out / "trade_manager_log.csv"
        manager_cols = [
            "timestamp",
            "market",
            "setup_type",
            "regime",
            "liquidity_class",
            "state",
            "action",
            "reason",
            "hold_bars",
            "unrealized_r",
            "validation_pass",
            "tp1_hit",
        ]
        with manager_csv.open("w", newline="", encoding="utf-8") as f:
            w = csv.DictWriter(f, fieldnames=manager_cols)
            w.writeheader()
            for r in tm_rows:
                w.writerow({k: r.get(k, "") for k in manager_cols})

        context_report = out / "context_driven_execution_report.txt"
        sh_rows = shadow_candidate_rows or []
        context_report.write_text(
            "\n".join(
                [
                    f"market={result.market}",
                    f"context_market_rows={len(m_rows)}",
                    f"context_symbol_rows={len(s_rows)}",
                    f"trade_plan_rows={len(p_rows)}",
                    f"trade_manager_rows={len(tm_rows)}",
                    f"effective_warmup_days={result.effective_warmup_days}",
                    f"context_required_days={result.context_required_days}",
                    f"context_auto_extended={int(result.context_auto_extended)}",
                    f"shadow_candidate_count={len(sh_rows)}",
                    f"plan_valid_count={sum(1 for r in p_rows if int(r.get('plan_valid', 0)) == 1)}",
                    f"plan_invalid_count={sum(1 for r in p_rows if int(r.get('plan_valid', 0)) == 0)}",
                    f"validation_pass_events={sum(1 for r in tm_rows if str(r.get('reason', '')) == 'validation_pass')}",
                    f"thesis_not_confirmed_events={sum(1 for r in tm_rows if str(r.get('reason', '')) == 'thesis_not_confirmed')}",
                    f"hard_invalidation_events={sum(1 for r in tm_rows if str(r.get('reason', '')) == 'hard_invalidation')}",
                    f"time_stop_events={sum(1 for r in tm_rows if str(r.get('reason', '')) == 'time_stop')}",
                    f"market_pass_count={sum(1 for r in m_rows if int(r.get('market_ok', 0)) == 1)}",
                    f"market_fail_count={sum(1 for r in m_rows if int(r.get('market_ok', 0)) == 0)}",
                    f"btc_trend_state_pass={sum(1 for r in m_rows if str(r.get('btc_trend_state', '')) == 'pass')}",
                    f"btc_trend_state_fail={sum(1 for r in m_rows if str(r.get('btc_trend_state', '')) == 'fail')}",
                    f"btc_trend_state_insufficient={sum(1 for r in m_rows if str(r.get('btc_trend_state', '')) == 'insufficient_history')}",
                    f"house_index_state_pass={sum(1 for r in m_rows if str(r.get('house_index_state', '')) == 'pass')}",
                    f"house_index_state_fail={sum(1 for r in m_rows if str(r.get('house_index_state', '')) == 'fail')}",
                    f"house_index_state_insufficient={sum(1 for r in m_rows if str(r.get('house_index_state', '')) == 'insufficient_history')}",
                    f"breadth_state_pass={sum(1 for r in m_rows if str(r.get('breadth_state', '')) == 'pass')}",
                    f"breadth_state_fail={sum(1 for r in m_rows if str(r.get('breadth_state', '')) == 'fail')}",
                    f"breadth_state_insufficient={sum(1 for r in m_rows if str(r.get('breadth_state', '')) == 'insufficient_history')}",
                ]
            ),
            encoding="utf-8",
        )

        shadow_csv = out / "shadow_candidate_raw.csv"
        shadow_cols = [
            "timestamp",
            "market",
            "blocked_by",
            "market_ok",
            "symbol_ok",
            "location_ok",
            "regime",
            "score",
            "should_enter",
            "setup_ready",
            "structure_signals",
            "reasons",
            "btc_trend_state",
            "house_index_state",
            "breadth_state",
            "vol_state",
            "symbol_trend_state",
            "structure_4h_state",
            "rs_state",
            "liq_state",
            "market_soft_score",
            "rr_to_obj1",
            "rr_to_obj2",
        ]
        with shadow_csv.open("w", newline="", encoding="utf-8") as f:
            w = csv.DictWriter(f, fieldnames=shadow_cols)
            w.writeheader()
            for r in sh_rows:
                w.writerow({k: r.get(k, "") for k in shadow_cols})

        # Ghost exit diagnostics
        g_rows = ghost_rows or []
        if not g_rows:
            return

        ghost_trade_csv = out / "ghost_exit_trade_level.csv"
        ghost_cols = [
            "trade_id",
            "timestamp",
            "market",
            "liquidity_class",
            "regime",
            "setup_type",
            "volatility_bucket",
            "actual_entry_price",
            "actual_exit_price",
            "actual_pnl",
            "actual_hold_bars",
            "actual_exit_reason",
            "actual_mfe_r",
            "actual_mae_r",
            "scenario",
            "tp1_hit",
            "tp1_hit_bars",
            "ghost_final_pnl",
            "ghost_hold_bars",
            "stop_hit",
            "structure_exit",
            "fail_fast",
            "be_hit",
            "partial_reduction_applied",
            "decay_improvement_vs_full",
            "ghost_mfe_r",
            "ghost_mae_r",
        ]
        with ghost_trade_csv.open("w", newline="", encoding="utf-8") as f:
            w = csv.DictWriter(f, fieldnames=ghost_cols)
            w.writeheader()
            for r in g_rows:
                w.writerow({k: r.get(k, "") for k in ghost_cols})

        tp1_scenarios = {
            "ghost_tp1_0p20R": 0.20,
            "ghost_tp1_0p25R": 0.25,
            "ghost_tp1_0p30R": 0.30,
            "ghost_tp1_0p35R": 0.35,
            "ghost_tp1_0p40R": 0.40,
            "ghost_tp1_0p50R": 0.50,
        }
        curve_csv = out / "ghost_tp1_hit_curve.csv"
        curve_groups: dict[tuple[str, str, str, str, str], list[dict[str, Any]]] = {}
        for r in g_rows:
            sc = str(r.get("scenario", ""))
            if sc not in tp1_scenarios:
                continue
            key = (
                str(r.get("regime", "")),
                str(r.get("liquidity_class", "")),
                str(r.get("setup_type", "")),
                str(r.get("volatility_bucket", "")),
                sc,
            )
            curve_groups.setdefault(key, []).append(r)
        with curve_csv.open("w", newline="", encoding="utf-8") as f:
            w = csv.writer(f)
            w.writerow(
                [
                    "regime",
                    "liquidity_class",
                    "setup_type",
                    "volatility_bucket",
                    "tp1_level_r",
                    "trade_count",
                    "tp1_hit_rate",
                    "avg_MFE_R",
                    "avg_MAE_R",
                ]
            )
            for key, rows_in in sorted(curve_groups.items()):
                regime, liq, setup, vol, sc = key
                hit_rate = sum(int(r.get("tp1_hit", 0)) for r in rows_in) / max(1, len(rows_in))
                avg_mfe = mean(float(r.get("actual_mfe_r", 0.0)) for r in rows_in)
                avg_mae = mean(float(r.get("actual_mae_r", 0.0)) for r in rows_in)
                w.writerow([regime, liq, setup, vol, tp1_scenarios[sc], len(rows_in), hit_rate, avg_mfe, avg_mae])

        decay_csv = out / "ghost_decay_vs_full_exit.csv"
        full_by_trade = {
            str(r.get("trade_id")): r
            for r in g_rows
            if str(r.get("scenario", "")) == "ghost_no_tp_full_hold"
        }
        decay_rows = [
            r
            for r in g_rows
            if str(r.get("scenario", "")).startswith("ghost_decay_partial")
            or str(r.get("scenario", "")).startswith("ghost_L3_decay")
        ]
        with decay_csv.open("w", newline="", encoding="utf-8") as f:
            w = csv.writer(f)
            w.writerow(
                [
                    "trade_id",
                    "market",
                    "liquidity_class",
                    "regime",
                    "setup_type",
                    "scenario",
                    "partial_reduction_applied",
                    "ghost_final_pnl",
                    "full_hold_pnl",
                    "delta_vs_full_hold",
                    "tp1_hit",
                    "stop_hit",
                    "structure_exit",
                    "fail_fast",
                    "be_hit",
                ]
            )
            for r in decay_rows:
                tid = str(r.get("trade_id"))
                full = full_by_trade.get(tid, {})
                full_pnl = float(full.get("ghost_final_pnl", 0.0))
                pnl = float(r.get("ghost_final_pnl", 0.0))
                w.writerow(
                    [
                        tid,
                        r.get("market", ""),
                        r.get("liquidity_class", ""),
                        r.get("regime", ""),
                        r.get("setup_type", ""),
                        r.get("scenario", ""),
                        int(r.get("partial_reduction_applied", 0)),
                        pnl,
                        full_pnl,
                        pnl - full_pnl,
                        int(r.get("tp1_hit", 0)),
                        int(r.get("stop_hit", 0)),
                        int(r.get("structure_exit", 0)),
                        int(r.get("fail_fast", 0)),
                        int(r.get("be_hit", 0)),
                    ]
                )

        liq_csv = out / "liquidity_exit_compare.csv"
        liq_groups: dict[tuple[str, str], list[dict[str, Any]]] = {}
        for r in g_rows:
            key = (str(r.get("liquidity_class", "")), str(r.get("scenario", "")))
            liq_groups.setdefault(key, []).append(r)
        with liq_csv.open("w", newline="", encoding="utf-8") as f:
            w = csv.writer(f)
            w.writerow(
                [
                    "liquidity_class",
                    "scenario",
                    "trade_count",
                    "tp1_hit_rate",
                    "avg_final_pnl",
                    "avg_hold_bars",
                    "avg_ghost_mfe_r",
                    "avg_ghost_mae_r",
                    "avg_fail_fast",
                ]
            )
            for key, rows_in in sorted(liq_groups.items()):
                liq, sc = key
                hit_rate = sum(int(r.get("tp1_hit", 0)) for r in rows_in) / max(1, len(rows_in))
                avg_pnl = mean(float(r.get("ghost_final_pnl", 0.0)) for r in rows_in)
                avg_hold = mean(float(r.get("ghost_hold_bars", 0.0)) for r in rows_in)
                avg_mfe = mean(float(r.get("ghost_mfe_r", 0.0)) for r in rows_in)
                avg_mae = mean(float(r.get("ghost_mae_r", 0.0)) for r in rows_in)
                avg_ff = mean(int(r.get("fail_fast", 0)) for r in rows_in)
                w.writerow([liq, sc, len(rows_in), hit_rate, avg_pnl, avg_hold, avg_mfe, avg_mae, avg_ff])

        report = out / "exit_geometry_report.txt"
        scen_groups: dict[str, list[dict[str, Any]]] = {}
        for r in g_rows:
            scen_groups.setdefault(str(r.get("scenario", "")), []).append(r)
        lines: list[str] = []
        lines.append(f"market={result.market}")
        lines.append(f"ghost_rows={len(g_rows)}")
        lines.append("")
        lines.append("scenario_expectancy:")
        for sc, rows_in in sorted(
            scen_groups.items(),
            key=lambda kv: mean(float(x.get("ghost_final_pnl", 0.0)) for x in kv[1]) if kv[1] else -1e18,
            reverse=True,
        ):
            exp = mean(float(x.get("ghost_final_pnl", 0.0)) for x in rows_in) if rows_in else 0.0
            tp1_rate = sum(int(x.get("tp1_hit", 0)) for x in rows_in) / max(1, len(rows_in))
            lines.append(f"  {sc}: count={len(rows_in)} expectancy={exp:.6f} tp1_hit_rate={tp1_rate:.4f}")
        lines.append("")
        lines.append("tp1_levels_overall:")
        for sc, lvl in tp1_scenarios.items():
            rows_in = [r for r in g_rows if str(r.get("scenario", "")) == sc]
            hit_rate = sum(int(r.get("tp1_hit", 0)) for r in rows_in) / max(1, len(rows_in))
            lines.append(f"  R={lvl:.2f}: count={len(rows_in)} hit_rate={hit_rate:.4f}")
        report.write_text("\n".join(lines), encoding="utf-8")
