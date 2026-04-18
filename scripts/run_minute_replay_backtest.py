from __future__ import annotations

import argparse
import asyncio
import csv
import json
import traceback
from datetime import datetime, timezone
from pathlib import Path
import time
import sys
from statistics import mean

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from app.backtest.replay import MinuteReplayBacktester, fetch_1m_candles_for_days
from app.config.settings import load_settings
from app.exchange.upbit_rest import UpbitRestClient
from app.utils.logger import setup_logger


async def run_all(
    markets: list[str],
    days: int,
    output_root: str,
    start_equity: float,
    entry_split_first: float,
    entry_split_second: float,
    end_to_utc: str | None,
    cache_dir: str,
    refresh_cache: bool,
    trading_days: int | None,
    sweep_l3_edge_relax: bool,
    sweep_l3_quality_relax: bool,
    l3_exit_exp: str,
    warmup_days: int,
    context_safety_days: int,
    enable_context_filters: bool,
) -> None:
    settings = load_settings()
    setup_logger(settings.log_level, settings.log_json)

    effective_warmup_days = (
        MinuteReplayBacktester.required_context_warmup_days(warmup_days, context_safety_days)
        if enable_context_filters
        else max(1, warmup_days)
    )
    fetch_days = days
    if trading_days is not None and trading_days > 0:
        fetch_days = max(days, trading_days + effective_warmup_days)

    cache_root = Path(cache_dir)
    cache_root.mkdir(parents=True, exist_ok=True)

    def cache_path(market: str) -> Path:
        end_tag = (end_to_utc or "latest").replace(":", "").replace("-", "")
        return cache_root / f"{market.replace('-', '_')}_{fetch_days}d_{end_tag}.csv"

    def load_cache(market: str) -> list[dict] | None:
        p = cache_path(market)
        if not p.exists():
            return None
        rows = list(csv.DictReader(p.open(encoding="utf-8")))
        return [
            {
                "ts": r["ts"],
                "open": float(r["open"]),
                "high": float(r["high"]),
                "low": float(r["low"]),
                "close": float(r["close"]),
                "volume": float(r["volume"]),
            }
            for r in rows
        ]

    def save_cache(market: str, candles: list[dict]) -> None:
        p = cache_path(market)
        with p.open("w", newline="", encoding="utf-8") as f:
            w = csv.DictWriter(f, fieldnames=["ts", "open", "high", "low", "close", "volume"])
            w.writeheader()
            for c in candles:
                w.writerow(c)

    market_data: dict[str, list[dict]] = {}
    needed = [m for m in (["KRW-BTC"] + markets) if refresh_cache or load_cache(m) is None]
    if needed:
        rest = UpbitRestClient(settings.upbit_rest_base, settings.upbit_access_key, settings.upbit_secret_key)
        await rest.start()
        try:
            for market in sorted(set(needed)):
                candles = await fetch_1m_candles_for_days(
                    rest,
                    market=market,
                    days=fetch_days,
                    end_to_utc=end_to_utc,
                )
                save_cache(market, candles)
        finally:
            await rest.close()

    for market in sorted(set(["KRW-BTC"] + markets)):
        cached = load_cache(market)
        if cached is None:
            raise RuntimeError(f"cache missing for {market}")
        market_data[market] = cached

    runner = MinuteReplayBacktester(settings)
    market_output_dirs: list[Path] = []
    for market in markets:
        out = Path(output_root) / market.replace("-", "_")
        market_output_dirs.append(out)
        started = time.perf_counter()
        print(
            f"[START] market={market} candles={len(market_data[market])} trading_days={trading_days} "
            f"fetch_days={fetch_days} warmup_days={effective_warmup_days} context_on={int(enable_context_filters)}"
        )
        try:
            result = runner.run(
                market=market,
                candles_1m=market_data[market],
                btc_candles_1m=market_data["KRW-BTC"],
                market_data_1m=market_data,
                output_dir=str(out),
                start_equity=start_equity,
                entry_splits=(entry_split_first, entry_split_second),
                trading_days=trading_days,
                warmup_days=warmup_days,
                enable_sweep_l3_edge_band=sweep_l3_edge_relax,
                enable_sweep_l3_quality_conditional=sweep_l3_quality_relax,
                l3_cautious_sweep_exit_experiment=l3_exit_exp,
                enable_context_filters=enable_context_filters,
                context_safety_days=context_safety_days,
            )
            elapsed = time.perf_counter() - started
            print(
                f"[DONE] market={result.market} elapsed_sec={elapsed:.2f} days={result.period_days} bars_1m={result.bars_1m} "
                f"trades={result.trades} win_rate={result.win_rate:.2%} pf={result.profit_factor:.2f} return={result.total_return_pct:.2%}"
            )
        except Exception as exc:
            elapsed = time.perf_counter() - started
            print(f"[ERROR] market={market} elapsed_sec={elapsed:.2f} error={exc}")
            out.mkdir(parents=True, exist_ok=True)
            error_file = out / f"{market.replace('-', '_')}_error.txt"
            error_file.write_text(
                "\n".join(
                    [
                        f"market={market}",
                        f"elapsed_sec={elapsed:.2f}",
                        f"error={exc}",
                        "",
                        traceback.format_exc(),
                    ]
                ),
                encoding="utf-8",
            )

    # Aggregate ghost files to run-root level.
    all_ghost_rows: list[dict[str, str]] = []
    for out in market_output_dirs:
        p = out / "ghost_exit_trade_level.csv"
        if not p.exists():
            continue
        with p.open(encoding="utf-8") as f:
            all_ghost_rows.extend(list(csv.DictReader(f)))

    if all_ghost_rows:
        root = Path(output_root)
        ghost_trade_csv = root / "ghost_exit_trade_level.csv"
        cols = list(all_ghost_rows[0].keys())
        with ghost_trade_csv.open("w", newline="", encoding="utf-8") as f:
            w = csv.DictWriter(f, fieldnames=cols)
            w.writeheader()
            for r in all_ghost_rows:
                w.writerow(r)

        tp1_map = {
            "ghost_tp1_0p20R": 0.20,
            "ghost_tp1_0p25R": 0.25,
            "ghost_tp1_0p30R": 0.30,
            "ghost_tp1_0p35R": 0.35,
            "ghost_tp1_0p40R": 0.40,
            "ghost_tp1_0p50R": 0.50,
        }
        curve_csv = root / "ghost_tp1_hit_curve.csv"
        groups: dict[tuple[str, str, str, str, str], list[dict[str, str]]] = {}
        for r in all_ghost_rows:
            sc = r.get("scenario", "")
            if sc not in tp1_map:
                continue
            key = (
                r.get("regime", ""),
                r.get("liquidity_class", ""),
                r.get("setup_type", ""),
                r.get("volatility_bucket", ""),
                sc,
            )
            groups.setdefault(key, []).append(r)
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
            for (reg, liq, setup, vol, sc), rows_in in sorted(groups.items()):
                hit = sum(int(r.get("tp1_hit", "0")) for r in rows_in) / max(1, len(rows_in))
                avg_mfe = mean(float(r.get("actual_mfe_r", "0")) for r in rows_in)
                avg_mae = mean(float(r.get("actual_mae_r", "0")) for r in rows_in)
                w.writerow([reg, liq, setup, vol, tp1_map[sc], len(rows_in), hit, avg_mfe, avg_mae])

        decay_csv = root / "ghost_decay_vs_full_exit.csv"
        full_by_trade = {
            r.get("trade_id", ""): r
            for r in all_ghost_rows
            if r.get("scenario", "") == "ghost_no_tp_full_hold"
        }
        decay_rows = [
            r
            for r in all_ghost_rows
            if r.get("scenario", "").startswith("ghost_decay_partial")
            or r.get("scenario", "").startswith("ghost_L3_decay")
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
                tid = r.get("trade_id", "")
                full = full_by_trade.get(tid, {})
                pnl = float(r.get("ghost_final_pnl", "0"))
                full_pnl = float(full.get("ghost_final_pnl", "0"))
                w.writerow(
                    [
                        tid,
                        r.get("market", ""),
                        r.get("liquidity_class", ""),
                        r.get("regime", ""),
                        r.get("setup_type", ""),
                        r.get("scenario", ""),
                        int(r.get("partial_reduction_applied", "0")),
                        pnl,
                        full_pnl,
                        pnl - full_pnl,
                        int(r.get("tp1_hit", "0")),
                        int(r.get("stop_hit", "0")),
                        int(r.get("structure_exit", "0")),
                        int(r.get("fail_fast", "0")),
                        int(r.get("be_hit", "0")),
                    ]
                )

        liq_csv = root / "liquidity_exit_compare.csv"
        liq_groups: dict[tuple[str, str], list[dict[str, str]]] = {}
        for r in all_ghost_rows:
            key = (r.get("liquidity_class", ""), r.get("scenario", ""))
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
            for (liq, sc), rows_in in sorted(liq_groups.items()):
                hit_rate = sum(int(r.get("tp1_hit", "0")) for r in rows_in) / max(1, len(rows_in))
                avg_pnl = mean(float(r.get("ghost_final_pnl", "0")) for r in rows_in)
                avg_hold = mean(float(r.get("ghost_hold_bars", "0")) for r in rows_in)
                avg_mfe = mean(float(r.get("ghost_mfe_r", "0")) for r in rows_in)
                avg_mae = mean(float(r.get("ghost_mae_r", "0")) for r in rows_in)
                avg_ff = mean(int(r.get("fail_fast", "0")) for r in rows_in)
                w.writerow([liq, sc, len(rows_in), hit_rate, avg_pnl, avg_hold, avg_mfe, avg_mae, avg_ff])

        report_txt = root / "exit_geometry_report.txt"
        scen_groups: dict[str, list[dict[str, str]]] = {}
        for r in all_ghost_rows:
            scen_groups.setdefault(r.get("scenario", ""), []).append(r)
        lines: list[str] = []
        lines.append(f"markets={','.join(markets)}")
        lines.append(f"ghost_rows={len(all_ghost_rows)}")
        lines.append("")
        lines.append("scenario_expectancy:")
        ordered = sorted(
            scen_groups.items(),
            key=lambda kv: mean(float(x.get("ghost_final_pnl", "0")) for x in kv[1]) if kv[1] else -1e18,
            reverse=True,
        )
        for sc, rows_in in ordered:
            exp = mean(float(x.get("ghost_final_pnl", "0")) for x in rows_in) if rows_in else 0.0
            tp1_rate = sum(int(x.get("tp1_hit", "0")) for x in rows_in) / max(1, len(rows_in))
            lines.append(f"  {sc}: count={len(rows_in)} expectancy={exp:.6f} tp1_hit_rate={tp1_rate:.4f}")
        lines.append("")
        lines.append("tp1_levels_overall:")
        for sc, lvl in tp1_map.items():
            rows_in = [r for r in all_ghost_rows if r.get("scenario", "") == sc]
            hit = sum(int(r.get("tp1_hit", "0")) for r in rows_in) / max(1, len(rows_in))
            lines.append(f"  R={lvl:.2f}: count={len(rows_in)} hit_rate={hit:.4f}")
        report_txt.write_text("\n".join(lines), encoding="utf-8")

        print(
            f"[GHOST] aggregated rows={len(all_ghost_rows)} files="
            f"{json.dumps([str(ghost_trade_csv), str(curve_csv), str(decay_csv), str(liq_csv), str(report_txt)])}"
        )


def main() -> None:
    parser = argparse.ArgumentParser(description="3-month 1m replay backtest")
    parser.add_argument("--markets", default="KRW-BTC", help="comma-separated markets, e.g. KRW-BTC,KRW-ETH,KRW-DOGE")
    parser.add_argument("--days", type=int, default=90, help="how many days of 1m candles")
    parser.add_argument("--output-dir", default="backtest_reports/replay", help="where to save reports")
    parser.add_argument("--start-equity", type=float, default=1_000_000.0, help="starting equity (KRW)")
    parser.add_argument("--entry-split-first", type=float, default=0.4, help="first entry fraction of equity")
    parser.add_argument("--entry-split-second", type=float, default=0.6, help="second entry fraction of equity")
    parser.add_argument("--end-utc", default=None, help="end time in UTC, e.g. 2026-03-31T23:59:00")
    parser.add_argument("--cache-dir", default="backtest_cache/candles_1m", help="local cache dir for 1m candles")
    parser.add_argument("--refresh-cache", action="store_true", help="force refetch even if local cache exists")
    parser.add_argument("--trading-days", type=int, default=None, help="trade only last N days from fetched data")
    parser.add_argument("--warmup-days", type=int, default=15, help="base warmup days before auto-extension")
    parser.add_argument("--context-safety-days", type=int, default=10, help="extra safety days for context lookback")
    parser.add_argument(
        "--disable-context-filters",
        action="store_true",
        help="disable context-driven filters and warmup auto-extension",
    )
    parser.add_argument(
        "--sweep-l3-edge-relax",
        action="store_true",
        help="experiment: relax edge gate only for sweep_reclaim + L3 via reduced-size band",
    )
    parser.add_argument(
        "--sweep-l3-quality-relax",
        action="store_true",
        help="experiment: conditionally relax quality-ratio gate only for sweep_reclaim + L3 when execution efficiency is good",
    )
    parser.add_argument(
        "--l3-exit-exp",
        default="baseline",
        choices=["baseline", "B1", "B2", "B3"],
        help="L3+cautious+sweep_reclaim exit experiment mode",
    )
    args = parser.parse_args()

    stamp = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
    base_out = Path(args.output_dir) / stamp
    base_out.mkdir(parents=True, exist_ok=True)

    markets = [m.strip() for m in args.markets.split(",") if m.strip()]
    asyncio.run(
        run_all(
            markets=markets,
            days=args.days,
            output_root=str(base_out),
            start_equity=args.start_equity,
            entry_split_first=args.entry_split_first,
            entry_split_second=args.entry_split_second,
            end_to_utc=args.end_utc,
            cache_dir=args.cache_dir,
            refresh_cache=args.refresh_cache,
            trading_days=args.trading_days,
            sweep_l3_edge_relax=args.sweep_l3_edge_relax,
            sweep_l3_quality_relax=args.sweep_l3_quality_relax,
            l3_exit_exp=args.l3_exit_exp,
            warmup_days=args.warmup_days,
            context_safety_days=args.context_safety_days,
            enable_context_filters=not args.disable_context_filters,
        )
    )


if __name__ == "__main__":
    main()
