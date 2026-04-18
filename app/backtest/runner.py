from __future__ import annotations

import csv
from dataclasses import dataclass
from pathlib import Path
from statistics import mean
from typing import Any

from app.config.settings import Settings
from app.execution.order_manager import OrderManager
from app.risk.risk_manager import RiskManager
from app.scoring.score_engine import ScoreEngine
from app.strategy.trend_momentum_volume_score_v1 import TrendMomentumVolumeScoreV1


@dataclass(slots=True)
class BacktestResult:
    trades: int
    win_rate: float
    profit_factor: float
    mdd: float
    sharpe_like: float
    max_consecutive_losses: int
    total_return_pct: float


class BacktestRunner:
    def __init__(self, settings: Settings) -> None:
        self.settings = settings
        self.score_engine = ScoreEngine()
        self.strategy = TrendMomentumVolumeScoreV1(settings.strategy, settings.strategy.entry_score_threshold)
        self.risk_manager = RiskManager(settings.risk)

    def run(
        self,
        market: str,
        candles_5: list[dict[str, Any]],
        candles_60: list[dict[str, Any]],
        output_dir: str = "backtest_reports",
        fee_rate: float = 0.0005,
        slippage: float = 0.001,
    ) -> BacktestResult:
        equity = 1_000_000.0
        peak = equity
        max_dd = 0.0

        in_pos = False
        entry_price = 0.0
        qty = 0.0

        pnl_list: list[float] = []
        wins = 0
        losses = 0
        consec_loss = 0
        max_consec_loss = 0

        for i in range(80, min(len(candles_5), len(candles_60))):
            sub5 = candles_5[: i + 1]
            sub60 = candles_60[: i + 1]
            current_price = float(sub5[-1]["close"])

            if not in_pos:
                decision = self.score_engine.evaluate(
                    market,
                    {
                        "candles_5": sub5,
                        "candles_60": sub60,
                        "trade_buy_ratio": 0.53,
                        "orderbook_imbalance": 0.12,
                    },
                    self.strategy,
                )
                if decision.should_enter:
                    budget = self.risk_manager.calc_order_budget(equity)
                    qty = OrderManager.calc_quantity(budget, current_price, fee_rate, slippage)
                    if qty > 0:
                        entry_price = current_price * (1 + slippage)
                        in_pos = True
            else:
                ret = (current_price - entry_price) / entry_price
                take = self.settings.risk.take_profit_pct
                stop = self.settings.risk.stop_loss_pct
                should_exit = ret >= take or ret <= stop

                if should_exit:
                    exit_price = current_price * (1 - slippage)
                    gross_pnl = (exit_price - entry_price) * qty
                    fee = (entry_price * qty + exit_price * qty) * fee_rate
                    pnl = gross_pnl - fee
                    equity += pnl
                    pnl_list.append(pnl)
                    if pnl >= 0:
                        wins += 1
                        consec_loss = 0
                    else:
                        losses += 1
                        consec_loss += 1
                        max_consec_loss = max(max_consec_loss, consec_loss)
                    in_pos = False

            peak = max(peak, equity)
            dd = (peak - equity) / peak if peak > 0 else 0.0
            max_dd = max(max_dd, dd)

        total = max(1, wins + losses)
        win_rate = wins / total
        gross_profit = sum(p for p in pnl_list if p > 0)
        gross_loss = abs(sum(p for p in pnl_list if p < 0))
        profit_factor = (gross_profit / gross_loss) if gross_loss > 0 else 0.0
        avg = mean(pnl_list) if pnl_list else 0.0
        variance = mean([(p - avg) ** 2 for p in pnl_list]) if pnl_list else 0.0
        stdev = variance ** 0.5
        sharpe_like = (avg / stdev) if stdev > 0 else 0.0
        total_return_pct = (equity - 1_000_000.0) / 1_000_000.0

        result = BacktestResult(
            trades=wins + losses,
            win_rate=win_rate,
            profit_factor=profit_factor,
            mdd=max_dd,
            sharpe_like=sharpe_like,
            max_consecutive_losses=max_consec_loss,
            total_return_pct=total_return_pct,
        )

        self._save_report(market, result, output_dir)
        return result

    def _save_report(self, market: str, result: BacktestResult, output_dir: str) -> None:
        path = Path(output_dir)
        path.mkdir(parents=True, exist_ok=True)

        csv_path = path / f"{market.replace('-', '_')}_summary.csv"
        with csv_path.open("w", newline="", encoding="utf-8") as f:
            writer = csv.writer(f)
            writer.writerow(["metric", "value"])
            writer.writerow(["trades", result.trades])
            writer.writerow(["win_rate", result.win_rate])
            writer.writerow(["profit_factor", result.profit_factor])
            writer.writerow(["mdd", result.mdd])
            writer.writerow(["sharpe_like", result.sharpe_like])
            writer.writerow(["max_consecutive_losses", result.max_consecutive_losses])
            writer.writerow(["total_return_pct", result.total_return_pct])

        txt_path = path / f"{market.replace('-', '_')}_report.txt"
        txt_path.write_text(
            "\n".join(
                [
                    f"Market: {market}",
                    f"Trades: {result.trades}",
                    f"Win rate: {result.win_rate:.2%}",
                    f"Profit factor: {result.profit_factor:.2f}",
                    f"MDD: {result.mdd:.2%}",
                    f"Sharpe-like: {result.sharpe_like:.2f}",
                    f"Max consecutive losses: {result.max_consecutive_losses}",
                    f"Total return: {result.total_return_pct:.2%}",
                ]
            ),
            encoding="utf-8",
        )
