from __future__ import annotations

import argparse
import asyncio
import logging
import os

from app.backtest.runner import BacktestRunner
from app.config.settings import load_settings, validate_settings
from app.exchange.upbit_rest import UpbitRestClient
from app.trader.engine import TradingEngine
from app.utils.logger import setup_logger


async def run_backtest() -> None:
    settings = load_settings()
    validate_settings(settings)
    setup_logger(settings.log_level, settings.log_json)

    rest = UpbitRestClient(settings.upbit_rest_base, settings.upbit_access_key, settings.upbit_secret_key)
    await rest.start()
    try:
        market = "KRW-BTC"
        raw5 = await rest.get_candles_minutes(market, unit=5, count=1000)
        raw60 = await rest.get_candles_minutes(market, unit=60, count=1000)
    finally:
        await rest.close()

    def map_candle(row: dict) -> dict:
        return {
            "ts": row["candle_date_time_utc"],
            "open": row["opening_price"],
            "high": row["high_price"],
            "low": row["low_price"],
            "close": row["trade_price"],
            "volume": row["candle_acc_trade_volume"],
        }

    candles_5 = [map_candle(c) for c in reversed(raw5)]
    candles_60 = [map_candle(c) for c in reversed(raw60)]
    result = BacktestRunner(settings).run(market, candles_5, candles_60)
    logging.getLogger(__name__).info("backtest_result", extra=result.__dict__)


async def run_trader() -> None:
    settings = load_settings()
    validate_settings(settings)
    setup_logger(settings.log_level, settings.log_json)

    if settings.mode == "live" and not settings.is_live_enabled:
        logging.getLogger(__name__).error(
            "live_mode_blocked",
            extra={"reason": "LIVE_CONFIRM/LIVE_PHRASE_INPUT not satisfied"},
        )
        return

    engine = TradingEngine(settings)
    try:
        await engine.start()
    finally:
        await engine.stop()


def main() -> None:
    parser = argparse.ArgumentParser(description="Upbit algo trading system")
    parser.add_argument("--mode", choices=["dry-run", "live", "backtest"], default=None)
    args = parser.parse_args()
    if args.mode:
        os.environ["MODE"] = args.mode

    if args.mode == "backtest":
        asyncio.run(run_backtest())
        return

    # dry-run/live mode is controlled in .env; CLI mode is optional shortcut.
    asyncio.run(run_trader())


if __name__ == "__main__":
    main()
