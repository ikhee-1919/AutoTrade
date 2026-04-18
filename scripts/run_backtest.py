from __future__ import annotations

import asyncio
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from app.backtest.runner import BacktestRunner
from app.config.settings import load_settings
from app.exchange.upbit_rest import UpbitRestClient


async def main() -> None:
    settings = load_settings()
    rest = UpbitRestClient(settings.upbit_rest_base, settings.upbit_access_key, settings.upbit_secret_key)
    await rest.start()
    market = "KRW-BTC"
    raw5 = await rest.get_candles_minutes(market, unit=5, count=1000)
    raw60 = await rest.get_candles_minutes(market, unit=60, count=1000)
    await rest.close()

    map_fn = lambda r: {
        "ts": r["candle_date_time_utc"],
        "open": r["opening_price"],
        "high": r["high_price"],
        "low": r["low_price"],
        "close": r["trade_price"],
        "volume": r["candle_acc_trade_volume"],
    }
    c5 = [map_fn(x) for x in reversed(raw5)]
    c60 = [map_fn(x) for x in reversed(raw60)]

    runner = BacktestRunner(settings)
    result = runner.run(market=market, candles_5=c5, candles_60=c60)
    print(result)


if __name__ == "__main__":
    asyncio.run(main())
