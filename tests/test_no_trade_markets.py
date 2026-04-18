from __future__ import annotations

import asyncio

from app.config.settings import Settings
from app.execution.order_manager import OrderManager
from app.storage.db import SQLiteStorage
from app.storage.repository import Repository


def test_no_trade_market_blocks_order_even_if_live_enabled() -> None:
    settings = Settings(
        mode="live",
        live_confirm=True,
        live_phrase_input="I_UNDERSTAND_LIVE_TRADING_RISK",
        no_trade_markets=["KRW-BTC", "KRW-ETH", "KRW-DOGE"],
        upbit_access_key="ak",
        upbit_secret_key="sk",
    )

    db = SQLiteStorage(":memory:")
    db.init_schema()
    repo = Repository(db)

    class DummyRest:
        async def create_order(self, payload: dict) -> dict:
            raise AssertionError("create_order must not be called for no_trade_market")

        async def get_orders_chance(self, market: str) -> dict:
            raise AssertionError("get_orders_chance must not be called for no_trade_market")

    async def run() -> None:
        om = OrderManager(settings, DummyRest(), repo)  # type: ignore[arg-type]
        result = await om.place_order(
            market="KRW-BTC",
            side="bid",
            ord_type="limit",
            volume=0.01,
            price=1000,
        )
        assert result["state"] == "blocked"
        assert result["reason"] == "no_trade_market"

    asyncio.run(run())
