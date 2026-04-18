from __future__ import annotations

import asyncio

from app.config.settings import Settings
from app.execution.order_manager import OrderManager
from app.storage.db import SQLiteStorage
from app.storage.repository import Repository


def test_dry_run_order_creation() -> None:
    settings = Settings(mode="dry-run")
    db = SQLiteStorage(":memory:")
    db.init_schema()
    repo = Repository(db)
    class DummyRest:
        async def get_orders_chance(self, market: str) -> dict:
            return {"market": market}

        async def create_order(self, payload: dict) -> dict:
            raise AssertionError("create_order must not be called in dry-run")

    rest = DummyRest()

    async def run() -> None:
        order_mgr = OrderManager(settings, rest, repo)  # type: ignore[arg-type]
        created = await order_mgr.place_order(
            market="KRW-BTC",
            side="bid",
            ord_type="limit",
            volume=0.001,
            price=100000000,
        )
        assert created.get("dry_run") is True

    asyncio.run(run())
