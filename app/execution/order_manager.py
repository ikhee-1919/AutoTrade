from __future__ import annotations

import logging
import uuid
from datetime import datetime, timezone
from typing import Any

from app.config.settings import Settings
from app.exchange.upbit_rest import UpbitRestClient
from app.storage.repository import Repository

logger = logging.getLogger(__name__)


class OrderManager:
    def __init__(self, settings: Settings, rest: UpbitRestClient, repository: Repository) -> None:
        self.settings = settings
        self.rest = rest
        self.repository = repository
        self.open_orders: dict[str, dict[str, Any]] = {}

    @staticmethod
    def calc_quantity(order_budget_krw: float, price: float, fee_rate: float = 0.0005, slippage_buffer: float = 0.001) -> float:
        gross = order_budget_krw * (1 - fee_rate - slippage_buffer)
        if price <= 0:
            return 0.0
        return max(gross / price, 0.0)

    def has_open_order(self, market: str) -> bool:
        return any(o.get("market") == market and o.get("state") in {"wait", "watch"} for o in self.open_orders.values())

    async def sync_open_orders(self) -> None:
        if not self.settings.upbit_access_key or not self.settings.upbit_secret_key:
            return
        orders = await self.rest.get_open_orders()
        self.open_orders = {o.get("identifier", o.get("uuid", "")): o for o in orders if (o.get("identifier") or o.get("uuid"))}

    async def place_order(
        self,
        market: str,
        side: str,
        ord_type: str,
        volume: float | None,
        price: float | None,
        time_in_force: str | None = None,
        post_only: bool = False,
        smp_type: str | None = None,
        test_only: bool = False,
    ) -> dict[str, Any]:
        identifier = f"{market}-{side}-{uuid.uuid4().hex[:12]}"
        if market in set(self.settings.no_trade_markets):
            blocked = {
                "identifier": identifier,
                "market": market,
                "side": side,
                "ord_type": ord_type,
                "state": "blocked",
                "reason": "no_trade_market",
                "created_at": datetime.now(timezone.utc).isoformat(),
                "dry_run": True,
            }
            self.repository.save_order(blocked)
            logger.info("order_blocked_no_trade_market", extra={"market": market, "side": side, "identifier": identifier})
            return blocked

        payload: dict[str, Any] = {
            "market": market,
            "side": side,
            "ord_type": ord_type,
            "identifier": identifier,
        }
        if volume is not None:
            payload["volume"] = f"{volume:.8f}"
        if price is not None:
            payload["price"] = f"{price:.8f}"
        if time_in_force:
            payload["time_in_force"] = time_in_force
        if post_only:
            payload["post_only"] = "true"
        if smp_type:
            payload["smp_type"] = smp_type

        if self.settings.mode == "dry-run" or test_only or not self.settings.is_live_enabled:
            simulated = {
                **payload,
                "uuid": f"sim-{uuid.uuid4().hex[:10]}",
                "state": "wait",
                "created_at": datetime.now(timezone.utc).isoformat(),
                "dry_run": True,
            }
            self.repository.save_order(simulated)
            self.open_orders[identifier] = simulated
            logger.info("dry_run_order_created", extra={"market": market, "side": side, "identifier": identifier})
            return simulated

        await self.rest.get_orders_chance(market)
        response = await self.rest.create_order(payload)
        self.repository.save_order(response)
        self.open_orders[identifier] = response
        logger.info("live_order_created", extra={"market": market, "side": side, "identifier": identifier})
        return response

    async def cancel_stale_orders(self, stale_seconds: int = 180) -> None:
        now = datetime.now(timezone.utc).timestamp()
        for identifier, order in list(self.open_orders.items()):
            state = order.get("state", "")
            if state not in {"wait", "watch"}:
                continue
            created_at = order.get("created_at")
            if not created_at:
                continue
            try:
                created_ts = datetime.fromisoformat(created_at.replace("Z", "+00:00")).timestamp()
            except Exception:
                continue
            if now - created_ts < stale_seconds:
                continue

            if str(order.get("dry_run", False)).lower() == "true" or self.settings.mode == "dry-run":
                order["state"] = "cancel"
                self.repository.update_order_state(identifier, "cancel")
                self.open_orders.pop(identifier, None)
                logger.info("dry_run_stale_order_cancelled", extra={"identifier": identifier})
            else:
                uuid_value = order.get("uuid")
                if uuid_value:
                    await self.rest.cancel_order(uuid_value)
                    self.repository.update_order_state(identifier, "cancel")
                    self.open_orders.pop(identifier, None)
                    logger.info("live_stale_order_cancelled", extra={"identifier": identifier})
