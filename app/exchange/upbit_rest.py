from __future__ import annotations

import logging
import ssl
from typing import Any
from urllib.parse import urljoin

import aiohttp

from app.exchange.auth import generate_jwt
from app.utils.rate_limiter import AsyncRateLimiter
from app.utils.retry import with_retry
from app.utils.security import sanitize_payload

logger = logging.getLogger(__name__)


class UpbitRestClient:
    def __init__(
        self,
        base_url: str,
        access_key: str,
        secret_key: str,
        rate_limit_per_sec: int = 8,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.access_key = access_key
        self.secret_key = secret_key
        self._limiter = AsyncRateLimiter(rate_limit_per_sec, 1.0)
        self._session: aiohttp.ClientSession | None = None

    async def start(self) -> None:
        if self._session is None:
            timeout = aiohttp.ClientTimeout(total=15)
            connector: aiohttp.TCPConnector | None = None
            try:
                import certifi

                ssl_ctx = ssl.create_default_context(cafile=certifi.where())
                connector = aiohttp.TCPConnector(ssl=ssl_ctx)
            except Exception:
                connector = None
            self._session = aiohttp.ClientSession(timeout=timeout, connector=connector)

    async def close(self) -> None:
        if self._session is not None:
            await self._session.close()
            self._session = None

    async def _request(
        self,
        method: str,
        path: str,
        params: dict[str, Any] | None = None,
        private: bool = False,
    ) -> Any:
        assert self._session is not None, "REST client must be started first"

        async def do_call() -> Any:
            await self._limiter.acquire()
            headers: dict[str, str] = {"Accept": "application/json"}
            request_params = {k: str(v) for k, v in (params or {}).items() if v is not None}
            if private:
                token = generate_jwt(self.access_key, self.secret_key, request_params)
                headers["Authorization"] = f"Bearer {token}"

            url = urljoin(f"{self.base_url}/", path.lstrip("/"))
            async with self._session.request(method, url, params=request_params, headers=headers) as resp:
                text = await resp.text()
                if resp.status >= 400:
                    logger.warning(
                        "upbit_rest_error",
                        extra={
                            "status": resp.status,
                            "path": path,
                            "params": sanitize_payload(request_params),
                            "body": text[:300],
                        },
                    )
                    resp.raise_for_status()
                if not text:
                    return None
                ctype = resp.headers.get("Content-Type", "")
                if "application/json" in ctype:
                    return await resp.json()
                return text

        return await with_retry(do_call, retries=3)

    async def get_markets(self, include_details: bool = True) -> list[dict[str, Any]]:
        return await self._request("GET", "/v1/market/all", {"isDetails": str(include_details).lower()})

    async def get_tickers(self, markets: list[str]) -> list[dict[str, Any]]:
        if not markets:
            return []
        return await self._request("GET", "/v1/ticker", {"markets": ",".join(markets)})

    async def get_candles_minutes(
        self,
        market: str,
        unit: int = 5,
        count: int = 200,
        to: str | None = None,
    ) -> list[dict[str, Any]]:
        params: dict[str, Any] = {"market": market, "count": count}
        if to:
            params["to"] = to
        return await self._request("GET", f"/v1/candles/minutes/{unit}", params)

    async def get_accounts(self) -> list[dict[str, Any]]:
        return await self._request("GET", "/v1/accounts", private=True)

    async def get_orders_chance(self, market: str) -> dict[str, Any]:
        return await self._request("GET", "/v1/orders/chance", {"market": market}, private=True)

    async def get_open_orders(self, market: str | None = None) -> list[dict[str, Any]]:
        params = {"state": "wait"}
        if market:
            params["market"] = market
        return await self._request("GET", "/v1/orders", params, private=True)

    async def create_order(self, payload: dict[str, Any]) -> dict[str, Any]:
        # Upbit creates order via POST /v1/orders with query params.
        return await self._request("POST", "/v1/orders", payload, private=True)

    async def cancel_order(self, uuid_value: str) -> dict[str, Any]:
        return await self._request("DELETE", "/v1/order", {"uuid": uuid_value}, private=True)

    async def get_order(self, uuid_value: str) -> dict[str, Any]:
        return await self._request("GET", "/v1/order", {"uuid": uuid_value}, private=True)

    async def test_order(self, payload: dict[str, Any]) -> dict[str, Any]:
        # This endpoint may differ by API version; this wrapper is intentionally isolated.
        return await self._request("POST", "/v1/orders/test", payload, private=True)
