from __future__ import annotations

import asyncio
import json
import logging
import time
from collections.abc import Awaitable, Callable
from typing import Any

import websockets
from websockets.asyncio.client import ClientConnection

from app.exchange.auth import generate_jwt

logger = logging.getLogger(__name__)
MessageHandler = Callable[[dict[str, Any]], Awaitable[None]]


class UpbitWebSocketClient:
    def __init__(
        self,
        url: str,
        reconnect_base_delay: float,
        reconnect_max_delay: float,
        heartbeat_sec: float,
        stale_ws_sec: float,
        access_key: str = "",
        secret_key: str = "",
    ) -> None:
        self.url = url
        self.reconnect_base_delay = reconnect_base_delay
        self.reconnect_max_delay = reconnect_max_delay
        self.heartbeat_sec = heartbeat_sec
        self.stale_ws_sec = stale_ws_sec
        self.access_key = access_key
        self.secret_key = secret_key

        self._stop_event = asyncio.Event()
        self._last_message_at = 0.0
        self._conn: ClientConnection | None = None

    async def stop(self) -> None:
        self._stop_event.set()
        if self._conn is not None:
            await self._conn.close()

    async def run(
        self,
        subscribe_payload: list[dict[str, Any]],
        on_message: MessageHandler,
    ) -> None:
        delay = self.reconnect_base_delay
        while not self._stop_event.is_set():
            try:
                headers: dict[str, str] = {}
                if self.access_key and self.secret_key:
                    token = generate_jwt(self.access_key, self.secret_key)
                    headers["Authorization"] = f"Bearer {token}"

                async with websockets.connect(
                    self.url,
                    additional_headers=headers or None,
                    ping_interval=None,
                    close_timeout=5,
                    max_size=None,
                ) as conn:
                    self._conn = conn
                    self._last_message_at = time.monotonic()
                    await conn.send(json.dumps(subscribe_payload))
                    logger.info("ws_connected", extra={"url": self.url})
                    delay = self.reconnect_base_delay

                    heartbeat_task = asyncio.create_task(self._heartbeat())
                    try:
                        async for raw in conn:
                            self._last_message_at = time.monotonic()
                            payload = json.loads(raw)
                            await on_message(payload)
                    finally:
                        heartbeat_task.cancel()
                        await asyncio.gather(heartbeat_task, return_exceptions=True)

            except Exception as exc:  # noqa: BLE001
                logger.warning("ws_disconnected", extra={"error": str(exc), "retry_in": delay})
                await asyncio.sleep(delay)
                delay = min(self.reconnect_max_delay, delay * 2)
            finally:
                self._conn = None

    async def _heartbeat(self) -> None:
        while True:
            await asyncio.sleep(self.heartbeat_sec)
            if self._conn is None:
                return
            elapsed = time.monotonic() - self._last_message_at
            if elapsed > self.stale_ws_sec:
                logger.warning("ws_stale_detected", extra={"elapsed": elapsed})
                await self._conn.close()
                return
            try:
                pong_waiter = await self._conn.ping()
                await asyncio.wait_for(pong_waiter, timeout=5)
                logger.debug("ws_heartbeat_ok")
            except Exception:
                await self._conn.close()
                return
