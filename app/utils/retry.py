from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from typing import TypeVar

T = TypeVar("T")


async def with_retry(
    func: Callable[[], Awaitable[T]],
    retries: int = 3,
    base_delay_sec: float = 0.5,
    max_delay_sec: float = 5.0,
) -> T:
    last_exc: Exception | None = None
    for attempt in range(retries):
        try:
            return await func()
        except Exception as exc:  # noqa: BLE001
            last_exc = exc
            if attempt == retries - 1:
                break
            delay = min(max_delay_sec, base_delay_sec * (2**attempt))
            await asyncio.sleep(delay)
    assert last_exc is not None
    raise last_exc
