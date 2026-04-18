from __future__ import annotations

import asyncio
import time
from collections import deque


class AsyncRateLimiter:
    def __init__(self, max_calls: int, period_sec: float) -> None:
        self.max_calls = max_calls
        self.period_sec = period_sec
        self._calls: deque[float] = deque()
        self._lock = asyncio.Lock()

    async def acquire(self) -> None:
        async with self._lock:
            now = time.monotonic()
            while self._calls and (now - self._calls[0]) > self.period_sec:
                self._calls.popleft()
            if len(self._calls) >= self.max_calls:
                sleep_for = self.period_sec - (now - self._calls[0])
                if sleep_for > 0:
                    await asyncio.sleep(sleep_for)
            self._calls.append(time.monotonic())
