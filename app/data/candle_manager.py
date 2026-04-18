from __future__ import annotations

from collections import defaultdict, deque
from typing import Any


class CandleManager:
    def __init__(self, maxlen: int = 500) -> None:
        self._candles: dict[tuple[str, int], deque[dict[str, Any]]] = defaultdict(lambda: deque(maxlen=maxlen))

    def bootstrap(self, market: str, timeframe: int, candles: list[dict[str, Any]]) -> None:
        key = (market, timeframe)
        self._candles[key].clear()
        for c in candles:
            self._candles[key].append(c)

    def update_incremental(self, market: str, timeframe: int, candle: dict[str, Any]) -> None:
        key = (market, timeframe)
        bucket = self._candles[key]
        if bucket and bucket[-1]["ts"] == candle["ts"]:
            bucket[-1] = candle
        else:
            bucket.append(candle)

    def get(self, market: str, timeframe: int, limit: int | None = None) -> list[dict[str, Any]]:
        key = (market, timeframe)
        data = list(self._candles[key])
        if limit is None:
            return data
        return data[-limit:]
