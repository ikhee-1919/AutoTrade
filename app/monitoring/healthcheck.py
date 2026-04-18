from __future__ import annotations

import time
from dataclasses import dataclass


@dataclass(slots=True)
class HealthStatus:
    ws_alive: bool
    rest_alive: bool
    last_update_ts: float


class HealthChecker:
    def __init__(self, timeout_sec: float = 60) -> None:
        self.timeout_sec = timeout_sec
        self.last_update_ts = time.monotonic()
        self.rest_alive = True

    def mark_update(self) -> None:
        self.last_update_ts = time.monotonic()

    def set_rest_alive(self, alive: bool) -> None:
        self.rest_alive = alive

    def get_status(self) -> HealthStatus:
        ws_alive = (time.monotonic() - self.last_update_ts) <= self.timeout_sec
        return HealthStatus(ws_alive=ws_alive, rest_alive=self.rest_alive, last_update_ts=self.last_update_ts)
