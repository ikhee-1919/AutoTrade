from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any


@dataclass(slots=True)
class SnapshotDigest:
    snapshot_dir: str
    market_count: int
    top_markets: list[str]
    account_count: int


class MemoryStore:
    def __init__(self, path: str = "reports/memory/trading_memory.json") -> None:
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)

    def load(self) -> dict[str, Any]:
        if not self.path.exists():
            return {
                "last_snapshot_dir": "",
                "last_updated": "",
                "insights": [],
                "history": [],
            }
        return json.loads(self.path.read_text(encoding="utf-8"))

    def save(self, payload: dict[str, Any]) -> None:
        self.path.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")

    def update_from_digest(self, digest: SnapshotDigest) -> dict[str, Any]:
        data = self.load()
        now = datetime.now(timezone.utc).isoformat()
        insights = [
            f"Latest snapshot saved at {digest.snapshot_dir}",
            f"Tracked {digest.market_count} markets, top focus: {', '.join(digest.top_markets[:5])}",
            f"Account assets observed: {digest.account_count}",
        ]
        history_item = {
            "ts": now,
            "snapshot_dir": digest.snapshot_dir,
            "market_count": digest.market_count,
            "top_markets": digest.top_markets,
            "account_count": digest.account_count,
        }
        history = [history_item, *data.get("history", [])][:100]

        updated = {
            "last_snapshot_dir": digest.snapshot_dir,
            "last_updated": now,
            "insights": insights,
            "history": history,
        }
        self.save(updated)
        return updated
