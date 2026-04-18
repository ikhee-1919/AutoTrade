from __future__ import annotations

from app.storage.db import SQLiteStorage
from app.storage.repository import Repository


def test_runtime_state_recovery_roundtrip() -> None:
    db = SQLiteStorage(":memory:")
    db.init_schema()
    repo = Repository(db)
    db.upsert_state("engine", {"candidates": ["KRW-BTC", "KRW-ETH"]})
    loaded = db.get_state("engine")
    assert loaded is not None
    assert loaded["candidates"][0] == "KRW-BTC"
