from __future__ import annotations

from app.storage.memory_store import MemoryStore, SnapshotDigest


def test_memory_store_updates(tmp_path) -> None:
    path = tmp_path / "memory.json"
    store = MemoryStore(str(path))
    result = store.update_from_digest(
        SnapshotDigest(
            snapshot_dir="reports/snapshots/20260101_000000",
            market_count=10,
            top_markets=["KRW-BTC", "KRW-ETH"],
            account_count=3,
        )
    )
    assert result["last_snapshot_dir"].endswith("20260101_000000")
    assert len(result["history"]) == 1
    loaded = store.load()
    assert loaded["history"][0]["market_count"] == 10
