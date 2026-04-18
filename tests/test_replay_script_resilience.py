from __future__ import annotations

import asyncio
import csv
import importlib.util
from pathlib import Path
from types import SimpleNamespace

from app.config.settings import Settings


def _load_script_module():
    script_path = Path(__file__).resolve().parents[1] / "scripts" / "run_minute_replay_backtest.py"
    spec = importlib.util.spec_from_file_location("run_minute_replay_backtest", script_path)
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _write_cache_csv(path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=["ts", "open", "high", "low", "close", "volume"])
        w.writeheader()
        w.writerow(
            {
                "ts": "2026-01-01T00:00:00",
                "open": 100.0,
                "high": 101.0,
                "low": 99.0,
                "close": 100.5,
                "volume": 1000.0,
            }
        )


def test_run_all_isolates_market_errors_and_writes_error_file(tmp_path, monkeypatch) -> None:
    module = _load_script_module()

    cache_dir = tmp_path / "cache"
    for market in ["KRW-BTC", "KRW-ETH", "KRW-DOGE"]:
        _write_cache_csv(cache_dir / f"{market.replace('-', '_')}_90d_latest.csv")

    class FakeRunner:
        def __init__(self, _settings):
            pass

        def run(self, market: str, **kwargs):
            if market == "KRW-DOGE":
                raise RuntimeError("doge boom")
            out = Path(kwargs["output_dir"])
            out.mkdir(parents=True, exist_ok=True)
            (out / "ok.txt").write_text("ok", encoding="utf-8")
            return SimpleNamespace(
                market=market,
                period_days=30,
                bars_1m=43200,
                trades=10,
                win_rate=0.5,
                profit_factor=1.1,
                total_return_pct=0.01,
            )

    monkeypatch.setattr(module, "MinuteReplayBacktester", FakeRunner)
    monkeypatch.setattr(module, "load_settings", lambda: Settings(mode="backtest"))
    monkeypatch.setattr(module, "setup_logger", lambda *_args, **_kwargs: None)

    output_root = tmp_path / "out"
    asyncio.run(
        module.run_all(
            markets=["KRW-BTC", "KRW-ETH", "KRW-DOGE"],
            days=90,
            output_root=str(output_root),
            start_equity=1_000_000.0,
            entry_split_first=0.4,
            entry_split_second=0.6,
            end_to_utc=None,
            cache_dir=str(cache_dir),
            refresh_cache=False,
            trading_days=30,
        )
    )

    assert (output_root / "KRW_BTC" / "ok.txt").exists()
    assert (output_root / "KRW_ETH" / "ok.txt").exists()
    err = output_root / "KRW_DOGE" / "KRW_DOGE_error.txt"
    assert err.exists()
    assert "doge boom" in err.read_text(encoding="utf-8")

