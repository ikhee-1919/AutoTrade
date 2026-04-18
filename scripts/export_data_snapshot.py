from __future__ import annotations

import asyncio
import csv
import json
from datetime import datetime, timezone
from pathlib import Path
import sys
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from app.config.settings import load_settings
from app.exchange.upbit_rest import UpbitRestClient
from app.storage.memory_store import MemoryStore, SnapshotDigest
from app.utils.logger import setup_logger


def _safe_float(v: Any) -> float:
    try:
        return float(v)
    except Exception:
        return 0.0


def _write_csv(path: Path, rows: list[dict[str, Any]], fieldnames: list[str]) -> None:
    with path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        for row in rows:
            writer.writerow({k: row.get(k) for k in fieldnames})


def _to_local_time(iso_ts: str) -> str:
    try:
        dt = datetime.fromisoformat(iso_ts.replace("Z", "+00:00"))
        return dt.astimezone().strftime("%Y-%m-%d %H:%M:%S %Z")
    except Exception:
        return iso_ts


async def main() -> None:
    settings = load_settings()
    setup_logger(settings.log_level, settings.log_json)

    now = datetime.now(timezone.utc)
    stamp = now.strftime("%Y%m%d_%H%M%S")
    out_dir = Path("reports") / "snapshots" / stamp
    out_dir.mkdir(parents=True, exist_ok=True)

    rest = UpbitRestClient(settings.upbit_rest_base, settings.upbit_access_key, settings.upbit_secret_key)
    await rest.start()

    try:
        markets_raw = await rest.get_markets(include_details=True)
        prefixes = tuple(f"{m}-" for m in settings.markets)
        watch_markets = [m["market"] for m in markets_raw if m.get("market", "").startswith(prefixes)]
        if settings.max_watch_count > 0:
            watch_markets = watch_markets[: settings.max_watch_count]

        tickers = await rest.get_tickers(watch_markets)
        ticker_rows: list[dict[str, Any]] = []
        for t in tickers:
            ticker_rows.append(
                {
                    "market": t.get("market", ""),
                    "trade_price": _safe_float(t.get("trade_price")),
                    "signed_change_rate": _safe_float(t.get("signed_change_rate")),
                    "acc_trade_price_24h": _safe_float(t.get("acc_trade_price_24h")),
                    "acc_trade_volume_24h": _safe_float(t.get("acc_trade_volume_24h")),
                    "high_price": _safe_float(t.get("high_price")),
                    "low_price": _safe_float(t.get("low_price")),
                }
            )
        ticker_rows.sort(key=lambda x: x["acc_trade_price_24h"], reverse=True)

        top_candidates = ticker_rows[:30]

        candle_rows: list[dict[str, Any]] = []
        for row in top_candidates[:10]:
            market = row["market"]
            candles = await rest.get_candles_minutes(market, unit=5, count=12)
            if not candles:
                continue
            latest = candles[0]
            earliest = candles[-1]
            latest_price = _safe_float(latest.get("trade_price"))
            base_price = _safe_float(earliest.get("trade_price"))
            change_1h = 0.0 if base_price <= 0 else (latest_price - base_price) / base_price
            candle_rows.append(
                {
                    "market": market,
                    "latest_price": latest_price,
                    "change_1h": change_1h,
                    "recent_volume": _safe_float(latest.get("candle_acc_trade_volume")),
                }
            )

        accounts: list[dict[str, Any]] = []
        open_orders: list[dict[str, Any]] = []
        if settings.upbit_access_key and settings.upbit_secret_key:
            try:
                accounts = await rest.get_accounts()
                open_orders = await rest.get_open_orders()
            except Exception as exc:  # noqa: BLE001
                accounts = [{"error": str(exc)}]

        _write_csv(
            out_dir / "market_overview.csv",
            ticker_rows,
            [
                "market",
                "trade_price",
                "signed_change_rate",
                "acc_trade_price_24h",
                "acc_trade_volume_24h",
                "high_price",
                "low_price",
            ],
        )
        _write_csv(
            out_dir / "top_candidates.csv",
            top_candidates,
            [
                "market",
                "trade_price",
                "signed_change_rate",
                "acc_trade_price_24h",
                "acc_trade_volume_24h",
                "high_price",
                "low_price",
            ],
        )
        _write_csv(
            out_dir / "top_candidates_1h_context.csv",
            candle_rows,
            ["market", "latest_price", "change_1h", "recent_volume"],
        )

        (out_dir / "accounts.json").write_text(
            json.dumps(accounts, ensure_ascii=False, indent=2), encoding="utf-8"
        )
        (out_dir / "open_orders.json").write_text(
            json.dumps(open_orders, ensure_ascii=False, indent=2), encoding="utf-8"
        )

        summary_lines = [
            f"# Snapshot Report ({stamp})",
            "",
            f"- Generated at: `{_to_local_time(now.isoformat())}`",
            f"- Mode: `{settings.mode}`",
            f"- Watch markets: `{','.join(settings.markets)}`",
            f"- Universe size: `{len(watch_markets)}`",
            f"- Ticker rows: `{len(ticker_rows)}`",
            f"- Account assets: `{len(accounts)}`",
            f"- Open orders: `{len(open_orders)}`",
            "",
            "## Top 10 by 24h Trade Value",
            "",
            "| Market | Price | Change(24h) | TradeValue(24h) |",
            "|---|---:|---:|---:|",
        ]
        for row in top_candidates[:10]:
            summary_lines.append(
                f"| {row['market']} | {row['trade_price']:.4f} | {row['signed_change_rate']:.2%} | {row['acc_trade_price_24h']:.0f} |"
            )

        (out_dir / "summary.md").write_text("\n".join(summary_lines), encoding="utf-8")

        memory = MemoryStore()
        memory_payload = memory.update_from_digest(
            SnapshotDigest(
                snapshot_dir=str(out_dir),
                market_count=len(ticker_rows),
                top_markets=[r["market"] for r in top_candidates[:10]],
                account_count=len(accounts),
            )
        )

        print(f"snapshot_dir={out_dir}")
        print("files=")
        for p in sorted(out_dir.glob("*")):
            print(f" - {p}")
        print(f"memory_file={memory.path}")
        print(f"memory_last_updated={memory_payload['last_updated']}")

    finally:
        await rest.close()


if __name__ == "__main__":
    asyncio.run(main())
