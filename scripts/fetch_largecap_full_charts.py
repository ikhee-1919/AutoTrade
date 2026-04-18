from __future__ import annotations

import argparse
import asyncio
import csv
import json
import sqlite3
from datetime import datetime, timedelta, timezone
from pathlib import Path

from app.config.settings import load_settings
from app.exchange.upbit_rest import UpbitRestClient


def _parse_upbit_utc(iso_text: str) -> datetime:
    return datetime.strptime(iso_text, "%Y-%m-%dT%H:%M:%S").replace(tzinfo=timezone.utc)


def _format_upbit_to(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")


def _market_slug(market: str) -> str:
    return market.replace("-", "_")


def csv_to_sqlite(csv_path: Path, db_path: Path) -> tuple[int, str | None, str | None]:
    if db_path.exists():
        db_path.unlink()

    conn = sqlite3.connect(str(db_path))
    cur = conn.cursor()
    cur.execute(
        """
        CREATE TABLE candles (
            ts TEXT PRIMARY KEY,
            open REAL NOT NULL,
            high REAL NOT NULL,
            low REAL NOT NULL,
            close REAL NOT NULL,
            volume REAL NOT NULL
        )
        """
    )

    rows = 0
    oldest: str | None = None
    newest: str | None = None
    with csv_path.open("r", encoding="utf-8", newline="") as f:
        reader = csv.DictReader(f)
        batch: list[tuple[str, float, float, float, float, float]] = []
        for r in reader:
            ts = str(r["ts"])
            item = (
                ts,
                float(r["open"]),
                float(r["high"]),
                float(r["low"]),
                float(r["close"]),
                float(r["volume"]),
            )
            batch.append(item)
            if len(batch) >= 10_000:
                cur.executemany("INSERT OR REPLACE INTO candles VALUES (?, ?, ?, ?, ?, ?)", batch)
                conn.commit()
                rows += len(batch)
                oldest = ts if oldest is None else oldest
                newest = ts
                batch.clear()
        if batch:
            cur.executemany("INSERT OR REPLACE INTO candles VALUES (?, ?, ?, ?, ?, ?)", batch)
            conn.commit()
            rows += len(batch)
            if oldest is None:
                oldest = batch[0][0]
            newest = batch[-1][0]

    cur.execute("CREATE INDEX idx_candles_ts ON candles(ts)")
    conn.commit()
    conn.close()
    return rows, oldest, newest


async def fetch_full_market(
    rest: UpbitRestClient,
    market: str,
    unit: int,
    count: int,
    out_dir: Path,
) -> dict[str, object]:
    started = datetime.now(timezone.utc)
    slug = _market_slug(market)
    csv_path = out_dir / f"{slug}_full_{unit}m_latest_desc.csv"
    meta_path = out_dir / f"{slug}_full_{unit}m_latest_desc.meta.json"
    db_path = out_dir / f"{slug}_full_{unit}m_latest.db"

    to_cursor: str | None = None
    total_rows = 0
    request_count = 0
    newest_ts: str | None = None
    oldest_ts: str | None = None
    prev_oldest_ts: str | None = None

    with csv_path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(["ts", "open", "high", "low", "close", "volume"])

        while True:
            chunk = await rest.get_candles_minutes(
                market=market,
                unit=unit,
                count=max(1, min(200, count)),
                to=to_cursor,
            )
            request_count += 1
            if not chunk:
                break

            if newest_ts is None:
                newest_ts = str(chunk[0]["candle_date_time_utc"])
            oldest_ts = str(chunk[-1]["candle_date_time_utc"])

            for c in chunk:
                writer.writerow(
                    [
                        c["candle_date_time_utc"],
                        float(c["opening_price"]),
                        float(c["high_price"]),
                        float(c["low_price"]),
                        float(c["trade_price"]),
                        float(c["candle_acc_trade_volume"]),
                    ]
                )
            total_rows += len(chunk)

            if oldest_ts == prev_oldest_ts:
                break
            prev_oldest_ts = oldest_ts
            oldest_dt = _parse_upbit_utc(oldest_ts) - timedelta(minutes=unit)
            to_cursor = _format_upbit_to(oldest_dt)

            if request_count % 100 == 0:
                elapsed = (datetime.now(timezone.utc) - started).total_seconds()
                print(
                    f"[PROGRESS] market={market} req={request_count} rows={total_rows} "
                    f"oldest={oldest_ts} elapsed_sec={elapsed:.1f}",
                    flush=True,
                )

    sqlite_rows, sqlite_oldest, sqlite_newest = csv_to_sqlite(csv_path, db_path)

    finished = datetime.now(timezone.utc)
    meta = {
        "market": market,
        "unit": unit,
        "order": "newest_to_oldest",
        "rows": total_rows,
        "requests": request_count,
        "newest_ts": newest_ts,
        "oldest_ts": oldest_ts,
        "sqlite_rows": sqlite_rows,
        "sqlite_oldest_ts": sqlite_oldest,
        "sqlite_newest_ts": sqlite_newest,
        "started_utc": started.isoformat(),
        "finished_utc": finished.isoformat(),
        "output_csv": str(csv_path),
        "output_db": str(db_path),
    }
    meta_path.write_text(json.dumps(meta, ensure_ascii=True, indent=2), encoding="utf-8")
    print(
        f"[DONE] market={market} rows={total_rows} requests={request_count} "
        f"csv={csv_path.name} db={db_path.name}",
        flush=True,
    )
    return meta


async def main() -> None:
    parser = argparse.ArgumentParser(description="Fetch full 1m history for KRW large-cap markets.")
    parser.add_argument("--top-n", type=int, default=8, help="number of KRW markets to fetch by 24h traded value")
    parser.add_argument("--unit", type=int, default=1, help="minute unit")
    parser.add_argument("--count", type=int, default=200, help="per-request candle size, max 200")
    parser.add_argument("--out-dir", default="backtest_cache/candles_1m", help="output directory")
    parser.add_argument("--markets", default="", help="comma-separated explicit markets; overrides top-n")
    parser.add_argument("--skip-existing", action="store_true", help="skip market if full db file already exists")
    args = parser.parse_args()

    settings = load_settings()
    rest = UpbitRestClient(
        base_url=settings.upbit_rest_base,
        access_key=settings.upbit_access_key,
        secret_key=settings.upbit_secret_key,
        rate_limit_per_sec=8,
    )
    await rest.start()

    try:
        out_dir = Path(args.out_dir)
        out_dir.mkdir(parents=True, exist_ok=True)

        if args.markets.strip():
            markets = [m.strip().upper() for m in args.markets.split(",") if m.strip()]
        else:
            all_markets = await rest.get_markets(include_details=True)
            krw_markets = [m["market"] for m in all_markets if str(m.get("market", "")).startswith("KRW-")]
            tickers = await rest.get_tickers(krw_markets)
            ranked = sorted(
                tickers,
                key=lambda x: float(x.get("acc_trade_price_24h", 0.0)),
                reverse=True,
            )
            markets = [str(t["market"]) for t in ranked[: max(1, args.top_n)]]

        print(f"[MARKETS] count={len(markets)} targets={','.join(markets)}", flush=True)

        summary: list[dict[str, object]] = []
        for idx, market in enumerate(markets, start=1):
            slug = _market_slug(market)
            db_path = out_dir / f"{slug}_full_{args.unit}m_latest.db"
            if args.skip_existing and db_path.exists() and db_path.stat().st_size > 0:
                print(f"[SKIP] {idx}/{len(markets)} market={market} reason=existing_db", flush=True)
                continue
            print(f"[START] {idx}/{len(markets)} market={market}", flush=True)
            meta = await fetch_full_market(rest, market, args.unit, args.count, out_dir)
            summary.append(meta)

        summary_path = out_dir / f"largecap_full_{args.unit}m_summary_{datetime.now(timezone.utc).strftime('%Y%m%d_%H%M%S')}.json"
        summary_path.write_text(json.dumps(summary, ensure_ascii=True, indent=2), encoding="utf-8")
        print(f"[ALL_DONE] markets={len(markets)} summary={summary_path}", flush=True)
    finally:
        await rest.close()


if __name__ == "__main__":
    asyncio.run(main())
