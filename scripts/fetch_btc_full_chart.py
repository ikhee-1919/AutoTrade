from __future__ import annotations

import argparse
import asyncio
import csv
import json
from datetime import datetime, timedelta, timezone
from pathlib import Path

from app.config.settings import load_settings
from app.exchange.upbit_rest import UpbitRestClient


def _parse_upbit_utc(iso_text: str) -> datetime:
    return datetime.strptime(iso_text, "%Y-%m-%dT%H:%M:%S").replace(tzinfo=timezone.utc)


def _format_upbit_to(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")


async def main() -> None:
    parser = argparse.ArgumentParser(description="Fetch full KRW-BTC minute candles until API history ends.")
    parser.add_argument("--market", default="KRW-BTC")
    parser.add_argument("--unit", type=int, default=1, help="minute unit (1,3,5,10,15,30,60,240)")
    parser.add_argument("--count", type=int, default=200, help="per request size, max 200")
    parser.add_argument("--output", default="backtest_cache/candles_1m/KRW_BTC_full_1m_latest_desc.csv")
    parser.add_argument("--meta-output", default="backtest_cache/candles_1m/KRW_BTC_full_1m_latest_desc.meta.json")
    parser.add_argument("--max-requests", type=int, default=0, help="0 means unlimited")
    args = parser.parse_args()

    settings = load_settings()
    rest = UpbitRestClient(
        base_url=settings.upbit_rest_base,
        access_key=settings.upbit_access_key,
        secret_key=settings.upbit_secret_key,
        rate_limit_per_sec=8,
    )
    await rest.start()

    output_path = Path(args.output)
    output_path.parent.mkdir(parents=True, exist_ok=True)

    to_cursor: str | None = None
    total_rows = 0
    request_count = 0
    newest_ts: str | None = None
    oldest_ts: str | None = None
    prev_oldest_ts: str | None = None

    started = datetime.now(timezone.utc)
    with output_path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(["ts", "open", "high", "low", "close", "volume"])

        try:
            while True:
                if args.max_requests > 0 and request_count >= args.max_requests:
                    break

                chunk = await rest.get_candles_minutes(
                    market=args.market,
                    unit=args.unit,
                    count=max(1, min(200, args.count)),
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

                oldest_dt = _parse_upbit_utc(oldest_ts) - timedelta(minutes=args.unit)
                to_cursor = _format_upbit_to(oldest_dt)

                if request_count % 100 == 0:
                    elapsed = (datetime.now(timezone.utc) - started).total_seconds()
                    print(
                        f"[PROGRESS] req={request_count} rows={total_rows} "
                        f"oldest={oldest_ts} elapsed_sec={elapsed:.1f}",
                        flush=True,
                    )
        finally:
            await rest.close()

    finished = datetime.now(timezone.utc)
    meta = {
        "market": args.market,
        "unit": args.unit,
        "order": "newest_to_oldest",
        "rows": total_rows,
        "requests": request_count,
        "newest_ts": newest_ts,
        "oldest_ts": oldest_ts,
        "started_utc": started.isoformat(),
        "finished_utc": finished.isoformat(),
        "output_csv": str(output_path),
    }
    Path(args.meta_output).write_text(json.dumps(meta, ensure_ascii=True, indent=2), encoding="utf-8")
    print(
        f"[DONE] rows={total_rows} requests={request_count} newest={newest_ts} oldest={oldest_ts}\n"
        f"csv={output_path}\nmeta={args.meta_output}",
        flush=True,
    )


if __name__ == "__main__":
    asyncio.run(main())
