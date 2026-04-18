from __future__ import annotations

import asyncio
import logging
import uuid
from datetime import datetime, timezone
from typing import Any

from app.config.settings import Settings
from app.data.candle_manager import CandleManager
from app.data.market_scanner import MarketScanner
from app.data.orderbook_manager import OrderbookManager
from app.execution.order_manager import OrderManager
from app.execution.position_manager import PositionManager
from app.exchange.upbit_rest import UpbitRestClient
from app.exchange.upbit_ws import UpbitWebSocketClient
from app.monitoring.healthcheck import HealthChecker
from app.risk.risk_manager import RiskManager
from app.scoring.score_engine import ScoreEngine
from app.storage.db import SQLiteStorage
from app.storage.repository import Repository
from app.strategy.regime_router import RegimeRouterStrategy, RegimeSnapshot
from app.utils.indicators import ema

logger = logging.getLogger(__name__)


class TradingEngine:
    def __init__(self, settings: Settings) -> None:
        self.settings = settings

        self.db = SQLiteStorage(settings.db_path)
        self.db.init_schema()
        self.repository = Repository(self.db)

        self.rest = UpbitRestClient(
            base_url=settings.upbit_rest_base,
            access_key=settings.upbit_access_key,
            secret_key=settings.upbit_secret_key,
        )
        self.public_ws = UpbitWebSocketClient(
            url=settings.upbit_ws_public_url,
            reconnect_base_delay=settings.reconnect.base_delay_sec,
            reconnect_max_delay=settings.reconnect.max_delay_sec,
            heartbeat_sec=settings.reconnect.heartbeat_sec,
            stale_ws_sec=settings.reconnect.stale_ws_sec,
        )
        self.private_ws = UpbitWebSocketClient(
            url=settings.upbit_ws_private_url,
            reconnect_base_delay=settings.reconnect.base_delay_sec,
            reconnect_max_delay=settings.reconnect.max_delay_sec,
            heartbeat_sec=settings.reconnect.heartbeat_sec,
            stale_ws_sec=settings.reconnect.stale_ws_sec,
            access_key=settings.upbit_access_key,
            secret_key=settings.upbit_secret_key,
        )

        self.market_scanner = MarketScanner(settings.candidate_limit)
        self.candle_manager = CandleManager(maxlen=1000)
        self.orderbook_manager = OrderbookManager()
        self.score_engine = ScoreEngine()
        self.strategy = RegimeRouterStrategy(settings.strategy)
        self.risk_manager = RiskManager(settings.risk)
        self.health = HealthChecker(timeout_sec=max(60, int(settings.reconnect.stale_ws_sec * 2)))
        self.position_manager = PositionManager(self.repository)
        self.order_manager = OrderManager(settings, self.rest, self.repository)

        self.markets: list[str] = []
        self.market_blocked: dict[str, bool] = {}
        self.candidates: set[str] = set()
        self.latest_tickers: dict[str, dict[str, Any]] = {}
        self.trade_flow: dict[str, tuple[float, float]] = {}
        self._last_recovery_ts = 0.0

        self._tasks: list[asyncio.Task[Any]] = []
        self._stop_event = asyncio.Event()

    async def start(self) -> None:
        await self.rest.start()
        await self._recover_state()
        await self._bootstrap_markets()
        await self._bootstrap_candles()

        self._tasks = [
            asyncio.create_task(self._scan_loop()),
            asyncio.create_task(self._decision_loop()),
            asyncio.create_task(self._maintenance_loop()),
            asyncio.create_task(self._run_public_ws()),
        ]

        if self.settings.upbit_access_key and self.settings.upbit_secret_key:
            self._tasks.append(asyncio.create_task(self._run_private_ws()))

        await self._stop_event.wait()

    async def stop(self) -> None:
        await self.public_ws.stop()
        await self.private_ws.stop()
        for task in self._tasks:
            task.cancel()
        await asyncio.gather(*self._tasks, return_exceptions=True)
        await self.rest.close()
        self.db.close()

    async def _recover_state(self) -> None:
        if self.settings.upbit_access_key and self.settings.upbit_secret_key:
            try:
                await self.order_manager.sync_open_orders()
                accounts = await self.rest.get_accounts()
                total_krw = 0.0
                for a in accounts:
                    if a.get("currency") == "KRW":
                        total_krw = float(a.get("balance", 0.0))
                        break
                self.risk_manager.initialize_daily_limit(total_krw)
            except Exception as exc:  # noqa: BLE001
                logger.warning("state_recovery_failed", extra={"error": str(exc)})

        saved = self.db.get_state("engine")
        if saved:
            self.candidates = set(saved.get("candidates", []))

    async def _bootstrap_markets(self) -> None:
        markets = await self.rest.get_markets(include_details=True)
        allowed_prefixes = tuple(f"{m}-" for m in self.settings.markets)
        filtered: list[str] = []
        for m in markets:
            market = m.get("market", "")
            if not market.startswith(allowed_prefixes):
                continue
            event = m.get("market_event", {}) or {}
            caution = event.get("caution", {}) or {}
            warning = bool(event.get("warning", False))
            blocked = warning or any(bool(v) for v in caution.values())
            self.market_blocked[market] = blocked
            filtered.append(market)
        self.markets = filtered[: self.settings.max_watch_count]
        logger.info("markets_bootstrapped", extra={"count": len(self.markets)})

    async def _bootstrap_candles(self) -> None:
        # 1h/4h are needed for regime & breadth; 5m for entry.
        tfs = {self.settings.timeframe_entry_min, self.settings.timeframe_trend_min, 240}
        for market in self.markets:
            for tf in tfs:
                try:
                    raw = await self.rest.get_candles_minutes(market, unit=tf, count=self.settings.initial_candle_count)
                    candles = [
                        {
                            "ts": c["candle_date_time_utc"],
                            "open": c["opening_price"],
                            "high": c["high_price"],
                            "low": c["low_price"],
                            "close": c["trade_price"],
                            "volume": c["candle_acc_trade_volume"],
                        }
                        for c in reversed(raw)
                    ]
                    self.candle_manager.bootstrap(market, tf, candles)
                    self.repository.save_candles(market, tf, candles[-200:])
                except Exception as exc:  # noqa: BLE001
                    logger.warning("bootstrap_candle_failed", extra={"market": market, "tf": tf, "error": str(exc)})

    async def _run_public_ws(self) -> None:
        ticket = {"ticket": f"bot-{uuid.uuid4().hex[:8]}"}
        payload = [
            ticket,
            {"type": "ticker", "codes": self.markets},
            {"type": "trade", "codes": list(self.candidates) or self.markets[:30]},
            {"type": "orderbook", "codes": list(self.candidates) or self.markets[:30]},
            {"type": "candle.1m", "codes": list(self.candidates) or self.markets[:30]},
            {"format": "DEFAULT"},
        ]
        await self.public_ws.run(payload, self._on_public_ws)

    async def _run_private_ws(self) -> None:
        ticket = {"ticket": f"bot-private-{uuid.uuid4().hex[:8]}"}
        payload = [
            ticket,
            {"type": "myOrder"},
            {"type": "myAsset"},
            {"format": "DEFAULT"},
        ]
        await self.private_ws.run(payload, self._on_private_ws)

    async def _on_public_ws(self, payload: dict[str, Any]) -> None:
        self.health.mark_update()
        ptype = payload.get("type") or payload.get("ty")
        market = payload.get("code") or payload.get("market")
        now = datetime.now(timezone.utc).isoformat()

        if not market:
            return

        if ptype == "ticker":
            self.latest_tickers[market] = payload
        elif ptype == "trade":
            price = float(payload.get("trade_price", payload.get("tp", 0.0)))
            volume = float(payload.get("trade_volume", payload.get("tv", 0.0)))
            ask_bid = payload.get("ask_bid", payload.get("ab", "BID"))
            buy, sell = self.trade_flow.get(market, (0.0, 0.0))
            if str(ask_bid).upper() == "BID":
                buy += volume
            else:
                sell += volume
            self.trade_flow[market] = (buy, sell)
            self.repository.save_trade(market, now, price, volume, str(ask_bid))
        elif ptype == "orderbook":
            units = payload.get("orderbook_units") or payload.get("obu") or []
            if units:
                top = units[0]
                bid = float(top.get("bid_price", top.get("bp", 0.0)))
                ask = float(top.get("ask_price", top.get("ap", 0.0)))
                bid_size = float(top.get("bid_size", top.get("bs", 0.0)))
                ask_size = float(top.get("ask_size", top.get("as", 0.0)))
                self.orderbook_manager.update(market, bid, ask, bid_size, ask_size)
                self.repository.save_orderbook_snapshot(market, now, bid, ask, bid_size, ask_size)
        elif str(ptype).startswith("candle"):
            candle = {
                "ts": payload.get("candle_date_time_utc", payload.get("cdttmu", now)),
                "open": float(payload.get("opening_price", payload.get("op", 0.0))),
                "high": float(payload.get("high_price", payload.get("hp", 0.0))),
                "low": float(payload.get("low_price", payload.get("lp", 0.0))),
                "close": float(payload.get("trade_price", payload.get("tp", 0.0))),
                "volume": float(payload.get("candle_acc_trade_volume", payload.get("catv", 0.0))),
            }
            self.candle_manager.update_incremental(market, 1, candle)
            self.repository.save_candles(market, 1, [candle])

    async def _on_private_ws(self, payload: dict[str, Any]) -> None:
        ptype = payload.get("type") or payload.get("ty")
        if ptype == "myOrder":
            identifier = payload.get("identifier")
            if identifier:
                self.order_manager.open_orders[identifier] = payload
                self.repository.save_order(payload)
        elif ptype == "myAsset":
            # can be expanded to reconcile available balance per asset.
            self.db.upsert_state("latest_asset", payload)

    async def _scan_loop(self) -> None:
        while True:
            try:
                if not self.markets:
                    await asyncio.sleep(1)
                    continue
                tickers = await self.rest.get_tickers(self.markets)
                filtered_tickers = [t for t in tickers if not self.market_blocked.get(t.get("market", ""), False)]
                filtered_tickers.sort(key=lambda x: float(x.get("acc_trade_price_24h", 0.0)), reverse=True)
                filtered_tickers = filtered_tickers[:30]
                shortlist = self.market_scanner.lightweight_scan(filtered_tickers)
                self.candidates = {s.market for s in shortlist}
                self.db.upsert_state("engine", {"candidates": sorted(self.candidates)})
                logger.info(
                    "candidate_refresh",
                    extra={"count": len(self.candidates), "top": [s.market for s in shortlist[:5]]},
                )
            except Exception as exc:  # noqa: BLE001
                logger.warning("scan_loop_error", extra={"error": str(exc)})
            await asyncio.sleep(self.settings.scan_interval_sec)

    async def _decision_loop(self) -> None:
        while True:
            try:
                regime = await self._build_regime_snapshot()
                for market in list(self.candidates):
                    await self._evaluate_candidate(market, regime)
            except Exception as exc:  # noqa: BLE001
                logger.warning("decision_loop_error", extra={"error": str(exc)})
            await asyncio.sleep(1.0)

    async def _build_regime_snapshot(self) -> RegimeSnapshot:
        btc_1h = await self._get_or_fetch_candles("KRW-BTC", 60, 300)
        btc_4h = await self._get_or_fetch_candles("KRW-BTC", 240, 300)
        breadth = await self._calculate_breadth()
        return RegimeRouterStrategy.classify_regime(btc_4h=btc_4h, btc_1h=btc_1h, breadth=breadth)

    async def _calculate_breadth(self) -> float:
        total = 0
        above = 0
        for market in self.markets:
            if self.market_blocked.get(market, False):
                continue
            c60 = self.candle_manager.get(market, 60, 120)
            if len(c60) < 60:
                try:
                    c60 = await self._get_or_fetch_candles(market, 60, 120)
                except Exception:
                    continue
            if len(c60) < 60:
                continue
            closes = [float(c["close"]) for c in c60]
            e20 = ema(closes, 20)[-1]
            total += 1
            if closes[-1] > e20:
                above += 1
        if total == 0:
            return 0.0
        return above / total

    async def _get_or_fetch_candles(self, market: str, tf: int, count: int) -> list[dict[str, Any]]:
        cached = self.candle_manager.get(market, tf, count)
        if len(cached) >= min(60, count):
            return cached
        raw = await self.rest.get_candles_minutes(market, tf, count)
        mapped = [
            {
                "ts": c["candle_date_time_utc"],
                "open": c["opening_price"],
                "high": c["high_price"],
                "low": c["low_price"],
                "close": c["trade_price"],
                "volume": c["candle_acc_trade_volume"],
            }
            for c in reversed(raw)
        ]
        self.candle_manager.bootstrap(market, tf, mapped)
        self.repository.save_candles(market, tf, mapped[-100:])
        return mapped

    async def _evaluate_candidate(self, market: str, regime: RegimeSnapshot) -> None:
        candles_5 = await self._get_or_fetch_candles(market, self.settings.timeframe_entry_min, 300)
        candles_60 = await self._get_or_fetch_candles(market, self.settings.timeframe_trend_min, 300)

        buy, sell = self.trade_flow.get(market, (0.0, 0.0))
        total = buy + sell
        trade_buy_ratio = (buy / total) if total > 0 else 0.5
        ob = self.orderbook_manager.get(market)

        decision = self.strategy.evaluate(
            market=market,
            context={
                "candles_5": candles_5,
                "candles_60": candles_60,
                "trade_buy_ratio": trade_buy_ratio,
                "orderbook_imbalance": ob.imbalance,
            },
            regime=regime,
        )

        self.repository.save_score_log(market, self.strategy.name, decision.score, ",".join(decision.reasons))
        logger.info(
            "strategy_score",
            extra={
                "market": market,
                "score": decision.score,
                "reasons": decision.reasons,
                "regime": regime.regime,
                "breadth": regime.breadth,
            },
        )

        if not decision.should_enter:
            return

        ticker = self.latest_tickers.get(market, {})
        price = float(ticker.get("trade_price", ticker.get("tp", 0.0)))
        if price <= 0:
            return

        total_equity = await self._estimate_total_equity()
        budget = self.risk_manager.calc_order_budget(total_equity)
        risk = self.risk_manager.can_open(
            market=market,
            no_trade_markets=set(self.settings.no_trade_markets),
            open_position_count=self.position_manager.count(),
            has_open_position=self.position_manager.has_position(market),
            has_open_order=self.order_manager.has_open_order(market),
            spread_pct=ob.spread_pct,
            order_krw=budget,
            daily_pnl=self.repository.recent_daily_pnl(),
        )
        if not risk.allowed:
            logger.info("entry_blocked_by_risk", extra={"market": market, "reason": risk.reason})
            return

        qty = self.order_manager.calc_quantity(budget, price)
        if qty <= 0:
            return
        order = await self.order_manager.place_order(
            market=market,
            side="bid",
            ord_type="limit",
            volume=qty,
            price=price,
            time_in_force="ioc",
            smp_type="reduce",
        )
        if order:
            self.position_manager.upsert(market, price, qty)

    async def _estimate_total_equity(self) -> float:
        if self.settings.mode == "dry-run" or not (self.settings.upbit_access_key and self.settings.upbit_secret_key):
            return 10_000_000.0
        accounts = await self.rest.get_accounts()
        total = 0.0
        for a in accounts:
            currency = a.get("currency")
            balance = float(a.get("balance", 0.0))
            avg_price = float(a.get("avg_buy_price", 0.0))
            if currency == "KRW":
                total += balance
            else:
                total += balance * avg_price
        return max(total, 0.0)

    async def _maintenance_loop(self) -> None:
        while True:
            try:
                await self.order_manager.cancel_stale_orders()
                status = self.health.get_status()
                if not status.ws_alive:
                    logger.error("health_ws_stale")
                    await self._recovery_sync()
                self.db.upsert_state("health", {
                    "ws_alive": status.ws_alive,
                    "rest_alive": status.rest_alive,
                    "last_update_ts": status.last_update_ts,
                })
            except Exception as exc:  # noqa: BLE001
                logger.warning("maintenance_loop_error", extra={"error": str(exc)})
            await asyncio.sleep(5)

    async def _recovery_sync(self) -> None:
        now = datetime.now(timezone.utc).timestamp()
        if now - self._last_recovery_ts < 30:
            return
        self._last_recovery_ts = now
        try:
            await self._recover_state()
            # Load persisted positions and rehydrate in-memory cache.
            self.position_manager.positions = {p.market: p for p in self.repository.load_positions()}
            logger.info("recovery_sync_done", extra={"positions": len(self.position_manager.positions)})
        except Exception as exc:  # noqa: BLE001
            logger.warning("recovery_sync_failed", extra={"error": str(exc)})
