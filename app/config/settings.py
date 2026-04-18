from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
import os
from typing import Literal

from dotenv import load_dotenv

Mode = Literal["dry-run", "live", "backtest"]


def _to_bool(value: str | None, default: bool = False) -> bool:
    if value is None:
        return default
    return value.strip().lower() in {"1", "true", "yes", "on"}


def _to_int(value: str | None, default: int) -> int:
    if value is None or value == "":
        return default
    return int(value)


def _to_float(value: str | None, default: float) -> float:
    if value is None or value == "":
        return default
    return float(value)


def _to_list(value: str | None, default: list[str]) -> list[str]:
    if not value:
        return default
    return [v.strip() for v in value.split(",") if v.strip()]


def _to_int_map(value: str | None, default: dict[str, int]) -> dict[str, int]:
    if not value:
        return default
    out: dict[str, int] = {}
    for item in value.split(","):
        item = item.strip()
        if not item or ":" not in item:
            continue
        key, val = item.split(":", 1)
        key = key.strip()
        val = val.strip()
        if not key or not val:
            continue
        out[key] = int(val)
    return out or default


@dataclass(slots=True)
class StrategyConfig:
    name: str = "trend_momentum_volume_score_v1"
    entry_score_threshold: int = 75
    one_hour_trend_weight: int = 25
    one_hour_price_weight: int = 10
    pullback_reclaim_weight: int = 20
    rsi_weight: int = 15
    macd_weight: int = 10
    volume_weight: int = 15
    tape_orderbook_weight: int = 5
    require_h1_trend_alignment: bool = True
    require_pullback_reclaim: bool = True
    require_volume_surge: bool = True
    require_rsi_or_macd: bool = True
    tape_buy_ratio_threshold: float = 0.56
    orderbook_imbalance_threshold: float = 0.15
    market_entry_score_overrides: dict[str, int] = field(default_factory=dict)


@dataclass(slots=True)
class RiskConfig:
    position_size_pct: float = 0.05
    position_size_fixed_krw: float = 0.0
    max_positions: int = 3
    stop_loss_pct: float = -0.01
    take_profit_pct: float = 0.03
    breakeven_trigger_pct: float = 0.012
    enable_partial_take_profit: bool = True
    partial_take_profit_pct: float = 0.015
    partial_take_profit_ratio: float = 0.5
    enable_trailing_stop: bool = False
    trailing_stop_pct: float = 0.01
    symbol_cooldown_sec: int = 600
    daily_loss_limit_pct: float = 0.05
    max_consecutive_losses: int = 4
    min_order_krw: float = 5000.0
    max_spread_pct: float = 0.003
    blocked_hours: list[int] = field(default_factory=list)


@dataclass(slots=True)
class ReconnectConfig:
    base_delay_sec: float = 1.0
    max_delay_sec: float = 30.0
    heartbeat_sec: float = 15.0
    stale_ws_sec: float = 45.0


@dataclass(slots=True)
class Settings:
    mode: Mode = "dry-run"
    live_confirm: bool = False
    live_confirm_phrase: str = "I_UNDERSTAND_LIVE_TRADING_RISK"
    live_phrase_input: str = ""

    upbit_access_key: str = ""
    upbit_secret_key: str = ""
    upbit_rest_base: str = "https://api.upbit.com"
    upbit_ws_public_url: str = "wss://api.upbit.com/websocket/v1"
    upbit_ws_private_url: str = "wss://api.upbit.com/websocket/v1/private"

    markets: list[str] = field(default_factory=lambda: ["KRW"])
    no_trade_markets: list[str] = field(default_factory=list)
    max_watch_count: int = 120
    candidate_limit: int = 20

    timeframe_entry_min: int = 5
    timeframe_trend_min: int = 60
    initial_candle_count: int = 250

    db_path: str = "trading.db"
    log_level: str = "INFO"
    log_json: bool = True

    scan_interval_sec: float = 2.0
    market_refresh_sec: float = 600.0

    strategy: StrategyConfig = field(default_factory=StrategyConfig)
    risk: RiskConfig = field(default_factory=RiskConfig)
    reconnect: ReconnectConfig = field(default_factory=ReconnectConfig)

    @property
    def is_live_enabled(self) -> bool:
        if self.mode != "live":
            return False
        return self.live_confirm and self.live_phrase_input == self.live_confirm_phrase


def validate_settings(settings: Settings) -> None:
    if settings.mode == "live":
        if not settings.upbit_access_key or not settings.upbit_secret_key:
            raise ValueError("live mode requires UPBIT_ACCESS_KEY and UPBIT_SECRET_KEY")
        if not settings.is_live_enabled:
            raise ValueError("live mode requires LIVE_CONFIRM=true and exact LIVE_PHRASE_INPUT")


def load_settings(env_file: str | None = ".env") -> Settings:
    if env_file and Path(env_file).exists():
        load_dotenv(env_file)
    else:
        load_dotenv()

    strategy = StrategyConfig(
        entry_score_threshold=_to_int(os.getenv("ENTRY_SCORE_THRESHOLD"), 75),
        require_h1_trend_alignment=_to_bool(os.getenv("REQUIRE_H1_TREND_ALIGNMENT"), True),
        require_pullback_reclaim=_to_bool(os.getenv("REQUIRE_PULLBACK_RECLAIM"), True),
        require_volume_surge=_to_bool(os.getenv("REQUIRE_VOLUME_SURGE"), True),
        require_rsi_or_macd=_to_bool(os.getenv("REQUIRE_RSI_OR_MACD"), True),
        tape_buy_ratio_threshold=_to_float(os.getenv("TAPE_BUY_RATIO_THRESHOLD"), 0.56),
        orderbook_imbalance_threshold=_to_float(os.getenv("ORDERBOOK_IMBALANCE_THRESHOLD"), 0.15),
        market_entry_score_overrides=_to_int_map(
            os.getenv("MARKET_ENTRY_SCORE_OVERRIDES"),
            {"KRW-DOGE": 85},
        ),
    )
    risk = RiskConfig(
        position_size_pct=_to_float(os.getenv("POSITION_SIZE_PCT"), 0.05),
        position_size_fixed_krw=_to_float(os.getenv("POSITION_SIZE_FIXED_KRW"), 0.0),
        max_positions=_to_int(os.getenv("MAX_POSITIONS"), 3),
        stop_loss_pct=_to_float(os.getenv("STOP_LOSS_PCT"), -0.01),
        take_profit_pct=_to_float(os.getenv("TAKE_PROFIT_PCT"), 0.03),
        breakeven_trigger_pct=_to_float(os.getenv("BREAKEVEN_TRIGGER_PCT"), 0.012),
        enable_partial_take_profit=_to_bool(os.getenv("ENABLE_PARTIAL_TP"), True),
        partial_take_profit_pct=_to_float(os.getenv("PARTIAL_TP_PCT"), 0.015),
        partial_take_profit_ratio=_to_float(os.getenv("PARTIAL_TP_RATIO"), 0.5),
        enable_trailing_stop=_to_bool(os.getenv("ENABLE_TRAILING_STOP"), False),
        trailing_stop_pct=_to_float(os.getenv("TRAILING_STOP_PCT"), 0.01),
        symbol_cooldown_sec=_to_int(os.getenv("SYMBOL_COOLDOWN_SEC"), 600),
        daily_loss_limit_pct=_to_float(os.getenv("DAILY_LOSS_LIMIT_PCT"), 0.05),
        max_consecutive_losses=_to_int(os.getenv("MAX_CONSECUTIVE_LOSSES"), 4),
        min_order_krw=_to_float(os.getenv("MIN_ORDER_KRW"), 5000.0),
        max_spread_pct=_to_float(os.getenv("MAX_SPREAD_PCT"), 0.003),
        blocked_hours=[int(h) for h in _to_list(os.getenv("BLOCKED_HOURS"), [])],
    )
    reconnect = ReconnectConfig(
        base_delay_sec=_to_float(os.getenv("RECONNECT_BASE_DELAY_SEC"), 1.0),
        max_delay_sec=_to_float(os.getenv("RECONNECT_MAX_DELAY_SEC"), 30.0),
        heartbeat_sec=_to_float(os.getenv("WS_HEARTBEAT_SEC"), 15.0),
        stale_ws_sec=_to_float(os.getenv("WS_STALE_SEC"), 45.0),
    )

    mode = os.getenv("MODE", "dry-run").strip().lower()
    if mode not in {"dry-run", "live", "backtest"}:
        mode = "dry-run"

    return Settings(
        mode=mode,  # type: ignore[arg-type]
        live_confirm=_to_bool(os.getenv("LIVE_CONFIRM"), False),
        live_confirm_phrase=os.getenv("LIVE_CONFIRM_PHRASE", "I_UNDERSTAND_LIVE_TRADING_RISK"),
        live_phrase_input=os.getenv("LIVE_PHRASE_INPUT", ""),
        upbit_access_key=os.getenv("UPBIT_ACCESS_KEY", ""),
        upbit_secret_key=os.getenv("UPBIT_SECRET_KEY", ""),
        upbit_rest_base=os.getenv("UPBIT_REST_BASE", "https://api.upbit.com"),
        upbit_ws_public_url=os.getenv("UPBIT_WS_PUBLIC_URL", "wss://api.upbit.com/websocket/v1"),
        upbit_ws_private_url=os.getenv("UPBIT_WS_PRIVATE_URL", "wss://api.upbit.com/websocket/v1/private"),
        markets=_to_list(os.getenv("WATCH_MARKETS"), ["KRW"]),
        no_trade_markets=_to_list(os.getenv("NO_TRADE_MARKETS"), ["KRW-BTC", "KRW-ETH", "KRW-DOGE"]),
        max_watch_count=_to_int(os.getenv("MAX_WATCH_COUNT"), 120),
        candidate_limit=_to_int(os.getenv("CANDIDATE_LIMIT"), 20),
        timeframe_entry_min=_to_int(os.getenv("ENTRY_TIMEFRAME_MIN"), 5),
        timeframe_trend_min=_to_int(os.getenv("TREND_TIMEFRAME_MIN"), 60),
        initial_candle_count=_to_int(os.getenv("INITIAL_CANDLE_COUNT"), 250),
        db_path=os.getenv("DB_PATH", "trading.db"),
        log_level=os.getenv("LOG_LEVEL", "INFO"),
        log_json=_to_bool(os.getenv("LOG_JSON"), True),
        scan_interval_sec=_to_float(os.getenv("SCAN_INTERVAL_SEC"), 2.0),
        market_refresh_sec=_to_float(os.getenv("MARKET_REFRESH_SEC"), 600.0),
        strategy=strategy,
        risk=risk,
        reconnect=reconnect,
    )
