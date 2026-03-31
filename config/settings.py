"""
Centralized configuration via pydantic-settings.
All values are loaded from environment variables or a .env file.
"""
from __future__ import annotations

from functools import lru_cache
from typing import Literal

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """
    Application-wide settings for the Trading System Multiagente.

    All fields can be overridden via environment variables (case-insensitive)
    or via a .env file at the project root.
    """

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        case_sensitive=False,
        extra="ignore",
    )

    # ------------------------------------------------------------------
    # General
    # ------------------------------------------------------------------
    log_level: Literal["DEBUG", "INFO", "WARNING", "ERROR"] = Field(
        default="INFO", description="Logging verbosity"
    )
    environment: Literal["development", "staging", "production"] = Field(
        default="development"
    )

    # ------------------------------------------------------------------
    # Redis
    # ------------------------------------------------------------------
    redis_host: str = Field(default="localhost")
    redis_port: int = Field(default=6379)
    redis_db: int = Field(default=0)
    redis_password: str | None = Field(default=None)
    redis_ttl_seconds: int = Field(
        default=300, description="TTL for all market event messages"
    )

    # Redis pub/sub channel names
    redis_channel_market_events: str = Field(default="market_events")
    redis_channel_orderbook: str = Field(default="polymarket_orderbook")
    redis_channel_cvd: str = Field(default="cvd_signals")
    redis_channel_gold: str = Field(default="gold_prices")
    redis_channel_anomalies: str = Field(default="anomalies")

    # ------------------------------------------------------------------
    # Polymarket CLOB
    # pydantic-settings v2 JSON-decodes list fields before validators run,
    # so comma-separated env vars are stored as raw str and parsed via property.
    # ------------------------------------------------------------------
    polymarket_api_key: str = Field(default="", description="Polymarket API key")
    polymarket_api_secret: str = Field(default="")
    polymarket_api_passphrase: str = Field(default="")
    polymarket_clob_url: str = Field(default="https://clob.polymarket.com")
    polymarket_ws_url: str = Field(
        default="wss://ws-subscriptions-clob.polymarket.com/ws/market"
    )
    # Raw comma-separated string, e.g. "0xaaa,0xbbb"
    polymarket_market_ids: str = Field(
        default="",
        description="Comma-separated market token IDs to monitor",
    )

    @property
    def market_ids(self) -> list[str]:
        """Parse comma-separated market IDs into a list."""
        return [m.strip() for m in self.polymarket_market_ids.split(",") if m.strip()]

    # ------------------------------------------------------------------
    # Binance
    # ------------------------------------------------------------------
    binance_symbols: str = Field(
        default="BTCUSDT,ETHUSDT,SOLUSDT",
        description="Comma-separated symbols for CVD tracking",
    )

    @property
    def binance_symbol_list(self) -> list[str]:
        """Parse comma-separated Binance symbols into a list."""
        return [s.strip().upper() for s in self.binance_symbols.split(",") if s.strip()]

    binance_ws_url: str = Field(default="wss://stream.binance.com:9443/ws")
    # CVD absorption threshold: trade size as multiple of 1m average
    cvd_absorption_multiplier: float = Field(default=3.0)

    # ------------------------------------------------------------------
    # Gold / XAU-USD
    # ------------------------------------------------------------------
    metals_live_api_key: str = Field(default="", description="metals.live API key")
    goldapi_io_key: str = Field(default="", description="GoldAPI.io fallback key")
    gold_poll_interval_seconds: int = Field(
        default=60, description="How often to poll gold price"
    )

    # ------------------------------------------------------------------
    # Anthropic / Haiku anomaly detector
    # ------------------------------------------------------------------
    anthropic_api_key: str = Field(default="", description="Anthropic API key")
    anomaly_model: str = Field(default="claude-haiku-4-5-20251001")
    anomaly_max_calls_per_hour: int = Field(
        default=20, description="Rate limit for Haiku calls"
    )

    # ------------------------------------------------------------------
    # Health check
    # ------------------------------------------------------------------
    health_check_host: str = Field(default="0.0.0.0")
    health_check_port: int = Field(default=8001)

    # ------------------------------------------------------------------
    # Agent 3 — Risk Manager
    # ------------------------------------------------------------------
    capital_inicial: float = Field(default=1000.0)
    max_position_usd: float = Field(default=100.0)
    min_position_usd: float = Field(default=5.0)
    risk_health_port: int = Field(default=8002)
    llm_risk_max_calls_per_hour: int = Field(default=10)
    matic_price_usd: float = Field(default=0.50, description="MATIC price estimate for gas calc")
    gas_units_polygon: int = Field(default=100_000, description="Estimated gas units per Polygon tx")

    # ------------------------------------------------------------------
    # Risk guards (read-only at runtime — never modified by agents)
    # ------------------------------------------------------------------
    risk_min_score: float = Field(default=0.7)
    risk_max_position_pct: float = Field(default=0.10)
    risk_max_strategy_pct: float = Field(default=0.20)
    risk_min_liquidity_usd: float = Field(default=5_000.0)
    risk_max_slippage_pct: float = Field(default=0.02)
    # Spread filter for market selection (distinct from execution slippage).
    # Polymarket AMM markets have natural spreads of 3-15%; 10% allows liquid markets
    # while excluding near-resolved or illiquid books.
    risk_max_spread_pct: float = Field(default=0.10)
    risk_max_gas_pct: float = Field(default=0.005)
    risk_drawdown_pause_pct: float = Field(default=0.15)

    # ------------------------------------------------------------------
    # Agent 2 — Signal Generator
    # ------------------------------------------------------------------
    polymarket_subgraph_url: str = Field(
        default="https://api.thegraph.com/subgraphs/name/polymarket/polymarket-matic"
    )
    arbitrage_min_zscore: float = Field(default=2.0)
    arbitrage_max_halflife_days: float = Field(default=7.0)
    arbitrage_min_spread: float = Field(default=0.05)
    copy_trading_refresh_hours: float = Field(default=4.0)
    copy_trading_min_position_usd: float = Field(default=50.0)
    cvd_lookback_minutes: float = Field(default=30.0)
    cvd_min_delta_std: float = Field(default=2.0)
    signal_min_score: float = Field(default=0.70)
    signals_health_port: int = Field(default=8003)
    confirmations_health_port: int = Field(default=8007)

    # ------------------------------------------------------------------
    # Agent 5 — Portfolio Manager
    # ------------------------------------------------------------------
    portfolio_health_port: int = Field(default=8006)
    rebalance_day_utc: int = Field(default=0, description="0=Monday")
    rebalance_hour_utc: int = Field(default=9)
    daily_summary_hour_utc: int = Field(default=22)
    daily_summary_min_utc: int = Field(default=55)
    max_auto_rebalance_pct: float = Field(default=0.20)
    position_poll_interval_s: float = Field(default=300.0)

    # ------------------------------------------------------------------
    # Agent 6 — Monitoring & Alerts
    # ------------------------------------------------------------------
    telegram_bot_token: str = Field(default="", description="Telegram bot token from @BotFather")
    telegram_chat_id: str = Field(default="", description="Telegram chat ID from @userinfobot")
    alert_drawdown_medio: float = Field(default=8.0, description="Drawdown % threshold for medium alert")
    alert_drawdown_critico: float = Field(default=15.0, description="Drawdown % threshold for critical alert")
    daily_report_hour_utc: int = Field(default=23, description="UTC hour for daily summary report")
    monitoring_health_port: int = Field(default=8005)
    haiku_max_calls_per_hour: int = Field(default=30, description="Rate limit for Haiku formatter")

    # ------------------------------------------------------------------
    # Agent 4 — Execution Engine
    # ------------------------------------------------------------------
    execution_mode: str = Field(
        default="dry_run",
        description="dry_run | live — change to live ONLY with real capital",
    )
    execution_timeout_sec: float = Field(default=30.0)
    order_ttl_sec: int = Field(default=300)
    max_chunk_usd: float = Field(default=100.0)
    order_delay_sec: float = Field(default=2.0)
    execution_health_port: int = Field(default=8004)
    polymarket_private_key: str = Field(
        default="", description="Wallet private key for signing CLOB orders"
    )


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    """
    Return a cached singleton Settings instance.
    Call get_settings.cache_clear() in tests to reload from env.
    """
    return Settings()
