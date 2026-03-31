"""
Pydantic models for all market events published to Redis.
These are the canonical data contracts between agents.
"""
from __future__ import annotations

import json
import uuid
from datetime import datetime, timezone
from enum import Enum
from typing import Any

from pydantic import BaseModel, Field, model_validator


# ---------------------------------------------------------------------------
# Enums
# ---------------------------------------------------------------------------

class EventSource(str, Enum):
    POLYMARKET = "polymarket"
    BINANCE = "binance"
    GOLD = "gold"


class EventType(str, Enum):
    ORDERBOOK_UPDATE = "orderbook_update"
    TRADE = "trade"
    CVD_UPDATE = "cvd_update"
    PRICE_TICK = "price_tick"
    ANOMALY = "anomaly"


# ---------------------------------------------------------------------------
# Payload models
# ---------------------------------------------------------------------------

class OrderbookPayload(BaseModel):
    """Polymarket CLOB orderbook snapshot."""

    yes_best_bid: float = Field(..., description="Best bid price for YES shares")
    yes_best_ask: float = Field(..., description="Best ask price for YES shares")
    no_best_bid: float = Field(..., description="Best bid price for NO shares")
    no_best_ask: float = Field(..., description="Best ask price for NO shares")
    yes_volume_24h: float = Field(..., description="24h volume in YES shares")
    no_volume_24h: float = Field(..., description="24h volume in NO shares")
    spread: float = Field(..., description="YES ask - YES bid")
    mid_price: float = Field(..., description="Midpoint of YES best bid/ask")
    liquidity_score: float = Field(..., description="Composite liquidity metric (0-1)")


class CVDPayload(BaseModel):
    """Binance cumulative volume delta snapshot."""

    symbol: str = Field(..., description="Trading pair, e.g. BTCUSDT")
    cvd: float = Field(..., description="Running cumulative volume delta")
    cvd_delta_1m: float = Field(..., description="CVD change in last 60 seconds")
    price: float = Field(..., description="Current last price")
    cvd_divergence: bool = Field(
        ..., description="True when price and CVD direction diverge"
    )
    absorption_signal: bool = Field(
        ..., description="True when large orders are absorbed without price move"
    )


class GoldPricePayload(BaseModel):
    """XAU/USD spot price tick."""

    xauusd: float = Field(..., description="Spot price in USD per troy ounce")
    change_pct_24h: float = Field(..., description="24h percentage change")
    source_api: str = Field(..., description="Which API provided the price")


class TradePayload(BaseModel):
    """Generic trade execution record."""

    price: float
    size: float
    side: str = Field(..., description="buy or sell")
    trade_id: str | None = None


# ---------------------------------------------------------------------------
# Root event model
# ---------------------------------------------------------------------------

class MarketEvent(BaseModel):
    """
    Canonical event envelope published to Redis channels.

    All agents consume and produce MarketEvent instances.
    """

    event_id: str = Field(
        default_factory=lambda: str(uuid.uuid4()),
        description="Unique event identifier",
    )
    timestamp: datetime = Field(
        default_factory=lambda: datetime.now(timezone.utc),
        description="Event creation time in UTC",
    )
    source: EventSource
    event_type: EventType
    market_id: str = Field(..., description="Market or symbol identifier")
    data: dict[str, Any] = Field(..., description="Typed payload as dict")
    is_anomaly: bool = Field(default=False)
    anomaly_label: str | None = Field(default=None)

    model_config = {"use_enum_values": True}

    @model_validator(mode="after")
    def anomaly_label_requires_flag(self) -> "MarketEvent":
        """Ensure anomaly_label is only set when is_anomaly is True."""
        if self.anomaly_label is not None and not self.is_anomaly:
            raise ValueError("anomaly_label set but is_anomaly is False")
        return self

    def to_redis_dict(self) -> dict[str, str]:
        """
        Serialize to a flat string dict suitable for Redis HSET / publish.

        Redis HSET requires all values to be strings, bytes, or numbers.
        The nested `data` payload is JSON-serialized to a string.
        Uses ISO-format timestamp for human readability.
        """
        raw = self.model_dump(mode="json")
        raw["timestamp"] = self.timestamp.isoformat()
        raw["data"] = json.dumps(raw["data"])
        # Coerce remaining non-string scalars for Redis compatibility
        return {k: str(v) if not isinstance(v, str) else v for k, v in raw.items()}
