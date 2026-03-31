"""
Gold / XAU-USD price poller.

Primary source:  gold-api.com  (REST, no API key required)
Fallback source: GoldAPI.io    (REST, free tier, requires key)

Polls every GOLD_POLL_INTERVAL_SECONDS (default 60s).
If both sources fail, logs the error and skips the tick — the agent
continues running and retries on the next interval.
"""
from __future__ import annotations

import asyncio
from collections import deque
from datetime import datetime, timezone
from typing import Any

import httpx
import structlog

from agents.agent1_ingestion.schemas.events import (
    EventSource,
    EventType,
    GoldPricePayload,
    MarketEvent,
)
from config.settings import get_settings

logger = structlog.get_logger(__name__)

_MARKET_ID = "XAU/USD"


class GoldAPIClient:
    """
    Async poller for XAU/USD spot price.

    Keeps a rolling deque of the last 1 000 ticks in RAM for intra-process
    analysis (e.g. anomaly detection needs recent history).

    Usage:
        async with GoldAPIClient() as client:
            async for event in client.stream():
                await publisher.publish(event)
    """

    def __init__(self) -> None:
        self._settings = get_settings()
        self._history: deque[MarketEvent] = deque(maxlen=1000)
        self._client: httpx.AsyncClient | None = None
        self._previous_price: float | None = None

    # ------------------------------------------------------------------
    # Lifecycle
    # ------------------------------------------------------------------

    async def __aenter__(self) -> "GoldAPIClient":
        self._client = httpx.AsyncClient(timeout=10.0)
        return self

    async def __aexit__(self, *_: object) -> None:
        if self._client:
            await self._client.aclose()

    # ------------------------------------------------------------------
    # Streaming interface
    # ------------------------------------------------------------------

    async def stream(self):
        """
        Async generator that yields MarketEvent(price_tick) on each poll.

        Skips ticks when both APIs fail — never raises, never stops.
        """
        interval = self._settings.gold_poll_interval_seconds
        logger.info("gold_poller_started", interval_seconds=interval)

        while True:
            event = await self._fetch_tick()
            if event is not None:
                self._history.append(event)
                yield event
            await asyncio.sleep(interval)

    # ------------------------------------------------------------------
    # Internal fetch logic
    # ------------------------------------------------------------------

    async def _fetch_tick(self) -> MarketEvent | None:
        """Try primary then fallback; return None if both fail."""
        price_data = await self._fetch_gold_api_com()
        if price_data is None:
            logger.warning("gold_primary_failed_trying_fallback")
            price_data = await self._fetch_goldapi_io()

        if price_data is None:
            logger.error("gold_all_sources_failed_skipping_tick")
            return None

        xauusd, source_name = price_data
        change_pct = self._compute_change_pct(xauusd)
        self._previous_price = xauusd

        payload = GoldPricePayload(
            xauusd=xauusd,
            change_pct_24h=change_pct,
            source_api=source_name,
        )

        return MarketEvent(
            source=EventSource.GOLD,
            event_type=EventType.PRICE_TICK,
            market_id=_MARKET_ID,
            data=payload.model_dump(),
        )

    async def _fetch_gold_api_com(self) -> tuple[float, str] | None:
        """
        Fetch from gold-api.com (free, no API key required).

        Endpoint: GET https://api.gold-api.com/price/XAU
        Response: {"price": 4495.0, "symbol": "XAU", "currency": "USD", ...}
        """
        url = "https://api.gold-api.com/price/XAU"

        try:
            assert self._client is not None
            resp = await self._client.get(url)
            resp.raise_for_status()
            data: dict[str, Any] = resp.json()
            price = float(data["price"])
            logger.debug("gold_fetched_gold_api_com", xauusd=price)
            return price, "gold-api.com"
        except Exception as exc:
            logger.warning("gold_api_com_fetch_error", error=str(exc))
            return None

    async def _fetch_goldapi_io(self) -> tuple[float, str] | None:
        """
        Fetch from GoldAPI.io as fallback.

        Endpoint: GET https://www.goldapi.io/api/XAU/USD
        Response: {"price": 2900.50, ...}
        """
        api_key = self._settings.goldapi_io_key
        if not api_key:
            logger.debug("goldapi_io_key_not_configured_skipping")
            return None

        url = "https://www.goldapi.io/api/XAU/USD"
        headers = {"x-access-token": api_key}

        try:
            assert self._client is not None
            resp = await self._client.get(url, headers=headers)
            resp.raise_for_status()
            data: dict[str, Any] = resp.json()
            price = float(data["price"])
            logger.debug("gold_fetched_goldapi_io", xauusd=price)
            return price, "goldapi.io"
        except Exception as exc:
            logger.warning("goldapi_io_fetch_error", error=str(exc))
            return None

    def _compute_change_pct(self, current: float) -> float:
        """
        Compute percentage change vs previous tick.

        Returns 0.0 on the first tick (no previous reference).
        """
        if self._previous_price is None or self._previous_price == 0:
            return 0.0
        return round((current - self._previous_price) / self._previous_price * 100, 4)

    # ------------------------------------------------------------------
    # Inspection helpers
    # ------------------------------------------------------------------

    @property
    def history(self) -> deque[MarketEvent]:
        """Read-only view of the in-memory tick history (maxlen=1000)."""
        return self._history

    @property
    def latest_price(self) -> float | None:
        """Most recent XAU/USD price, or None if no tick yet."""
        return self._previous_price
