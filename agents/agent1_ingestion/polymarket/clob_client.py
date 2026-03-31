"""
Polymarket CLOB REST client.

Fetches orderbook snapshots via the public CLOB API.
Used at startup to seed initial state and as fallback when the
WebSocket misses a book update.

Also exposes discover_active_token_ids() for dynamic market discovery
via the Gamma API (no extra CLOB calls needed — clobTokenIds is embedded
in the Gamma response).
"""
from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone
from typing import Any

import httpx
import structlog

from agents.agent1_ingestion.schemas.events import (
    EventSource,
    EventType,
    MarketEvent,
    OrderbookPayload,
)
from config.settings import get_settings

logger = structlog.get_logger(__name__)

_GAMMA_URL = "https://gamma-api.polymarket.com/markets"
_DISCOVERY_MIN_VOLUME_24H = 5_000.0
_DISCOVERY_MAX_DAYS = 7
_DISCOVERY_MAX_MARKETS = 20


async def discover_active_token_ids(
    min_volume_24h: float = _DISCOVERY_MIN_VOLUME_24H,
    max_days_to_close: int = _DISCOVERY_MAX_DAYS,
    max_markets: int = _DISCOVERY_MAX_MARKETS,
) -> list[str]:
    """
    Discover active Polymarket token IDs via the Gamma API.

    Filters:
      - volume_24h >= min_volume_24h (default $5,000)
      - end_date within next max_days_to_close days (default 7)
      - active=true, closed=false, acceptingOrders=true
      - sorted by volume_24h descending
      - returns at most max_markets YES token IDs (first token per market)

    Uses the clobTokenIds field embedded in Gamma responses — no
    secondary CLOB calls required.

    Returns:
        List of token ID strings (empty list on any error).
    """
    now = datetime.now(timezone.utc)
    deadline = now + timedelta(days=max_days_to_close)

    params = {
        "active": "true",
        "closed": "false",
        "limit": 100,
        "order": "volume24hr",
        "ascending": "false",
    }

    try:
        async with httpx.AsyncClient(timeout=10.0) as client:
            resp = await client.get(_GAMMA_URL, params=params)
            resp.raise_for_status()
            markets: list[dict[str, Any]] = resp.json()
    except Exception as exc:
        logger.error("gamma_discovery_failed", error=str(exc))
        return []

    token_ids: list[str] = []

    for m in markets:
        if len(token_ids) >= max_markets:
            break

        # Volume filter
        volume_24h = float(m.get("volume24hr") or 0)
        if volume_24h < min_volume_24h:
            continue

        # Must accept orders
        if not m.get("acceptingOrders", False):
            continue

        # End date within window
        end_date_str: str | None = m.get("endDate")
        if not end_date_str:
            continue
        try:
            end_date = datetime.fromisoformat(end_date_str.replace("Z", "+00:00"))
        except ValueError:
            continue
        if not (now < end_date <= deadline):
            continue

        # Extract YES token ID (first in clobTokenIds)
        raw_ids = m.get("clobTokenIds", "[]")
        try:
            ids: list[str] = json.loads(raw_ids) if isinstance(raw_ids, str) else raw_ids
        except (json.JSONDecodeError, TypeError):
            continue
        if not ids:
            continue

        token_ids.append(ids[0])
        logger.debug(
            "gamma_market_discovered",
            question=m.get("question", "")[:60],
            volume_24h=round(volume_24h),
            end_date=end_date_str[:10],
        )

    logger.info("gamma_discovery_complete", found=len(token_ids))
    return token_ids


def _compute_liquidity_score(
    yes_volume: float,
    no_volume: float,
    spread: float,
    min_liquidity: float,
) -> float:
    """
    Composite liquidity score in [0, 1].

    Factors:
    - Volume score: total 24h volume relative to min_liquidity threshold.
    - Spread score: penalizes wide spreads (0 = tight, 1 = wide spread).

    Returns:
        Float in [0.0, 1.0]. Higher is more liquid.
    """
    total_volume = yes_volume + no_volume
    volume_score = min(total_volume / (min_liquidity * 2), 1.0)  # cap at 1
    # Spread in [0, 1] range (0.01 = 1 cent spread on a 0-1 binary market)
    spread_penalty = min(spread / 0.10, 1.0)  # 10% spread = fully illiquid
    raw = volume_score * (1.0 - spread_penalty)
    return round(max(0.0, min(1.0, raw)), 4)


class CLOBClient:
    """
    HTTP client for Polymarket CLOB REST API.

    Fetches orderbook data for a given token_id (market).
    Authentication is optional for public endpoints.

    Usage:
        async with CLOBClient() as client:
            event = await client.fetch_orderbook(token_id)
    """

    def __init__(self) -> None:
        self._settings = get_settings()
        self._http: httpx.AsyncClient | None = None

    async def __aenter__(self) -> "CLOBClient":
        headers: dict[str, str] = {"Accept": "application/json"}
        api_key = self._settings.polymarket_api_key
        if api_key:
            headers["POLY_API_KEY"] = api_key
        self._http = httpx.AsyncClient(
            base_url=self._settings.polymarket_clob_url,
            headers=headers,
            timeout=10.0,
        )
        return self

    async def __aexit__(self, *_: object) -> None:
        if self._http:
            await self._http.aclose()

    async def fetch_orderbook(self, token_id: str) -> MarketEvent | None:
        """
        Fetch the current orderbook for a single Polymarket token.

        Args:
            token_id: The Polymarket token/market ID (hex string).

        Returns:
            A MarketEvent(orderbook_update) or None on error.
        """
        assert self._http is not None, "Use async with CLOBClient() as c:"
        log = logger.bind(token_id=token_id)

        try:
            resp = await self._http.get(f"/book?token_id={token_id}")
            resp.raise_for_status()
            data: dict[str, Any] = resp.json()
        except httpx.HTTPStatusError as exc:
            log.error(
                "clob_http_error",
                status=exc.response.status_code,
                error=str(exc),
            )
            return None
        except Exception as exc:
            log.error("clob_fetch_error", error=str(exc))
            return None

        return self._parse_book(token_id, data, log)

    def _parse_book(
        self,
        token_id: str,
        data: dict[str, Any],
        log,
    ) -> MarketEvent | None:
        """
        Parse raw CLOB API book response into a MarketEvent.

        Polymarket book response structure:
            {
              "bids": [{"price": "0.62", "size": "100"}, ...],
              "asks": [{"price": "0.64", "size": "200"}, ...],
              "market": "0x...",
              "asset_id": "...",
              "volume": "5000"
            }
        YES token: bids/asks are YES prices.
        NO = 1 - YES (binary market invariant).
        """
        try:
            bids: list[dict] = data.get("bids", [])
            asks: list[dict] = data.get("asks", [])

            if not bids or not asks:
                log.warning("clob_empty_book")
                return None

            yes_best_bid = float(bids[0]["price"])
            yes_best_ask = float(asks[0]["price"])
            no_best_bid = round(1.0 - yes_best_ask, 6)
            no_best_ask = round(1.0 - yes_best_bid, 6)
            spread = round(yes_best_ask - yes_best_bid, 6)
            mid_price = round((yes_best_bid + yes_best_ask) / 2, 6)

            # Volume from API (total for this token)
            yes_volume_24h = float(data.get("volume", 0))
            no_volume_24h = float(data.get("volume", 0))  # symmetric proxy

            min_liq = self._settings.risk_min_liquidity_usd
            liquidity_score = _compute_liquidity_score(
                yes_volume_24h, no_volume_24h, spread, min_liq
            )

            payload = OrderbookPayload(
                yes_best_bid=yes_best_bid,
                yes_best_ask=yes_best_ask,
                no_best_bid=no_best_bid,
                no_best_ask=no_best_ask,
                yes_volume_24h=yes_volume_24h,
                no_volume_24h=no_volume_24h,
                spread=spread,
                mid_price=mid_price,
                liquidity_score=liquidity_score,
            )

            event = MarketEvent(
                source=EventSource.POLYMARKET,
                event_type=EventType.ORDERBOOK_UPDATE,
                market_id=token_id,
                data=payload.model_dump(),
            )
            log.debug(
                "clob_book_parsed",
                mid=mid_price,
                spread=spread,
                liquidity=liquidity_score,
            )
            return event

        except (KeyError, ValueError, IndexError) as exc:
            log.error("clob_parse_error", error=str(exc), raw=data)
            return None
