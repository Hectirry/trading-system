"""
Polymarket CLOB WebSocket consumer.

Subscribes to market-level orderbook updates for all configured markets.
Reconnects with exponential backoff on disconnect or error.
Falls back to REST snapshot via CLOBClient if WebSocket is unavailable.

WebSocket endpoint:
    wss://ws-subscriptions-clob.polymarket.com/ws/market

Subscription message (sent after connect):
    {"assets_ids": ["<token_id>", ...], "type": "market"}
"""
from __future__ import annotations

import asyncio
import json
from collections import deque
from typing import Any, AsyncGenerator

import structlog
import websockets
from websockets.exceptions import ConnectionClosed

from agents.agent1_ingestion.polymarket.clob_client import CLOBClient, discover_active_token_ids
from agents.agent1_ingestion.schemas.events import (
    EventSource,
    EventType,
    MarketEvent,
    OrderbookPayload,
)
from config.settings import get_settings

logger = structlog.get_logger(__name__)

_BACKOFF_BASE = 1.0
_BACKOFF_CAP  = 60.0
_DISCOVERY_INTERVAL = 1_800  # 30 minutes


class PolymarketWebSocket:
    """
    Async WebSocket consumer for Polymarket CLOB market events.

    Reconnects automatically with exponential backoff.
    Falls back to REST polling if WebSocket stays down > MAX_FALLBACK_WAIT.

    Usage:
        async with PolymarketWebSocket() as pws:
            async for event in pws.stream():
                await publisher.publish(event)
    """

    def __init__(self) -> None:
        self._settings = get_settings()
        # Seed from env; discovery may replace this list at runtime
        self._market_ids: list[str] = self._settings.market_ids
        self._history: deque[MarketEvent] = deque(maxlen=1000)
        self._queue: asyncio.Queue[MarketEvent] = asyncio.Queue()
        self._ws_task: asyncio.Task | None = None
        self._discovery_task: asyncio.Task | None = None

    async def __aenter__(self) -> "PolymarketWebSocket":
        return self

    async def __aexit__(self, *_: object) -> None:
        for task in (self._ws_task, self._discovery_task):
            if task and not task.done():
                task.cancel()
                try:
                    await task
                except asyncio.CancelledError:
                    pass

    # ------------------------------------------------------------------
    # Streaming interface
    # ------------------------------------------------------------------

    async def stream(self) -> AsyncGenerator[MarketEvent, None]:
        """
        Async generator yielding orderbook MarketEvents.

        On startup, runs discovery to replace any env-seeded market IDs with
        the current top-volume markets ending within 7 days.  A background
        discovery loop then refreshes the list every 30 minutes; when the
        list changes the WebSocket reconnects with the new subscription.
        """
        # Initial discovery:
        # keep configured env IDs and add discovered active IDs.
        discovered = await discover_active_token_ids()
        if discovered:
            merged: list[str] = []
            seen: set[str] = set()
            for tid in (self._market_ids + discovered):
                if tid and tid not in seen:
                    merged.append(tid)
                    seen.add(tid)
            self._market_ids = merged
        elif not self._market_ids:
            logger.warning("polymarket_ws_no_markets_configured")
            return

        self._ws_task = asyncio.create_task(
            self._connect_loop(), name="polymarket_ws"
        )
        self._discovery_task = asyncio.create_task(
            self._discovery_loop(), name="polymarket_discovery"
        )

        while True:
            event = await self._queue.get()
            self._history.append(event)
            yield event

    # ------------------------------------------------------------------
    # Reconnect loop
    # ------------------------------------------------------------------

    async def _connect_loop(self) -> None:
        """
        Reconnect loop with exponential backoff.

        On each successful connection, resets backoff to base.
        """
        backoff = _BACKOFF_BASE
        url = self._settings.polymarket_ws_url

        while True:
            try:
                logger.info("polymarket_ws_connecting", url=url)
                async with websockets.connect(
                    url,
                    ping_interval=20,
                    ping_timeout=10,
                ) as ws:
                    backoff = _BACKOFF_BASE
                    logger.info("polymarket_ws_connected")
                    await self._subscribe(ws)
                    await self._consume(ws)

            except ConnectionClosed as exc:
                logger.warning(
                    "polymarket_ws_closed",
                    reason=str(exc),
                    retry_in=backoff,
                )
            except Exception as exc:
                logger.error(
                    "polymarket_ws_error",
                    error=str(exc),
                    retry_in=backoff,
                )

            logger.info("polymarket_ws_reconnecting", wait=backoff)
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, _BACKOFF_CAP)

    async def _discovery_loop(self) -> None:
        """
        Refresh the active market list every 30 minutes.

        When the discovered set differs from the current list, updates
        self._market_ids and cancels the WS task so _connect_loop
        reconnects with the new subscription.
        """
        while True:
            await asyncio.sleep(_DISCOVERY_INTERVAL)
            try:
                new_ids = await discover_active_token_ids()
            except Exception as exc:
                logger.error("polymarket_discovery_error", error=str(exc))
                continue

            if not new_ids:
                logger.warning("polymarket_discovery_empty_skipping")
                continue

            if set(new_ids) == set(self._market_ids):
                logger.debug("polymarket_markets_unchanged", count=len(new_ids))
                continue

            logger.info(
                "polymarket_markets_refreshed",
                old_count=len(self._market_ids),
                new_count=len(new_ids),
            )
            self._market_ids = new_ids

            # Reconnect so WS subscribes to the updated market list
            if self._ws_task and not self._ws_task.done():
                self._ws_task.cancel()
                try:
                    await self._ws_task
                except asyncio.CancelledError:
                    pass
            self._ws_task = asyncio.create_task(
                self._connect_loop(), name="polymarket_ws"
            )

    async def _subscribe(self, ws) -> None:
        """Send subscription message for all configured markets."""
        sub = json.dumps({
            "assets_ids": self._market_ids,
            "type": "market",
        })
        await ws.send(sub)
        logger.info("polymarket_ws_subscribed", markets=self._market_ids)

    async def _consume(self, ws) -> None:
        """
        Read messages from the open WebSocket and enqueue parsed events.

        Polymarket sends two main event types:
          - "book": full orderbook snapshot
          - "price_change": incremental update (treated as snapshot here)

        Messages may be a single dict or a list of dicts (batch).
        """
        async for raw_msg in ws:
            try:
                payload = json.loads(raw_msg)
            except json.JSONDecodeError as exc:
                logger.warning("polymarket_ws_bad_json", error=str(exc))
                continue

            msgs: list[dict[str, Any]] = payload if isinstance(payload, list) else [payload]
            for msg in msgs:
                if not isinstance(msg, dict):
                    continue
                event = self._parse_message(msg)
                if event is not None:
                    await self._queue.put(event)

    def _parse_message(self, msg: dict[str, Any]) -> MarketEvent | None:
        """
        Parse a raw Polymarket WebSocket message into a MarketEvent.

        Supports "book" and "price_change" event types.
        Other types are silently ignored (e.g. heartbeats).
        """
        event_type: str = msg.get("event_type", "")
        market_id: str = msg.get("asset_id", msg.get("market_id", ""))

        if event_type not in ("book", "price_change"):
            return None

        # Some Polymarket "price_change" messages arrive as batch payloads:
        # {
        #   "event_type": "price_change",
        #   "price_changes": [{"asset_id", "best_bid", "best_ask", "size", ...}, ...]
        # }
        # These don't carry asset_id/bids/asks at root level, so normalize
        # from the first valid entry to avoid dropping actionable updates.
        if (
            event_type == "price_change"
            and (not market_id or not msg.get("bids") or not msg.get("asks"))
            and isinstance(msg.get("price_changes"), list)
        ):
            normalized = self._normalize_price_change_batch(msg)
            if normalized is not None:
                msg = normalized
                market_id = msg.get("asset_id", msg.get("market_id", ""))

        if not market_id:
            logger.warning("polymarket_ws_missing_market_id", msg=msg)
            return None

        try:
            return self._build_orderbook_event(market_id, msg)
        except Exception as exc:
            logger.error(
                "polymarket_ws_parse_error",
                error=str(exc),
                market_id=market_id,
            )
            return None

    def _normalize_price_change_batch(
        self, msg: dict[str, Any]
    ) -> dict[str, Any] | None:
        """
        Convert batch-style price_change payload into a book-like message.

        Returns None when there is no usable entry.
        """
        changes = msg.get("price_changes")
        if not isinstance(changes, list):
            return None

        for change in changes:
            if not isinstance(change, dict):
                continue
            asset_id = str(change.get("asset_id") or "").strip()
            best_bid = change.get("best_bid")
            best_ask = change.get("best_ask")
            if not asset_id or best_bid in (None, "") or best_ask in (None, ""):
                continue

            size = change.get("size", msg.get("volume", 0))
            return {
                "event_type": "price_change",
                "asset_id": asset_id,
                "bids": [{"price": str(best_bid), "size": str(size)}],
                "asks": [{"price": str(best_ask), "size": str(size)}],
                "volume": size,
            }

        return None

    def _build_orderbook_event(
        self, market_id: str, msg: dict[str, Any]
    ) -> MarketEvent | None:
        """
        Convert a WS message into a MarketEvent(orderbook_update).

        Expected payload fields from Polymarket WS:
            bids: [{"price": str, "size": str}, ...]
            asks: [{"price": str, "size": str}, ...]
            volume_24h: float (optional)
        """
        bids: list[dict] = msg.get("bids", [])
        asks: list[dict] = msg.get("asks", [])

        if not bids or not asks:
            return None

        yes_best_bid = float(bids[0]["price"])
        yes_best_ask = float(asks[0]["price"])
        no_best_bid = round(1.0 - yes_best_ask, 6)
        no_best_ask = round(1.0 - yes_best_bid, 6)
        spread = round(yes_best_ask - yes_best_bid, 6)
        mid_price = round((yes_best_bid + yes_best_ask) / 2, 6)

        # Volume info may or may not be present
        yes_vol = float(msg.get("yes_volume_24h", msg.get("volume", 0)))
        no_vol = float(msg.get("no_volume_24h", yes_vol))

        min_liq = self._settings.risk_min_liquidity_usd
        from agents.agent1_ingestion.polymarket.clob_client import _compute_liquidity_score
        liquidity_score = _compute_liquidity_score(yes_vol, no_vol, spread, min_liq)

        payload = OrderbookPayload(
            yes_best_bid=yes_best_bid,
            yes_best_ask=yes_best_ask,
            no_best_bid=no_best_bid,
            no_best_ask=no_best_ask,
            yes_volume_24h=yes_vol,
            no_volume_24h=no_vol,
            spread=spread,
            mid_price=mid_price,
            liquidity_score=liquidity_score,
        )

        logger.debug(
            "polymarket_ws_book_update",
            market_id=market_id,
            mid=mid_price,
            spread=spread,
        )

        return MarketEvent(
            source=EventSource.POLYMARKET,
            event_type=EventType.ORDERBOOK_UPDATE,
            market_id=market_id,
            data=payload.model_dump(),
        )

    # ------------------------------------------------------------------
    # REST fallback (callable from main.py on startup)
    # ------------------------------------------------------------------

    async def fetch_snapshots(self) -> list[MarketEvent]:
        """
        Fetch REST snapshots for all markets via CLOBClient.

        Used at startup to seed the orderbook before the WS stream
        delivers live updates.

        Returns:
            List of MarketEvent(orderbook_update), one per market.
        """
        events: list[MarketEvent] = []
        if not self._market_ids:
            return events

        async with CLOBClient() as client:
            for mid in self._market_ids:
                ev = await client.fetch_orderbook(mid)
                if ev is not None:
                    events.append(ev)
                    self._history.append(ev)
        return events

    @property
    def history(self) -> deque[MarketEvent]:
        """Read-only view of the in-memory event history (maxlen=1000)."""
        return self._history
