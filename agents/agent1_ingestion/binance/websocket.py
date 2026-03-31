"""
Binance trade-stream WebSocket consumer.

Connects to `wss://stream.binance.com:9443/ws/<symbol>@trade` for each
configured symbol. On disconnect, reconnects with exponential backoff
(cap 60s). If one symbol's stream fails, others keep running.

Yields MarketEvent(cvd_update) after each trade is processed.
"""
from __future__ import annotations

import asyncio
import json
from collections import deque
from typing import AsyncGenerator

import structlog
import websockets
from websockets.exceptions import ConnectionClosed

from agents.agent1_ingestion.binance.cvd import CVDTracker
from agents.agent1_ingestion.schemas.events import (
    EventSource,
    EventType,
    MarketEvent,
)
from config.settings import get_settings

logger = structlog.get_logger(__name__)

_BACKOFF_BASE = 1.0   # seconds
_BACKOFF_CAP  = 60.0  # seconds


class BinanceWebSocket:
    """
    Manages WebSocket streams for multiple Binance symbols.

    One CVDTracker per symbol is maintained in memory.
    History of published events is kept in a deque(maxlen=1000).

    Usage:
        async with BinanceWebSocket() as bws:
            async for event in bws.stream():
                await publisher.publish(event)
    """

    def __init__(self) -> None:
        self._settings = get_settings()
        symbols = self._settings.binance_symbol_list
        self._trackers: dict[str, CVDTracker] = {
            s: CVDTracker(s, self._settings.cvd_absorption_multiplier)
            for s in symbols
        }
        self._history: deque[MarketEvent] = deque(maxlen=1000)
        self._queue: asyncio.Queue[MarketEvent] = asyncio.Queue()
        self._tasks: list[asyncio.Task] = []

    # ------------------------------------------------------------------
    # Lifecycle
    # ------------------------------------------------------------------

    async def __aenter__(self) -> "BinanceWebSocket":
        return self

    async def __aexit__(self, *_: object) -> None:
        for task in self._tasks:
            task.cancel()
        if self._tasks:
            await asyncio.gather(*self._tasks, return_exceptions=True)

    # ------------------------------------------------------------------
    # Streaming interface
    # ------------------------------------------------------------------

    async def stream(self) -> AsyncGenerator[MarketEvent, None]:
        """
        Async generator that yields CVD MarketEvents.

        Starts one background task per symbol, each with its own
        reconnect loop. Events flow through a shared asyncio.Queue.
        """
        for symbol in self._trackers:
            task = asyncio.create_task(
                self._symbol_loop(symbol),
                name=f"binance_ws_{symbol}",
            )
            self._tasks.append(task)

        while True:
            event = await self._queue.get()
            self._history.append(event)
            yield event

    # ------------------------------------------------------------------
    # Per-symbol reconnect loop
    # ------------------------------------------------------------------

    async def _symbol_loop(self, symbol: str) -> None:
        """
        Reconnect loop for a single symbol stream.

        Retries with exponential backoff on any connection failure.
        Never raises — isolated failure per symbol.
        """
        backoff = _BACKOFF_BASE
        ws_base = self._settings.binance_ws_url
        url = f"{ws_base}/{symbol.lower()}@trade"
        log = logger.bind(symbol=symbol, url=url)

        while True:
            try:
                log.info("binance_ws_connecting")
                async with websockets.connect(url, ping_interval=20) as ws:
                    backoff = _BACKOFF_BASE  # reset on successful connect
                    log.info("binance_ws_connected")
                    await self._consume(ws, symbol, log)
            except ConnectionClosed as exc:
                log.warning("binance_ws_closed", reason=str(exc), retry_in=backoff)
            except Exception as exc:
                log.error("binance_ws_error", error=str(exc), retry_in=backoff)

            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, _BACKOFF_CAP)

    async def _consume(self, ws, symbol: str, log) -> None:
        """
        Read messages from an open WebSocket and enqueue events.

        Args:
            ws: Active websockets connection.
            symbol: Trading pair string.
            log: Bound structlog logger.
        """
        tracker = self._trackers[symbol]
        async for raw_msg in ws:
            try:
                msg = json.loads(raw_msg)
            except json.JSONDecodeError as exc:
                log.warning("binance_ws_bad_json", error=str(exc))
                continue

            tracker.process_trade(msg)

            # Only emit CVD update if we have a price (at least 1 trade)
            if tracker.price == 0:
                continue

            event = MarketEvent(
                source=EventSource.BINANCE,
                event_type=EventType.CVD_UPDATE,
                market_id=symbol,
                data=tracker.snapshot(),
            )
            await self._queue.put(event)

    # ------------------------------------------------------------------
    # Inspection helpers
    # ------------------------------------------------------------------

    @property
    def history(self) -> deque[MarketEvent]:
        """Read-only view of the in-memory event history (maxlen=1000)."""
        return self._history

    def get_tracker(self, symbol: str) -> CVDTracker | None:
        """Return the CVDTracker for a symbol, or None if not tracked."""
        return self._trackers.get(symbol.upper())
