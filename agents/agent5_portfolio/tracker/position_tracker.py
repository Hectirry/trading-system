"""
Position Tracker — Agent 5 Portfolio Manager.

Maintains the lifecycle of every position: open → closed | cancelled.

Positions are persisted in Redis:
    portfolio:positions:open    — JSON list of open Position dicts
    portfolio:positions:closed  — JSON list of closed Position dicts

Market resolution is detected by subscribing to Redis channel
"market_events" and listening for event_type == "resolved".
A manual resolution can also be recorded via record_resolution().

Polling every 5 minutes cross-checks open positions against a
"portfolio:market_resolutions" hash  {market_id: "YES"|"NO"}
that any process can write to.
"""
from __future__ import annotations

import asyncio
import json
import uuid
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from typing import Callable, Coroutine

import structlog

logger = structlog.get_logger(__name__)

REDIS_OPEN_KEY = "portfolio:positions:open"
REDIS_CLOSED_KEY = "portfolio:positions:closed"
REDIS_RESOLUTIONS_KEY = "portfolio:market_resolutions"

_POLL_INTERVAL_S = 300.0  # 5 minutes

ResolutionCallback = Callable[[str, str], Coroutine]  # (market_id, wins_direction)


@dataclass
class Position:
    position_id: str
    signal_id: str
    market_id: str
    market_question: str
    direccion: str              # YES | NO
    size_usd: float
    precio_entrada: float
    timestamp_entrada: str      # ISO
    estado: str = "open"        # open | closed | cancelled
    precio_cierre: float | None = None
    pnl_usd: float | None = None
    duracion_horas: float | None = None
    timestamp_cierre: str | None = None

    def to_dict(self) -> dict:
        return asdict(self)

    @classmethod
    def from_dict(cls, d: dict) -> "Position":
        return cls(**d)


class PositionTracker:
    """
    Tracks open and closed positions, persists to Redis.

    resolution_callback is called whenever a market is detected as resolved.
    It should close related trades in PnLTracker.
    """

    def __init__(
        self,
        redis=None,
        resolution_callback: ResolutionCallback | None = None,
        poll_interval_s: float = _POLL_INTERVAL_S,
    ) -> None:
        self._redis = redis
        self._on_resolved = resolution_callback
        self._interval = poll_interval_s
        self._open: dict[str, Position] = {}   # position_id → Position
        self._closed: list[Position] = []

    # ------------------------------------------------------------------
    # Lifecycle
    # ------------------------------------------------------------------

    async def load_from_redis(self) -> None:
        if self._redis is None:
            return
        try:
            raw_open = await self._redis.get(REDIS_OPEN_KEY)
            raw_closed = await self._redis.get(REDIS_CLOSED_KEY)
            if raw_open:
                for d in json.loads(raw_open):
                    p = Position.from_dict(d)
                    self._open[p.position_id] = p
            if raw_closed:
                self._closed = [Position.from_dict(d) for d in json.loads(raw_closed)]
            logger.info(
                "position_tracker_loaded",
                open=len(self._open),
                closed=len(self._closed),
            )
        except Exception as exc:
            logger.error("position_tracker_load_error", error=str(exc))

    async def _persist(self) -> None:
        if self._redis is None:
            return
        try:
            await self._redis.set(
                REDIS_OPEN_KEY,
                json.dumps([p.to_dict() for p in self._open.values()]),
            )
            await self._redis.set(
                REDIS_CLOSED_KEY,
                json.dumps([p.to_dict() for p in self._closed]),
            )
        except Exception as exc:
            logger.error("position_tracker_persist_error", error=str(exc))

    # ------------------------------------------------------------------
    # Position management
    # ------------------------------------------------------------------

    async def open_position(self, report: dict) -> str | None:
        """
        Open a new position from an ExecutionReport dict.
        Returns position_id or None if not actionable.
        """
        orders = report.get("orders", [])
        filled = [o for o in orders if o.get("status") in ("filled", "dry_run")]
        if not filled:
            return None

        first = filled[0]
        precio = first.get("precio_ejecutado") or 0.0
        if precio <= 0:
            return None

        size_usd = sum(o.get("size_filled_usd", 0) for o in filled)
        pos = Position(
            position_id=str(uuid.uuid4()),
            signal_id=report.get("signal_id", ""),
            market_id=report.get("market_id", ""),
            market_question=report.get("market_question", report.get("signal_id", "")),
            direccion=first.get("direccion", "YES"),
            size_usd=round(size_usd, 4),
            precio_entrada=round(precio, 6),
            timestamp_entrada=datetime.now(timezone.utc).isoformat(),
        )
        self._open[pos.position_id] = pos
        await self._persist()
        logger.info(
            "position_opened",
            position_id=pos.position_id,
            market_id=pos.market_id,
            size_usd=pos.size_usd,
        )
        return pos.position_id

    async def record_resolution(
        self,
        market_id: str,
        wins_direction: str,    # "YES" | "NO"
        precio_resolucion: float | None = None,
    ) -> list[str]:
        """
        Mark all open positions for market_id as closed.
        Returns list of closed position_ids.
        """
        closed_ids = []
        for pid, pos in list(self._open.items()):
            if pos.market_id != market_id:
                continue

            direction_won = (pos.direccion == wins_direction)
            p_close = precio_resolucion if precio_resolucion is not None else (
                1.0 if direction_won else 0.0
            )

            contratos = pos.size_usd / pos.precio_entrada
            pnl = round((p_close - pos.precio_entrada) * contratos, 4)

            now = datetime.now(timezone.utc)
            entrada_dt = datetime.fromisoformat(pos.timestamp_entrada)
            duracion = round((now - entrada_dt).total_seconds() / 3600, 2)

            pos.estado = "closed"
            pos.precio_cierre = p_close
            pos.pnl_usd = pnl
            pos.timestamp_cierre = now.isoformat()
            pos.duracion_horas = duracion

            self._closed.append(pos)
            del self._open[pid]
            closed_ids.append(pid)
            logger.info(
                "position_closed",
                position_id=pid,
                market_id=market_id,
                pnl_usd=pnl,
                duracion_horas=duracion,
            )

        if closed_ids:
            await self._persist()
            if self._on_resolved:
                await self._on_resolved(market_id, wins_direction)

        return closed_ids

    async def cancel_position(self, signal_id: str, reason: str = "") -> bool:
        """Cancel open position by signal_id (e.g. risk override)."""
        for pid, pos in list(self._open.items()):
            if pos.signal_id == signal_id:
                pos.estado = "cancelled"
                pos.timestamp_cierre = datetime.now(timezone.utc).isoformat()
                self._closed.append(pos)
                del self._open[pid]
                await self._persist()
                logger.info("position_cancelled", position_id=pid, reason=reason)
                return True
        return False

    # ------------------------------------------------------------------
    # Background resolution polling
    # ------------------------------------------------------------------

    async def run_resolution_poller(self, stop_event: asyncio.Event) -> None:
        """
        Polls 'portfolio:market_resolutions' every 5 minutes.
        Closes any open positions for resolved markets.
        """
        logger.info("resolution_poller_started", interval_s=self._interval)
        while not stop_event.is_set():
            await self._check_resolutions()
            try:
                await asyncio.wait_for(stop_event.wait(), timeout=self._interval)
            except asyncio.TimeoutError:
                pass

    async def _check_resolutions(self) -> None:
        if self._redis is None or not self._open:
            return
        try:
            resolutions = await self._redis.hgetall(REDIS_RESOLUTIONS_KEY)
            for market_id, wins_direction in resolutions.items():
                open_for_market = [
                    p for p in self._open.values()
                    if p.market_id == market_id
                ]
                if open_for_market:
                    logger.info(
                        "resolution_detected",
                        market_id=market_id,
                        wins=wins_direction,
                        positions=len(open_for_market),
                    )
                    await self.record_resolution(market_id, wins_direction)
        except Exception as exc:
            logger.error("resolution_poll_error", error=str(exc))

    # ------------------------------------------------------------------
    # Accessors
    # ------------------------------------------------------------------

    def get_open(self) -> list[Position]:
        return list(self._open.values())

    def get_closed(self) -> list[Position]:
        return list(self._closed)

    def get_summary(self) -> dict:
        return {
            "posiciones_abiertas": len(self._open),
            "posiciones_cerradas": len(self._closed),
        }
