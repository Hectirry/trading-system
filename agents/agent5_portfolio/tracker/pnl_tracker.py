"""
PnL Tracker — Agent 5 Portfolio Manager.

Registers every ExecutionReport as a trade and calculates PnL upon resolution.

PnL formula:
    contratos  = size_usd / precio_entrada
    pnl_usd    = (precio_resolucion - precio_entrada) * contratos

Resolution prices:
    Direction wins  → precio_resolucion = 1.0
    Direction loses → precio_resolucion = 0.0

Persists all state to Redis so restarts are lossless.
Redis keys:
    portfolio:trades          — JSON list of all Trade dicts
    portfolio:pnl_dia         — float, resets at UTC midnight
    portfolio:pnl_total       — float, cumulative
    portfolio:pnl_dia_date    — YYYY-MM-DD string, for reset detection
"""
from __future__ import annotations

import json
import uuid
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone, date
from typing import Literal

import structlog

logger = structlog.get_logger(__name__)

REDIS_TRADES_KEY = "portfolio:trades"
REDIS_PNL_DIA_KEY = "portfolio:pnl_dia"
REDIS_PNL_TOTAL_KEY = "portfolio:pnl_total"
REDIS_PNL_DIA_DATE_KEY = "portfolio:pnl_dia_date"


@dataclass
class Trade:
    trade_id: str
    signal_id: str
    market_id: str
    market_question: str
    direccion: str                  # YES | NO
    size_usd: float
    precio_entrada: float
    timestamp_entrada: str          # ISO format
    modo: str                       # dry_run | live
    tipo_estrategia: str            # arbitrage | copy_trading | cvd_flow
    estado: str = "open"            # open | closed
    precio_cierre: float | None = None
    pnl_usd: float | None = None
    timestamp_cierre: str | None = None

    def to_dict(self) -> dict:
        return asdict(self)

    @classmethod
    def from_dict(cls, d: dict) -> "Trade":
        return cls(**d)


class PnLTracker:
    """
    Tracks trades and computes portfolio PnL metrics in real time.

    All trades are kept in memory (loaded from Redis on init).
    Writes back to Redis on every change.
    """

    def __init__(self, redis=None) -> None:
        self._redis = redis
        self._trades: list[Trade] = []
        self._loaded = False

    # ------------------------------------------------------------------
    # Lifecycle
    # ------------------------------------------------------------------

    async def load_from_redis(self) -> None:
        """Load persisted trades from Redis on startup."""
        if self._redis is None:
            return
        try:
            raw = await self._redis.get(REDIS_TRADES_KEY)
            if raw:
                data = json.loads(raw)
                self._trades = [Trade.from_dict(t) for t in data]
                logger.info("pnl_tracker_loaded", trades=len(self._trades))
        except Exception as exc:
            logger.error("pnl_tracker_load_error", error=str(exc))
        self._loaded = True

    async def _persist(self) -> None:
        if self._redis is None:
            return
        try:
            payload = json.dumps([t.to_dict() for t in self._trades])
            await self._redis.set(REDIS_TRADES_KEY, payload)
            metrics = self.metrics()
            today = date.today().isoformat()
            await self._redis.set(REDIS_PNL_DIA_KEY, str(metrics["pnl_dia_usd"]))
            await self._redis.set(REDIS_PNL_TOTAL_KEY, str(metrics["pnl_total_usd"]))
            await self._redis.set(REDIS_PNL_DIA_DATE_KEY, today)
        except Exception as exc:
            logger.error("pnl_tracker_persist_error", error=str(exc))

    # ------------------------------------------------------------------
    # Trade registration
    # ------------------------------------------------------------------

    async def register_execution(self, report: dict) -> str | None:
        """
        Register an ExecutionReport dict as an open trade.
        Returns trade_id or None if not actionable.
        """
        orders = report.get("orders", [])
        if not orders:
            return None

        filled = [o for o in orders if o.get("status") in ("filled", "dry_run")]
        if not filled:
            return None

        first = filled[0]
        precio_entrada = first.get("precio_ejecutado") or 0.0
        if precio_entrada <= 0:
            return None

        size_usd = sum(o.get("size_filled_usd", 0) for o in filled)
        trade = Trade(
            trade_id=str(uuid.uuid4()),
            signal_id=report.get("signal_id", ""),
            market_id=report.get("market_id", ""),
            market_question=report.get("market_question", report.get("signal_id", "")),
            direccion=first.get("direccion", "YES"),
            size_usd=round(size_usd, 4),
            precio_entrada=round(precio_entrada, 6),
            timestamp_entrada=datetime.now(timezone.utc).isoformat(),
            modo=report.get("modo", "dry_run"),
            tipo_estrategia=report.get("tipo_estrategia", "unknown"),
        )
        self._trades.append(trade)
        await self._persist()
        logger.info(
            "trade_registered",
            trade_id=trade.trade_id,
            size_usd=trade.size_usd,
            precio=trade.precio_entrada,
            modo=trade.modo,
        )
        return trade.trade_id

    async def record_resolution(
        self,
        market_id: str,
        wins_direction: str,   # "YES" or "NO" — which side won
    ) -> list[str]:
        """
        Close all open trades for market_id.
        Returns list of closed trade_ids.
        """
        closed_ids = []
        for trade in self._trades:
            if trade.market_id != market_id or trade.estado != "open":
                continue

            direction_won = (trade.direccion == wins_direction)
            precio_resolucion = 1.0 if direction_won else 0.0
            contratos = trade.size_usd / trade.precio_entrada
            pnl = round((precio_resolucion - trade.precio_entrada) * contratos, 4)

            trade.estado = "closed"
            trade.precio_cierre = precio_resolucion
            trade.pnl_usd = pnl
            trade.timestamp_cierre = datetime.now(timezone.utc).isoformat()

            closed_ids.append(trade.trade_id)
            logger.info(
                "trade_closed",
                trade_id=trade.trade_id,
                market_id=market_id,
                pnl_usd=pnl,
                direction_won=direction_won,
            )

        if closed_ids:
            await self._persist()

        return closed_ids

    # ------------------------------------------------------------------
    # Metrics
    # ------------------------------------------------------------------

    def metrics(self) -> dict:
        """Compute all PnL metrics from current trade state."""
        today = date.today().isoformat()
        closed = [t for t in self._trades if t.estado == "closed" and t.pnl_usd is not None]
        open_trades = [t for t in self._trades if t.estado == "open"]

        # Today's trades (by entry date)
        today_closed = [
            t for t in closed
            if t.timestamp_cierre and t.timestamp_cierre[:10] == today
        ]

        pnl_total = round(sum(t.pnl_usd for t in closed), 4)
        pnl_dia = round(sum(t.pnl_usd for t in today_closed), 4)

        wins = [t.pnl_usd for t in closed if t.pnl_usd > 0]
        losses = [t.pnl_usd for t in closed if t.pnl_usd <= 0]

        win_rate = len(wins) / len(closed) if closed else 0.0
        avg_win = round(sum(wins) / len(wins), 4) if wins else 0.0
        avg_loss = round(sum(losses) / len(losses), 4) if losses else 0.0

        sum_losses = abs(sum(losses))
        profit_factor = round(sum(wins) / sum_losses, 4) if sum_losses > 0 else 0.0

        capital_base = 1000.0  # from CLAUDE.md
        pnl_total_pct = round(pnl_total / capital_base * 100, 4) if capital_base > 0 else 0.0
        pnl_dia_pct = round(pnl_dia / capital_base * 100, 4) if capital_base > 0 else 0.0

        return {
            "pnl_dia_usd": pnl_dia,
            "pnl_dia_pct": pnl_dia_pct,
            "pnl_total_usd": pnl_total,
            "pnl_total_pct": pnl_total_pct,
            "win_rate": round(win_rate, 4),
            "avg_win_usd": avg_win,
            "avg_loss_usd": avg_loss,
            "profit_factor": profit_factor,
            "trades_total": len(self._trades),
            "trades_abiertos": len(open_trades),
            "trades_cerrados": len(closed),
            "trades_ganadores": len(wins),
            "trades_perdedores": len(losses),
        }

    def get_open_trades(self) -> list[Trade]:
        return [t for t in self._trades if t.estado == "open"]

    def get_closed_trades(self) -> list[Trade]:
        return [t for t in self._trades if t.estado == "closed"]

    def get_trades_by_strategy(self) -> dict[str, list[Trade]]:
        result: dict[str, list[Trade]] = {}
        for t in self._trades:
            result.setdefault(t.tipo_estrategia, []).append(t)
        return result
