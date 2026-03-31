"""
Portfolio state manager — all state persisted in Redis.

Redis keys (all prefixed risk:):
  risk:capital_total         float  — running capital (updated on close)
  risk:capital_disponible    float  — capital not locked in open positions
  risk:posiciones_abiertas   JSON   — list of open position dicts
  risk:pnl_historico         JSON   — list of {fecha, pnl_usd, signal_id}
  risk:drawdown_actual       float  — current drawdown fraction (0-1)
  risk:peak_capital          float  — highest capital reached (for drawdown)
  risk:modo_conservador      str    — "true" / "false"
  risk:stats:{estrategia}    JSON   — {trades, wins, total_pnl}
"""
from __future__ import annotations

import json
from datetime import datetime, timezone
from typing import Any

import redis.asyncio as aioredis
import structlog

logger = structlog.get_logger(__name__)

# Redis key constants
K_CAPITAL_TOTAL      = "risk:capital_total"
K_CAPITAL_DISPONIBLE = "risk:capital_disponible"
K_POSICIONES         = "risk:posiciones_abiertas"
K_PNL_HISTORICO      = "risk:pnl_historico"
K_DRAWDOWN           = "risk:drawdown_actual"
K_PEAK_CAPITAL       = "risk:peak_capital"
K_MODO_CONSERVADOR   = "risk:modo_conservador"
K_STATS_PREFIX       = "risk:stats:"


class PortfolioState:
    """
    Async interface to the portfolio state stored in Redis.

    All mutating methods use pipelines for atomicity.
    Never raises on Redis errors — logs critical and returns safe defaults.
    """

    def __init__(self, redis: aioredis.Redis, capital_inicial: float) -> None:
        self._redis = redis
        self._capital_inicial = capital_inicial

    # ------------------------------------------------------------------
    # Lifecycle
    # ------------------------------------------------------------------

    async def initialize(self) -> None:
        """Seed Redis with initial state if the keys don't exist yet."""
        existing = await self._redis.get(K_CAPITAL_TOTAL)
        if existing is not None:
            logger.info(
                "portfolio_state_loaded",
                capital_total=float(existing),
            )
            return

        pipe = self._redis.pipeline()
        pipe.set(K_CAPITAL_TOTAL,      self._capital_inicial)
        pipe.set(K_CAPITAL_DISPONIBLE, self._capital_inicial)
        pipe.set(K_POSICIONES,         json.dumps([]))
        pipe.set(K_PNL_HISTORICO,      json.dumps([]))
        pipe.set(K_DRAWDOWN,           0.0)
        pipe.set(K_PEAK_CAPITAL,       self._capital_inicial)
        pipe.set(K_MODO_CONSERVADOR,   "false")
        await pipe.execute()
        logger.info(
            "portfolio_state_initialized",
            capital_inicial=self._capital_inicial,
        )

    # ------------------------------------------------------------------
    # Read
    # ------------------------------------------------------------------

    async def get_portfolio_state(self) -> dict[str, Any]:
        """Return the complete portfolio state as a plain dict."""
        try:
            pipe = self._redis.pipeline()
            pipe.get(K_CAPITAL_TOTAL)
            pipe.get(K_CAPITAL_DISPONIBLE)
            pipe.get(K_POSICIONES)
            pipe.get(K_PNL_HISTORICO)
            pipe.get(K_DRAWDOWN)
            pipe.get(K_PEAK_CAPITAL)
            pipe.get(K_MODO_CONSERVADOR)
            results = await pipe.execute()
        except Exception as exc:
            logger.critical("portfolio_state_read_error", error=str(exc))
            return self._default_state()

        return {
            "capital_total":       float(results[0] or self._capital_inicial),
            "capital_disponible":  float(results[1] or self._capital_inicial),
            "posiciones_abiertas": json.loads(results[2] or "[]"),
            "pnl_historico":       json.loads(results[3] or "[]"),
            "drawdown_actual":     float(results[4] or 0.0),
            "peak_capital":        float(results[5] or self._capital_inicial),
            "modo_conservador":    (results[6] or "false").lower() == "true",
        }

    def _default_state(self) -> dict[str, Any]:
        return {
            "capital_total":       self._capital_inicial,
            "capital_disponible":  self._capital_inicial,
            "posiciones_abiertas": [],
            "pnl_historico":       [],
            "drawdown_actual":     0.0,
            "peak_capital":        self._capital_inicial,
            "modo_conservador":    False,
        }

    # ------------------------------------------------------------------
    # Write — positions
    # ------------------------------------------------------------------

    async def update_position_opened(
        self,
        signal_id: str,
        size_usd: float,
        market_id: str,
        market_question: str,
        direction: str,
        tipo: str,
        precio_entrada: float,
    ) -> None:
        """Record a new open position and deduct capital."""
        state = await self.get_portfolio_state()

        nueva_posicion = {
            "signal_id":      signal_id,
            "market_id":      market_id,
            "market_question": market_question,
            "direction":      direction,
            "tipo":           tipo,
            "size_usd":       size_usd,
            "precio_entrada": precio_entrada,
            "opened_at":      datetime.now(timezone.utc).isoformat(),
        }

        posiciones = state["posiciones_abiertas"]
        posiciones.append(nueva_posicion)
        nuevo_disponible = max(0.0, state["capital_disponible"] - size_usd)

        try:
            pipe = self._redis.pipeline()
            pipe.set(K_POSICIONES,         json.dumps(posiciones))
            pipe.set(K_CAPITAL_DISPONIBLE, nuevo_disponible)
            await pipe.execute()
        except Exception as exc:
            logger.critical("position_open_write_error", error=str(exc))
            return

        logger.info(
            "position_opened",
            signal_id=signal_id,
            market_id=market_id[:16],
            size_usd=size_usd,
            capital_disponible=round(nuevo_disponible, 2),
        )

    async def update_position_closed(
        self, signal_id: str, pnl_usd: float
    ) -> None:
        """Close a position, update PnL history, and recalculate drawdown."""
        state = await self.get_portfolio_state()

        posiciones = state["posiciones_abiertas"]
        cerrada = None
        restantes = []
        for p in posiciones:
            if p["signal_id"] == signal_id:
                cerrada = p
            else:
                restantes.append(p)

        if cerrada is None:
            logger.warning("position_close_not_found", signal_id=signal_id)
            return

        size_usd        = cerrada["size_usd"]
        nuevo_disponible = state["capital_disponible"] + size_usd + pnl_usd
        nuevo_total      = state["capital_total"] + pnl_usd
        nuevo_peak       = max(state["peak_capital"], nuevo_total)

        drawdown = 0.0
        if nuevo_peak > 0:
            drawdown = max(0.0, (nuevo_peak - nuevo_total) / nuevo_peak)

        pnl_historico = state["pnl_historico"]
        pnl_historico.append({
            "fecha":     datetime.now(timezone.utc).isoformat()[:10],
            "pnl_usd":   pnl_usd,
            "signal_id": signal_id,
        })

        try:
            pipe = self._redis.pipeline()
            pipe.set(K_POSICIONES,         json.dumps(restantes))
            pipe.set(K_CAPITAL_DISPONIBLE, nuevo_disponible)
            pipe.set(K_CAPITAL_TOTAL,      nuevo_total)
            pipe.set(K_PNL_HISTORICO,      json.dumps(pnl_historico))
            pipe.set(K_PEAK_CAPITAL,       nuevo_peak)
            pipe.set(K_DRAWDOWN,           drawdown)
            if drawdown >= 0.15:
                pipe.set(K_MODO_CONSERVADOR, "true")
            await pipe.execute()
        except Exception as exc:
            logger.critical("position_close_write_error", error=str(exc))
            return

        if drawdown >= 0.15:
            logger.warning(
                "modo_conservador_activado_automaticamente",
                drawdown_pct=round(drawdown * 100, 2),
            )

        logger.info(
            "position_closed",
            signal_id=signal_id,
            pnl_usd=round(pnl_usd, 2),
            capital_total=round(nuevo_total, 2),
            drawdown_pct=round(drawdown * 100, 2),
        )

    # ------------------------------------------------------------------
    # Derived metrics
    # ------------------------------------------------------------------

    async def calcular_drawdown_actual(self) -> float:
        """Current drawdown as a fraction (0.0–1.0)."""
        state = await self.get_portfolio_state()
        peak = state["peak_capital"]
        current = state["capital_total"]
        if peak <= 0:
            return 0.0
        return max(0.0, (peak - current) / peak)

    async def calcular_exposicion_por_estrategia(self) -> dict[str, float]:
        """Sum of open position sizes grouped by strategy type."""
        state = await self.get_portfolio_state()
        exposicion: dict[str, float] = {}
        for p in state["posiciones_abiertas"]:
            tipo = p.get("tipo", "unknown")
            exposicion[tipo] = exposicion.get(tipo, 0.0) + p.get("size_usd", 0.0)
        return exposicion

    # ------------------------------------------------------------------
    # Mode control
    # ------------------------------------------------------------------

    async def activar_modo_conservador(self) -> None:
        await self._redis.set(K_MODO_CONSERVADOR, "true")
        logger.warning("modo_conservador_activado_manualmente")

    async def resetear_modo_conservador(self) -> None:
        """Manual reset only — never called automatically."""
        await self._redis.set(K_MODO_CONSERVADOR, "false")
        logger.info("modo_conservador_reseteado")

    # ------------------------------------------------------------------
    # Strategy stats
    # ------------------------------------------------------------------

    async def get_stats(self, estrategia: str) -> dict[str, Any]:
        try:
            raw = await self._redis.get(f"{K_STATS_PREFIX}{estrategia}")
        except Exception as exc:
            logger.critical("stats_read_error", error=str(exc))
            raw = None
        if raw is None:
            return {"trades": 0, "wins": 0, "total_pnl": 0.0}
        return json.loads(raw)

    async def update_stats(
        self, estrategia: str, pnl_usd: float, won: bool
    ) -> None:
        stats = await self.get_stats(estrategia)
        stats["trades"]    += 1
        stats["wins"]      += (1 if won else 0)
        stats["total_pnl"] += pnl_usd
        try:
            await self._redis.set(
                f"{K_STATS_PREFIX}{estrategia}", json.dumps(stats)
            )
        except Exception as exc:
            logger.critical("stats_write_error", error=str(exc))
