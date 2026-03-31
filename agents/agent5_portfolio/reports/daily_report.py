"""
Daily Report Generator — Agent 5 Portfolio Manager.

Publishes a DAILY_SUMMARY to Redis key "portfolio:daily_summary"
at 22:55 UTC every day, ready for Agent 6 to include in its 23:00 report.

Also publishes to channel "portfolio:daily_summary" for real-time consumers.
"""
from __future__ import annotations

import asyncio
import json
from datetime import datetime, timedelta, timezone

import structlog

logger = structlog.get_logger(__name__)

REDIS_SUMMARY_KEY = "portfolio:daily_summary"
_DEFAULT_HOUR = 22
_DEFAULT_MIN = 55


class DailyReportGenerator:
    """
    Scheduled publisher of daily portfolio summaries.

    Reads live data from PnLTracker and PositionTracker instances
    (passed by reference from main.py so state is always current).
    """

    def __init__(
        self,
        redis=None,
        pnl_tracker=None,
        position_tracker=None,
        rebalancer=None,
        report_hour_utc: int = _DEFAULT_HOUR,
        report_min_utc: int = _DEFAULT_MIN,
    ) -> None:
        self._redis = redis
        self._pnl = pnl_tracker
        self._positions = position_tracker
        self._rebalancer = rebalancer
        self._hour = report_hour_utc
        self._min = report_min_utc
        self._reports_sent = 0

    # ------------------------------------------------------------------
    # Public
    # ------------------------------------------------------------------

    async def run(self, stop_event: asyncio.Event) -> None:
        logger.info(
            "daily_report_generator_started",
            hour_utc=self._hour,
            min_utc=self._min,
        )
        while not stop_event.is_set():
            secs = self._seconds_until_report()
            logger.debug("daily_report_next_seconds", seconds=round(secs))
            try:
                await asyncio.wait_for(stop_event.wait(), timeout=secs)
                break
            except asyncio.TimeoutError:
                pass
            await self.publish_report()

    async def publish_report(self) -> dict:
        """Build and publish daily summary. Returns the summary dict."""
        summary = self._build_summary()
        if self._redis:
            try:
                payload = json.dumps(summary, default=str)
                await self._redis.set(REDIS_SUMMARY_KEY, payload)
                await self._redis.publish(REDIS_SUMMARY_KEY, payload)
            except Exception as exc:
                logger.error("daily_report_publish_error", error=str(exc))

        self._reports_sent += 1
        logger.info(
            "daily_report_published",
            fecha=summary["fecha"],
            pnl_dia_usd=summary["pnl_dia_usd"],
            trades_dia=summary["trades_dia"],
        )
        return summary

    # ------------------------------------------------------------------
    # Internal
    # ------------------------------------------------------------------

    def _build_summary(self) -> dict:
        today = datetime.now(timezone.utc).date().isoformat()

        # PnL metrics
        metrics = self._pnl.metrics() if self._pnl else {}
        pnl_dia_usd = metrics.get("pnl_dia_usd", 0.0)
        pnl_dia_pct = metrics.get("pnl_dia_pct", 0.0)
        win_rate = metrics.get("win_rate", 0.0)

        # Position counts
        pos_summary = self._positions.get_summary() if self._positions else {}

        # Trade breakdown for today
        trades_dia = 0
        trades_dry_run = 0
        trades_live = 0
        mejor_trade: dict | None = None
        peor_trade: dict | None = None
        mercados_conteo: dict[str, int] = {}

        if self._pnl:
            closed = self._pnl.get_closed_trades()
            today_trades = [
                t for t in closed
                if t.timestamp_cierre and t.timestamp_cierre[:10] == today
            ]
            trades_dia = len(today_trades)
            trades_dry_run = sum(1 for t in today_trades if t.modo == "dry_run")
            trades_live = sum(1 for t in today_trades if t.modo == "live")

            if today_trades:
                best = max(today_trades, key=lambda t: t.pnl_usd or 0.0)
                worst = min(today_trades, key=lambda t: t.pnl_usd or 0.0)
                mejor_trade = {
                    "market_question": best.market_question,
                    "pnl_usd": best.pnl_usd,
                    "direccion": best.direccion,
                }
                peor_trade = {
                    "market_question": worst.market_question,
                    "pnl_usd": worst.pnl_usd,
                    "direccion": worst.direccion,
                }

            all_today = [
                t for t in self._pnl.get_open_trades() + closed
                if t.timestamp_entrada[:10] == today
            ]
            for t in all_today:
                mercados_conteo[t.market_id] = mercados_conteo.get(t.market_id, 0) + 1

        mercado_mas_activo: str | None = (
            max(mercados_conteo, key=mercados_conteo.get) if mercados_conteo else None
        )
        top_mercados = [
            {"market_id": mid, "trades": cnt}
            for mid, cnt in sorted(
                mercados_conteo.items(),
                key=lambda kv: kv[1],
                reverse=True,
            )[:3]
        ]

        # Strategy breakdown (today closed trades)
        strategy_breakdown: dict[str, dict] = {}
        if self._pnl:
            for t in today_trades if "today_trades" in locals() else []:
                strat = t.tipo_estrategia or "unknown"
                entry = strategy_breakdown.setdefault(
                    strat,
                    {"trades": 0, "wins": 0, "pnl_usd": 0.0},
                )
                entry["trades"] += 1
                entry["pnl_usd"] = round(entry["pnl_usd"] + float(t.pnl_usd or 0.0), 4)
                if (t.pnl_usd or 0.0) > 0:
                    entry["wins"] += 1
            for entry in strategy_breakdown.values():
                trades = entry["trades"]
                entry["win_rate"] = round(entry["wins"] / trades, 4) if trades else 0.0

        # Allocation
        allocation = self._rebalancer.allocation if self._rebalancer else {}

        # Signal counts from Redis would require async — use 0 if not available
        # (main.py passes these via shared counters)
        signals_evaluadas = getattr(self, "_signals_evaluadas", 0)
        signals_aprobadas = getattr(self, "_signals_aprobadas", 0)
        signals_ejecutadas = getattr(self, "_signals_ejecutadas", trades_dia)
        approval_rate = (signals_aprobadas / signals_evaluadas) if signals_evaluadas > 0 else 0.0
        execution_rate = (signals_ejecutadas / signals_aprobadas) if signals_aprobadas > 0 else 0.0
        live_share = (trades_live / trades_dia) if trades_dia > 0 else 0.0
        dry_share = (trades_dry_run / trades_dia) if trades_dia > 0 else 0.0

        return {
            "fecha": today,
            "pnl_dia_usd": pnl_dia_usd,
            "pnl_dia_pct": pnl_dia_pct,
            "pnl_total_usd": metrics.get("pnl_total_usd", 0.0),
            "pnl_total_pct": metrics.get("pnl_total_pct", 0.0),
            "trades_dia": trades_dia,
            "trades_dry_run": trades_dry_run,
            "trades_live": trades_live,
            "win_rate_dia": win_rate,
            "avg_win_usd": metrics.get("avg_win_usd", 0.0),
            "avg_loss_usd": metrics.get("avg_loss_usd", 0.0),
            "profit_factor": metrics.get("profit_factor", 0.0),
            "mejor_trade": mejor_trade,
            "peor_trade": peor_trade,
            "capital_disponible": 1000.0,      # updated by risk manager
            "allocation_actual": allocation,
            "signals_evaluadas": signals_evaluadas,
            "signals_aprobadas": signals_aprobadas,
            "signals_ejecutadas": signals_ejecutadas,
            "approval_rate": round(approval_rate, 4),
            "execution_rate": round(execution_rate, 4),
            "live_share": round(live_share, 4),
            "dry_run_share": round(dry_share, 4),
            "mercado_mas_activo": mercado_mas_activo,
            "top_mercados": top_mercados,
            "strategy_breakdown": strategy_breakdown,
            "posiciones_abiertas": pos_summary.get("posiciones_abiertas", 0),
            "posiciones_cerradas": pos_summary.get("posiciones_cerradas", 0),
            "resumen_ejecutivo": {
                "estado_dia": (
                    "positivo" if pnl_dia_usd > 0 else "negativo" if pnl_dia_usd < 0 else "plano"
                ),
                "riesgo": "controlado" if abs(pnl_dia_pct) < 2.0 else "alto",
            },
        }

    def _seconds_until_report(self) -> float:
        now = datetime.now(timezone.utc)
        target = now.replace(
            hour=self._hour, minute=self._min, second=0, microsecond=0
        )
        if target <= now:
            target += timedelta(days=1)
        return (target - now).total_seconds()
