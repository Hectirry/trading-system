"""
Daily report scheduler — sends a trading summary at 23:00 UTC.

Collects data from Agent 3 health (portfolio state) and local counters
accumulated by the signal/execution monitors.

Runs as an asyncio loop that sleeps until the next 23:00 UTC.
"""
from __future__ import annotations

import asyncio
import json
from datetime import datetime, timedelta, timezone
from typing import Any, Callable, Coroutine

import structlog

logger = structlog.get_logger(__name__)

_AGENT3_URL = "http://localhost:8002/health"
_AGENT1_URL = "http://localhost:8001/health"
_AGENT2A_URL = "http://localhost:8003/health"
_AGENT2B_URL = "http://localhost:8007/health"
_AGENT4_URL = "http://localhost:8004/health"
_AGENT5_URL = "http://localhost:8006/health"
_REPORT_HOUR_UTC = 23   # default; override via settings

AlertCallback = Callable[[str, dict], Coroutine]
KPI_LATEST_KEY = "monitoring:kpi:daily:latest"
KPI_HISTORY_KEY = "monitoring:kpi:daily:history"
_KPI_HISTORY_LIMIT = 90


class DailyReportScheduler:
    """
    Fires a daily summary report at a configured UTC hour.

    Collects live counters from the monitoring agent's shared state.
    """

    def __init__(
        self,
        alert_callback: AlertCallback,
        http_session: Any,
        redis_client: Any | None = None,
        report_hour_utc: int = _REPORT_HOUR_UTC,
        signal_counts_ref: dict | None = None,  # shared mutable dict
    ) -> None:
        self._alert = alert_callback
        self._session = http_session
        self._redis = redis_client
        self._hour = report_hour_utc
        self._signal_counts = signal_counts_ref or {}
        self._reports_sent = 0
        self._last_report: dict | None = None

    # ------------------------------------------------------------------
    # Public
    # ------------------------------------------------------------------

    async def run(self, stop_event: asyncio.Event) -> None:
        logger.info("daily_report_scheduler_started", hour_utc=self._hour)
        while not stop_event.is_set():
            seconds_until = self._seconds_until_report()
            logger.debug("daily_report_next", seconds=round(seconds_until))
            try:
                await asyncio.wait_for(
                    stop_event.wait(), timeout=seconds_until
                )
                break  # stop_event was set
            except asyncio.TimeoutError:
                pass
            await self.send_report()

    async def send_report(self) -> None:
        """Fetch data and send the daily report via alert callback."""
        data = await self._collect_data()
        self._last_report = data
        await self._persist_kpi_snapshot(data)
        await self._alert("reporte_diario", data)
        self._reports_sent += 1
        logger.info("daily_report_sent", reports_sent=self._reports_sent)

    @property
    def last_report(self) -> dict | None:
        return self._last_report

    async def snapshot_now(self) -> dict:
        """Build a real-time KPI snapshot without sending Telegram alert."""
        return await self._collect_data()

    # ------------------------------------------------------------------
    # Internal
    # ------------------------------------------------------------------

    def _seconds_until_report(self) -> float:
        now = datetime.now(timezone.utc)
        target = now.replace(hour=self._hour, minute=0, second=0, microsecond=0)
        if target <= now:
            target += timedelta(days=1)
        return (target - now).total_seconds()

    async def _collect_data(self) -> dict:
        agent1 = await self._fetch_health(_AGENT1_URL)
        agent2a = await self._fetch_health(_AGENT2A_URL)
        agent2b = await self._fetch_health(_AGENT2B_URL)
        agent3 = await self._fetch_health(_AGENT3_URL)
        agent4 = await self._fetch_health(_AGENT4_URL)
        agent5 = await self._fetch_health(_AGENT5_URL)

        # Core financial metrics (prefer Agent 5 portfolio truth)
        capital = float(agent5.get("capital_disponible", agent3.get("capital_disponible", 0.0)))
        pnl = float(agent5.get("pnl_dia_usd", 0.0))
        pnl_pct = float(agent5.get("pnl_dia_pct", 0.0))
        pnl_total = float(agent5.get("pnl_total_usd", 0.0))
        pnl_total_pct = float(agent5.get("pnl_total_pct", 0.0))
        dd_pct = float(agent3.get("drawdown_actual_pct", 0.0))
        posiciones_abiertas = int(agent5.get("posiciones_abiertas", 0))
        posiciones_cerradas = int(agent5.get("posiciones_cerradas", 0))
        trades = int(agent5.get("posiciones_cerradas", self._signal_counts.get("executed", 0)))
        if "win_rate" in agent5:
            wr = float(agent5.get("win_rate", 0.0))
        else:
            wins = float(self._signal_counts.get("wins", 0))
            wr = (wins / trades) if trades > 0 else 0.0
        pf = float(agent5.get("profit_factor", 0.0))

        # Signal funnel metrics
        generated_by_strategy = {
            "candidate_signals": int(agent2a.get("candidate_signals", 0)),
            "enriched_signals": int(agent2b.get("enriched_signals", 0)),
        }
        generated_from_agent2 = sum(
            int(v) for v in generated_by_strategy.values()
            if isinstance(v, (int, float))
        )
        generadas = int(self._signal_counts.get("generated", generated_from_agent2))
        aprobadas = int(
            self._signal_counts.get("approved", agent3.get("signals_aprobadas", 0))
        )
        rechazadas = int(
            self._signal_counts.get("rejected", agent3.get("signals_rechazadas", 0))
        )
        ejecutadas = int(
            self._signal_counts.get("executed", agent4.get("ordenes_ejecutadas", 0))
        )
        approval_rate = (aprobadas / generadas) if generadas > 0 else 0.0
        execution_rate = (ejecutadas / aprobadas) if aprobadas > 0 else 0.0

        # Execution quality
        executed_live = int(self._signal_counts.get("executed_live", 0))
        executed_dry_run = int(self._signal_counts.get("executed_dry_run", 0))
        cancelled = int(self._signal_counts.get("cancelled", 0))

        # Data freshness snapshot (silent degradation visibility)
        stale_a1 = agent1.get("source_health", {}) if isinstance(agent1, dict) else {}
        stale_a2 = agent2b.get("input_health", {}) if isinstance(agent2b, dict) else {}
        agent_status = {
            "agent1_ingestion": bool(agent1),
            "agent2a_polymarket": bool(agent2a),
            "agent2b_confirmations": bool(agent2b),
            "agent3_risk": bool(agent3),
            "agent4_execution": bool(agent4),
            "agent5_portfolio": bool(agent5),
            "agent6_monitoring": True,
        }

        return {
            "emoji": "📈",
            "pnl": pnl,
            "pnl_pct": pnl_pct,
            "revenue_total_usd": pnl_total,
            "pnl_total_pct": pnl_total_pct,
            "capital": capital,
            "dd_pct": dd_pct,
            "posiciones_abiertas": posiciones_abiertas,
            "posiciones_cerradas": posiciones_cerradas,
            "trades": trades,
            "wr": wr,
            "pf": pf,
            "generadas": generadas,
            "aprobadas": aprobadas,
            "rechazadas": rechazadas,
            "ejecutadas": ejecutadas,
            "approval_rate": approval_rate,
            "execution_rate": execution_rate,
            "executed_live": executed_live,
            "executed_dry_run": executed_dry_run,
            "cancelled": cancelled,
            "signals_por_estrategia": generated_by_strategy,
            "agent_status": agent_status,
            "stale_polymarket_s": stale_a1.get("polymarket", {}).get("stale_seconds"),
            "stale_binance_s": stale_a1.get("binance", {}).get("stale_seconds"),
            "stale_gold_s": stale_a1.get("gold", {}).get("stale_seconds"),
            "stale_orderbook_s": stale_a2.get("orderbook_stale_seconds"),
            "stale_cvd_s": stale_a2.get("cvd_stale_seconds"),
            "fecha": datetime.now(timezone.utc).strftime("%Y-%m-%d"),
        }

    async def _persist_kpi_snapshot(self, data: dict) -> None:
        if self._redis is None:
            return
        try:
            payload = json.dumps(data, default=str)
            await self._redis.set(KPI_LATEST_KEY, payload)
            await self._redis.lpush(KPI_HISTORY_KEY, payload)
            await self._redis.ltrim(KPI_HISTORY_KEY, 0, _KPI_HISTORY_LIMIT - 1)
        except Exception as exc:
            logger.debug("daily_kpi_persist_error", error=str(exc))

    async def _fetch_health(self, url: str) -> dict:
        try:
            async with self._session.get(url, timeout=5) as resp:
                if resp.status == 200:
                    return await resp.json()
        except Exception as exc:
            logger.debug("daily_report_fetch_error", url=url, error=str(exc))
        return {}
