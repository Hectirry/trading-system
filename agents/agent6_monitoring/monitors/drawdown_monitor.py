"""
Drawdown monitor — polls Agent 3 health and alerts on drawdown thresholds.

Thresholds:
  > 8%  → alert "drawdown_medio" (once, until reset below 5%)
  > 15% → alert "drawdown_critico" (once, escalation)

Alert reset: drawdown must drop below 5% to re-enable threshold alerts.
This prevents alert storms when drawdown oscillates near a threshold.

Check interval: 30 seconds.
"""
from __future__ import annotations

import asyncio
from typing import Any, Callable, Coroutine

import structlog

logger = structlog.get_logger(__name__)

_AGENT3_HEALTH_URL = "http://localhost:8002/health"
_CHECK_INTERVAL_S = 30.0
_CHECK_TIMEOUT_S = 5.0
_RESET_BELOW_PCT = 5.0   # drawdown must drop here to re-arm alerts

AlertCallback = Callable[[str, dict], Coroutine]


class DrawdownMonitor:
    """
    Monitors drawdown from Agent 3's health endpoint.

    State machine per threshold:
      IDLE     → no alert sent
      ALERTED  → alert sent, waiting for reset
    """

    def __init__(
        self,
        alert_callback: AlertCallback,
        http_session: Any,
        threshold_medio_pct: float = 8.0,
        threshold_critico_pct: float = 15.0,
        check_interval_s: float = _CHECK_INTERVAL_S,
    ) -> None:
        self._alert = alert_callback
        self._session = http_session
        self._thresh_medio = threshold_medio_pct
        self._thresh_critico = threshold_critico_pct
        self._interval = check_interval_s

        # Alert state: True = alert already sent for this level
        self._alerted_medio = False
        self._alerted_critico = False

        self._last_drawdown_pct: float = 0.0
        self._last_capital: float = 0.0

    # ------------------------------------------------------------------
    # Public
    # ------------------------------------------------------------------

    async def run(self, stop_event: asyncio.Event) -> None:
        logger.info("drawdown_monitor_started")
        while not stop_event.is_set():
            await self.check()
            try:
                await asyncio.wait_for(stop_event.wait(), timeout=self._interval)
            except asyncio.TimeoutError:
                pass

    async def check(self) -> float:
        """
        Fetch Agent 3 health, evaluate drawdown, fire alerts if needed.
        Returns current drawdown pct.
        """
        dd_pct, capital = await self._fetch_drawdown()
        self._last_drawdown_pct = dd_pct
        self._last_capital = capital

        # --- Reset logic: drop below RESET threshold to re-arm ---
        if dd_pct < _RESET_BELOW_PCT:
            if self._alerted_medio or self._alerted_critico:
                logger.info("drawdown_reset", dd_pct=dd_pct)
            self._alerted_medio = False
            self._alerted_critico = False

        # --- Critical threshold ---
        if dd_pct >= self._thresh_critico and not self._alerted_critico:
            self._alerted_critico = True
            self._alerted_medio = True   # critical implies medio too
            logger.warning("drawdown_critico", dd_pct=dd_pct)
            await self._alert("drawdown_critico", {
                "emoji": "🔴",
                "dd_pct": dd_pct,
                "capital": capital,
                "umbral": self._thresh_critico,
            })

        # --- Medium threshold ---
        elif dd_pct >= self._thresh_medio and not self._alerted_medio:
            self._alerted_medio = True
            logger.warning("drawdown_medio", dd_pct=dd_pct)
            await self._alert("drawdown_medio", {
                "emoji": "🟡",
                "dd_pct": dd_pct,
                "capital": capital,
                "umbral": self._thresh_medio,
            })

        return dd_pct

    @property
    def current_drawdown_pct(self) -> float:
        return self._last_drawdown_pct

    @property
    def alerted_medio(self) -> bool:
        return self._alerted_medio

    @property
    def alerted_critico(self) -> bool:
        return self._alerted_critico

    # ------------------------------------------------------------------
    # Internal
    # ------------------------------------------------------------------

    async def _fetch_drawdown(self) -> tuple[float, float]:
        """Returns (drawdown_pct, capital_disponible)."""
        try:
            async with self._session.get(
                _AGENT3_HEALTH_URL, timeout=_CHECK_TIMEOUT_S
            ) as resp:
                if resp.status == 200:
                    data = await resp.json()
                    dd = float(data.get("drawdown_actual_pct", 0.0))
                    capital = float(data.get("capital_disponible", 0.0))
                    return dd, capital
        except Exception as exc:
            logger.debug("drawdown_fetch_error", error=str(exc))
        return self._last_drawdown_pct, self._last_capital
