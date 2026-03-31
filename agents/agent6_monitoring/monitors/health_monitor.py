"""
Agent health monitor — polls the HTTP health endpoints of core agents.

Checks every 60 seconds. On failure: fires "agente_caido" alert once.
On recovery: fires "agente_recuperado" alert. No repeated alerts for
the same agent until it recovers and falls again (anti-spam).
"""
from __future__ import annotations

import asyncio
import time
from datetime import datetime, timezone
from typing import Any, Callable, Coroutine

import structlog

logger = structlog.get_logger(__name__)

AGENT_ENDPOINTS: dict[str, dict] = {
    "agent1_ingestion": {"url": "http://localhost:8001/health", "port": 8001},
    "agent2a_polymarket": {"url": "http://localhost:8003/health", "port": 8003},
    "agent2b_confirmations": {"url": "http://localhost:8007/health", "port": 8007},
    "agent3_risk": {"url": "http://localhost:8002/health", "port": 8002},
    "agent4_execution": {"url": "http://localhost:8004/health", "port": 8004},
}

_CHECK_TIMEOUT_S = 5.0
_CHECK_INTERVAL_S = 60.0
_STALE_THRESHOLDS_AGENT1_S = {
    "polymarket": 180.0,
    "binance": 90.0,
    "gold": 600.0,
}
_STALE_THRESHOLDS_AGENT2_S = {
    "orderbook": 240.0,
    "cvd": 120.0,
}


AlertCallback = Callable[[str, dict], Coroutine]


class HealthMonitor:
    """
    Polls health endpoints and emits alerts via callback.

    agent_status: agent_name → True (up) / False (down)
    alerted_down: set of agents currently in alerted-down state
      (we suppress re-alerts until agent recovers then fails again)
    """

    def __init__(
        self,
        alert_callback: AlertCallback,
        http_session: Any,
        check_interval_s: float = _CHECK_INTERVAL_S,
    ) -> None:
        self._alert = alert_callback
        self._session = http_session
        self._interval = check_interval_s
        self._agent_status: dict[str, bool] = {}   # True=up
        self._alerted_down: set[str] = set()        # currently alerting as down
        self._alerted_degradation: set[str] = set()  # "agent:key"
        self._last_check: datetime | None = None
        self._last_data: dict[str, dict] = {}
        self._poll_latency_ms: dict[str, float] = {}
        self._degradation_status: dict[str, bool] = {}

    # ------------------------------------------------------------------
    # Public
    # ------------------------------------------------------------------

    async def run(self, stop_event: asyncio.Event) -> None:
        """Main loop — run with asyncio.create_task()."""
        logger.info("health_monitor_started", agents=list(AGENT_ENDPOINTS.keys()))
        while not stop_event.is_set():
            await self.check_all()
            try:
                await asyncio.wait_for(stop_event.wait(), timeout=self._interval)
            except asyncio.TimeoutError:
                pass

    async def check_all(self) -> dict[str, bool]:
        """
        Check all agents and fire alerts for state changes.
        Returns current status dict.
        """
        results = await asyncio.gather(
            *[self._check_agent(name, cfg) for name, cfg in AGENT_ENDPOINTS.items()],
            return_exceptions=True,
        )
        self._last_check = datetime.now(timezone.utc)

        status = {}
        for name, result in zip(AGENT_ENDPOINTS.keys(), results):
            if isinstance(result, Exception):
                is_up = False
                health_data = {}
                poll_ms = 0.0
            else:
                is_up, health_data, poll_ms = result
            status[name] = is_up
            self._last_data[name] = health_data
            self._poll_latency_ms[name] = round(poll_ms, 3)
            await self._handle_state_change(name, is_up, health_data)
            await self._handle_silent_degradation(name, is_up, health_data)

        self._agent_status = status
        return status

    def get_status(self) -> dict[str, bool]:
        return dict(self._agent_status)

    def get_last_data(self) -> dict[str, dict]:
        return dict(self._last_data)

    def get_poll_latency_ms(self) -> dict[str, float]:
        return dict(self._poll_latency_ms)

    def get_degradation_status(self) -> dict[str, bool]:
        return dict(self._degradation_status)

    # ------------------------------------------------------------------
    # Internal
    # ------------------------------------------------------------------

    async def _check_agent(
        self, name: str, cfg: dict
    ) -> tuple[bool, dict, float]:
        t0 = time.perf_counter()
        try:
            async with self._session.get(
                cfg["url"], timeout=_CHECK_TIMEOUT_S
            ) as resp:
                if resp.status == 200:
                    data = await resp.json()
                    return True, data, (time.perf_counter() - t0) * 1000
                return False, {}, (time.perf_counter() - t0) * 1000
        except Exception as exc:
            logger.debug("health_check_failed", agent=name, error=str(exc))
            return False, {}, (time.perf_counter() - t0) * 1000

    async def _handle_state_change(
        self, name: str, is_up: bool, health_data: dict
    ) -> None:
        was_up = self._agent_status.get(name, True)  # assume up initially

        if not is_up and name not in self._alerted_down:
            # Agent just went down — alert once
            self._alerted_down.add(name)
            cfg = AGENT_ENDPOINTS[name]
            logger.warning("agent_down", agent=name, port=cfg["port"])
            await self._alert("agente_caido", {
                "emoji": "💀",
                "agente": name,
                "puerto": cfg["port"],
            })

        elif is_up and name in self._alerted_down:
            # Agent recovered — alert and remove from alerted set
            self._alerted_down.discard(name)
            uptime = health_data.get("uptime_seconds", "?")
            logger.info("agent_recovered", agent=name)
            await self._alert("agente_recuperado", {
                "emoji": "✅",
                "agente": name,
                "uptime_s": uptime,
            })

    async def _handle_silent_degradation(
        self, name: str, is_up: bool, health_data: dict
    ) -> None:
        """
        Detect stale-input situations where the process is alive but data flow degraded.
        """
        active_degradation = False
        issues: list[tuple[str, float, float]] = []

        if is_up and name == "agent1_ingestion":
            src = health_data.get("source_health", {})
            for key, threshold in _STALE_THRESHOLDS_AGENT1_S.items():
                stale_s = src.get(key, {}).get("stale_seconds")
                if stale_s is None:
                    continue
                if float(stale_s) > threshold:
                    issues.append((key, float(stale_s), threshold))
        elif is_up and name == "agent2b_confirmations":
            input_h = health_data.get("input_health", {})
            mapping = {
                "orderbook": input_h.get("orderbook_stale_seconds"),
                "cvd": input_h.get("cvd_stale_seconds"),
            }
            for key, threshold in _STALE_THRESHOLDS_AGENT2_S.items():
                stale_s = mapping.get(key)
                if stale_s is None:
                    continue
                if float(stale_s) > threshold:
                    issues.append((key, float(stale_s), threshold))

        for key, stale_s, threshold in issues:
            active_degradation = True
            alert_key = f"{name}:{key}"
            if alert_key not in self._alerted_degradation:
                self._alerted_degradation.add(alert_key)
                logger.warning(
                    "silent_degradation_detected",
                    agent=name,
                    stream=key,
                    stale_s=round(stale_s, 1),
                    threshold_s=threshold,
                )
                await self._alert("degradacion_silenciosa", {
                    "emoji": "🟠",
                    "agente": name,
                    "stream": key,
                    "stale_s": stale_s,
                    "threshold_s": threshold,
                })

        if is_up and name in ("agent1_ingestion", "agent2b_confirmations"):
            # If stream is healthy again, clear stale alerts and notify once.
            active_keys = {f"{name}:{k}" for k, _, _ in issues}
            existing = {k for k in self._alerted_degradation if k.startswith(f"{name}:")}
            recovered = existing - active_keys
            for alert_key in recovered:
                self._alerted_degradation.discard(alert_key)
                stream = alert_key.split(":", 1)[1]
                logger.info("silent_degradation_resolved", agent=name, stream=stream)
                await self._alert("degradacion_resuelta", {
                    "emoji": "🟢",
                    "agente": name,
                    "stream": stream,
                })

        self._degradation_status[name] = active_degradation
