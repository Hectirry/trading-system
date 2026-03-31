"""
Signal monitor — subscribes to Redis channels and alerts on executions.

Channels watched:
  approved_signals  → alert for approved trade (before execution)
  rejected_signals  → silent log only (too noisy to alert)
  execution_results → alert on actual execution result (dry_run or live)
"""
from __future__ import annotations

import asyncio
import json
from typing import Callable, Coroutine

import redis.asyncio as aioredis
import structlog

logger = structlog.get_logger(__name__)

AlertCallback = Callable[[str, dict], Coroutine]


class SignalMonitor:
    """
    Listens to Redis pub/sub and fires alerts for relevant execution events.
    """

    def __init__(
        self,
        redis: aioredis.Redis,
        alert_callback: AlertCallback,
        shared_counts: dict | None = None,
    ) -> None:
        self._redis = redis
        self._alert = alert_callback
        self._shared = shared_counts if shared_counts is not None else {}
        self._counts = {
            "approved": 0,
            "rejected": 0,
            "executed": 0,
            "executed_live": 0,
            "executed_dry_run": 0,
            "cancelled": 0,
        }

    # ------------------------------------------------------------------
    # Public
    # ------------------------------------------------------------------

    async def run(self, stop_event: asyncio.Event) -> None:
        """Subscribe to all relevant channels and dispatch events."""
        pubsub = self._redis.pubsub()
        await pubsub.subscribe(
            "approved_signals",
            "rejected_signals",
            "execution_results",
        )
        logger.info("signal_monitor_subscribed")

        try:
            async for message in pubsub.listen():
                if stop_event.is_set():
                    break
                if message["type"] != "message":
                    continue
                channel = message["channel"]
                try:
                    data = json.loads(message["data"])
                except json.JSONDecodeError:
                    continue

                if channel == "approved_signals":
                    await self._handle_approved(data)
                elif channel == "rejected_signals":
                    await self._handle_rejected(data)
                elif channel == "execution_results":
                    await self._handle_execution(data)

        finally:
            await pubsub.unsubscribe(
                "approved_signals", "rejected_signals", "execution_results"
            )
            await pubsub.aclose()

    @property
    def counts(self) -> dict:
        return dict(self._counts)

    # ------------------------------------------------------------------
    # Handlers
    # ------------------------------------------------------------------

    async def _handle_approved(self, data: dict) -> None:
        self._counts["approved"] += 1
        self._shared["approved"] = self._shared.get("approved", 0) + 1
        tipo = data.get("tipo", "unknown")
        if tipo in ("arbitrage", "copy_trading", "cvd_flow"):
            key = f"approved_{tipo}"
            self._shared[key] = self._shared.get(key, 0) + 1
        alert_type = "senal_arbitrage" if tipo == "arbitrage" else "senal_copy"
        await self._alert(alert_type, {
            "emoji": "📊" if tipo == "arbitrage" else "👛",
            "mercado": data.get("market_question", data.get("market_id", "?"))[:80],
            "score": data.get("score", 0),
            "n_wallets": data.get("metadata", {}).get("confirming_wallets", 1),
            "signal_id": data.get("signal_id", ""),
        })

    async def _handle_rejected(self, data: dict) -> None:
        self._counts["rejected"] += 1
        self._shared["rejected"] = self._shared.get("rejected", 0) + 1
        # Silent log — no Telegram alert
        logger.debug(
            "signal_rejected",
            signal_id=data.get("signal_id", ""),
            regla=data.get("regla_bloqueante", ""),
            motivo=data.get("motivo_rechazo", "")[:80],
        )

    async def _handle_execution(self, data: dict) -> None:
        self._counts["executed"] += 1
        self._shared["executed"] = self._shared.get("executed", 0) + 1
        modo = data.get("modo", "dry_run")
        orders = data.get("orders", [])
        if not orders:
            return

        first = orders[0]
        status = first.get("status", "unknown")

        if status in ("filled", "dry_run"):
            if modo == "live":
                self._counts["executed_live"] += 1
                self._shared["executed_live"] = self._shared.get("executed_live", 0) + 1
            else:
                self._counts["executed_dry_run"] += 1
                self._shared["executed_dry_run"] = self._shared.get("executed_dry_run", 0) + 1
            alert_type = "trade_live" if modo == "live" else "trade_dry_run"
            await self._alert(alert_type, {
                "emoji": "🟢" if modo == "live" else "🔵",
                "mercado": data.get("signal_id", "?")[:50],
                "direccion": first.get("direccion", "?"),
                "size": first.get("size_filled_usd", 0),
                "precio": first.get("precio_ejecutado") or 0,
                "gas": first.get("gas_usado_usd") or 0,
                "slippage": first.get("slippage_real_pct") or 0,
                "modo": modo,
                "total_usd": data.get("total_filled_usd", 0),
            })
        elif status == "cancelled":
            self._counts["cancelled"] += 1
            self._shared["cancelled"] = self._shared.get("cancelled", 0) + 1
            await self._alert("trade_cancelado", {
                "emoji": "⚪",
                "motivo": first.get("error_msg", "sin motivo")[:100],
            })
