"""
Agent 4 — Execution Engine main entry point.

Consumes approved RiskDecisions from Redis 'approved_signals'.
Executes orders on Polymarket via PolymarketCLOBClient.
Publishes ExecutionReport to 'execution_results'.

MODES:
  dry_run (default): validates + simulates, never touches real funds.
  live:              real orders. Set EXECUTION_MODE=live in .env.

Safety: mode is logged prominently at startup; defaults to dry_run.

Run:
    python -m agents.agent4_execution.main
"""
from __future__ import annotations

import asyncio
import json
import os
import signal
import sys
import time
from collections import defaultdict
from datetime import datetime, timezone
from typing import Any

import redis.asyncio as aioredis
import structlog
from aiohttp import web

from agents.agent3_risk.schemas.signals import RiskDecision
from agents.agent4_execution.executor.clob_client import PolymarketCLOBClient
from agents.agent4_execution.executor.order_manager import OrderManager
from agents.agent4_execution.schemas.execution import ExecutionReport
from config.settings import get_settings

# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------
os.makedirs("logs", exist_ok=True)
_log_file = open("logs/agent4.jsonl", "a", buffering=1)
structlog.configure(
    processors=[
        structlog.processors.TimeStamper(fmt="iso"),
        structlog.stdlib.add_log_level,
        structlog.processors.StackInfoRenderer(),
        structlog.processors.format_exc_info,
        structlog.processors.JSONRenderer(),
    ],
    wrapper_class=structlog.BoundLogger,
    context_class=dict,
    logger_factory=structlog.WriteLoggerFactory(file=_log_file),
)
logger = structlog.get_logger(__name__)

# ---------------------------------------------------------------------------
# Shared state
# ---------------------------------------------------------------------------
_start_time = datetime.now(timezone.utc)
_counts: dict[str, int] = defaultdict(int)
_total_filled_usd: float = 0.0
_total_gas_usd: float = 0.0
_last_price_check: datetime | None = None
_last_execution_ts: datetime | None = None
_orderbook_cache: dict[str, Any] = {}
_consumer_errors: dict[str, int] = defaultdict(int)
_exec_latency = {"count": 0, "total_ms": 0.0, "max_ms": 0.0}


# ---------------------------------------------------------------------------
# Orderbook cache updater
# ---------------------------------------------------------------------------

async def run_orderbook_cache(
    redis: aioredis.Redis,
    stop_event: asyncio.Event,
) -> None:
    pubsub = redis.pubsub()
    await pubsub.subscribe("polymarket_orderbook")
    try:
        async for message in pubsub.listen():
            if stop_event.is_set():
                break
            if message["type"] != "message":
                continue
            try:
                event = json.loads(message["data"])
                data_raw = event.get("data", {})
                data = json.loads(data_raw) if isinstance(data_raw, str) else data_raw
                market_id = event.get("market_id", "")
                if market_id:
                    entry = dict(data)
                    q = event.get("question", "")
                    if q:
                        entry["question"] = q
                    _orderbook_cache[market_id] = entry
            except Exception as exc:
                logger.warning("orderbook_cache_error", error=str(exc))
    finally:
        await pubsub.unsubscribe("polymarket_orderbook")
        await pubsub.aclose()


# ---------------------------------------------------------------------------
# Signal consumer
# ---------------------------------------------------------------------------

async def run_signal_consumer(
    redis: aioredis.Redis,
    manager: OrderManager,
    mode: str,
    stop_event: asyncio.Event,
) -> None:
    global _total_filled_usd, _total_gas_usd, _last_price_check, _last_execution_ts

    pubsub = redis.pubsub()
    await pubsub.subscribe("approved_signals")
    logger.info("execution_engine_subscribed", channel="approved_signals")

    try:
        async for message in pubsub.listen():
            if stop_event.is_set():
                break
            if message["type"] != "message":
                continue

            try:
                decision = RiskDecision.from_json(message["data"])
            except Exception as exc:
                _consumer_errors["decision_deserialize"] += 1
                logger.error("decision_deserialize_error", error=str(exc))
                continue

            if not decision.aprobada:
                logger.warning("received_rejected_decision", signal_id=decision.signal_id)
                continue

            _counts["received"] += 1
            _last_price_check = datetime.now(timezone.utc)

            try:
                t0 = time.perf_counter()
                settings = get_settings()
                report = await manager.execute_signal(
                    decision,
                    timeout_s=settings.execution_timeout_sec,
                )
                elapsed_ms = (time.perf_counter() - t0) * 1000
                _exec_latency["count"] += 1
                _exec_latency["total_ms"] += elapsed_ms
                _exec_latency["max_ms"] = max(_exec_latency["max_ms"], elapsed_ms)
                _last_execution_ts = datetime.now(timezone.utc)
            except Exception as exc:
                _consumer_errors["execution_unhandled"] += 1
                logger.error(
                    "execution_unhandled",
                    signal_id=decision.signal_id,
                    error=str(exc),
                )
                _counts["failed"] += 1
                continue

            # Publish result
            await redis.publish("execution_results", report.to_json())

            if report.all_filled:
                _counts["filled"] += 1
                _total_filled_usd += report.total_filled_usd
                _total_gas_usd += report.total_gas_usd
            else:
                _counts["failed"] += 1

    finally:
        await pubsub.unsubscribe("approved_signals")
        await pubsub.aclose()


# ---------------------------------------------------------------------------
# Health check
# ---------------------------------------------------------------------------

async def health_handler(request: web.Request) -> web.Response:
    mode = request.app["mode"]
    now = datetime.now(timezone.utc)
    c = int(_exec_latency["count"])
    body = {
        "status": "ok",
        "agent": "agent4_execution",
        "modo": mode,
        "uptime_seconds": round(
            (now - _start_time).total_seconds(), 1
        ),
        "ordenes_recibidas": _counts["received"],
        "ordenes_ejecutadas": _counts["filled"],
        "ordenes_fallidas": _counts["failed"],
        "volumen_ejecutado_usd": round(_total_filled_usd, 2),
        "gas_total_usd": round(_total_gas_usd, 6),
        "ultimo_precio_check": (
            _last_price_check.isoformat() if _last_price_check else None
        ),
        "ultima_ejecucion_ts": _last_execution_ts.isoformat() if _last_execution_ts else None,
        "markets_en_cache": len(_orderbook_cache),
        "consumer_errors": dict(_consumer_errors),
        "execution_latency_ms": {
            "avg_ms": round((_exec_latency["total_ms"] / c), 3) if c else 0.0,
            "max_ms": round(_exec_latency["max_ms"], 3),
            "samples": c,
        },
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }
    return web.Response(text=json.dumps(body), content_type="application/json")


async def start_health_server(host: str, port: int, mode: str) -> web.AppRunner:
    app = web.Application()
    app["mode"] = mode
    app.router.add_get("/health", health_handler)
    runner = web.AppRunner(app)
    await runner.setup()
    await web.TCPSite(runner, host, port).start()
    logger.info("health_check_started", host=host, port=port)
    return runner


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

async def main() -> None:
    settings = get_settings()
    mode = settings.execution_mode.lower()

    # Prominent mode announcement — critical for operator awareness
    if mode == "live":
        logger.warning(
            "EXECUTION_MODE_LIVE",
            msg="MODO: LIVE — órdenes reales activas en Polymarket",
        )
        print("\n🔴 MODO: LIVE — órdenes reales activas\n", flush=True)
    else:
        mode = "dry_run"
        logger.info(
            "EXECUTION_MODE_DRY_RUN",
            msg="MODO: DRY_RUN — no se ejecutarán órdenes reales",
        )
        print("\n⚠️  MODO: DRY_RUN — no se ejecutarán órdenes reales\n", flush=True)

    logger.info("agent4_starting", mode=mode, environment=settings.environment)

    # Redis
    try:
        redis_client = aioredis.Redis(
            host=settings.redis_host,
            port=settings.redis_port,
            db=settings.redis_db,
            password=settings.redis_password or None,
            decode_responses=True,
        )
        await redis_client.ping()
        logger.info("redis_connected")
    except Exception as exc:
        logger.critical("redis_connection_failed", error=str(exc))
        raise

    # CLOB client
    clob = PolymarketCLOBClient(
        host=settings.polymarket_clob_url,
        chain_id=137,  # Polygon mainnet
        private_key=settings.polymarket_private_key,
        api_key=settings.polymarket_api_key,
        api_secret=settings.polymarket_api_secret,
        api_passphrase=settings.polymarket_api_passphrase,
        dry_run=(mode == "dry_run"),
    )

    # Order manager
    manager = OrderManager(
        clob=clob,
        mode=mode,
        redis=redis_client,
        orderbook_cache=_orderbook_cache,
        max_chunk_usd=settings.max_chunk_usd,
        chunk_delay_s=settings.order_delay_sec,
        max_gas_pct=settings.risk_max_gas_pct,
        order_ttl_s=settings.order_ttl_sec,
        max_slippage_pct=settings.risk_max_slippage_pct,
    )

    # Shutdown handler
    stop_event = asyncio.Event()

    def _handle_signal(sig: signal.Signals) -> None:
        logger.info("agent4_shutdown_signal", signal=sig.name)
        stop_event.set()

    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, _handle_signal, sig)

    runner = await start_health_server(
        settings.health_check_host, settings.execution_health_port, mode
    )

    logger.info("agent4_running", mode=mode)

    await asyncio.gather(
        run_orderbook_cache(redis_client, stop_event),
        run_signal_consumer(redis_client, manager, mode, stop_event),
        return_exceptions=True,
    )

    await runner.cleanup()
    await redis_client.aclose()
    logger.info("agent4_stopped", counts=dict(_counts))


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        sys.exit(0)
