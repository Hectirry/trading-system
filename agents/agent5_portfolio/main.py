"""
Agent 5 — Portfolio Manager main entry point.

Runs four coroutines in parallel:
  - execution_listener:    consumes "execution_results" from Redis
  - resolution_poller:     polls for resolved markets every 5 min
  - rebalance_scheduler:   every Monday 09:00 UTC via Sonnet 4.6
  - daily_report_scheduler: every day at 22:55 UTC

Health check on port 8006.

Run:
    python -m agents.agent5_portfolio.main
"""
from __future__ import annotations

import asyncio
import json
import os
import signal
import sys
from collections import defaultdict
from datetime import datetime, timezone

import redis.asyncio as aioredis
import structlog
from aiohttp import web

from agents.agent5_portfolio.reports.daily_report import DailyReportGenerator
from agents.agent5_portfolio.rebalancer.rebalancer import Rebalancer
from agents.agent5_portfolio.tracker.pnl_tracker import PnLTracker
from agents.agent5_portfolio.tracker.position_tracker import PositionTracker
from config.settings import get_settings

# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------
os.makedirs("logs", exist_ok=True)
_log_file = open("logs/agent5.jsonl", "a", buffering=1)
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
_signal_counts: dict[str, int] = defaultdict(int)


# ---------------------------------------------------------------------------
# Execution listener
# ---------------------------------------------------------------------------

async def run_execution_listener(
    redis: aioredis.Redis,
    pnl: PnLTracker,
    positions: PositionTracker,
    stop_event: asyncio.Event,
) -> None:
    """Consume execution_results and register each filled trade."""
    pubsub = redis.pubsub()
    await pubsub.subscribe("execution_results", "approved_signals")
    logger.info("execution_listener_subscribed")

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
                _signal_counts["aprobadas"] += 1

            elif channel == "execution_results":
                _signal_counts["ejecutadas"] += 1
                orders = data.get("orders", [])
                if any(o.get("status") in ("filled", "dry_run") for o in orders):
                    await pnl.register_execution(data)
                    await positions.open_position(data)
                else:
                    logger.debug("execution_not_filled", signal_id=data.get("signal_id"))

    finally:
        await pubsub.unsubscribe("execution_results", "approved_signals")
        await pubsub.aclose()


# ---------------------------------------------------------------------------
# Health check
# ---------------------------------------------------------------------------

async def health_handler(request: web.Request) -> web.Response:
    pnl: PnLTracker = request.app["pnl"]
    positions: PositionTracker = request.app["positions"]
    rebalancer: Rebalancer = request.app["rebalancer"]

    metrics = pnl.metrics()
    pos_summary = positions.get_summary()

    body = {
        "status": "ok",
        "agent": "agent5_portfolio",
        "uptime_seconds": round(
            (datetime.now(timezone.utc) - _start_time).total_seconds(), 1
        ),
        "posiciones_abiertas": pos_summary["posiciones_abiertas"],
        "posiciones_cerradas": pos_summary["posiciones_cerradas"],
        "pnl_total_usd": metrics["pnl_total_usd"],
        "pnl_total_pct": metrics["pnl_total_pct"],
        "pnl_dia_usd": metrics["pnl_dia_usd"],
        "win_rate": metrics["win_rate"],
        "profit_factor": metrics["profit_factor"],
        "capital_disponible": 1000.0,
        "allocation_actual": rebalancer.allocation,
        "signal_counts": dict(_signal_counts),
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }
    return web.Response(text=json.dumps(body), content_type="application/json")


async def start_health_server(host: str, port: int, ctx: dict) -> web.AppRunner:
    app = web.Application()
    app.update(ctx)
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
    health_port = settings.portfolio_health_port

    logger.info("agent5_starting", health_port=health_port)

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

    # Trackers
    pnl = PnLTracker(redis=redis_client)
    await pnl.load_from_redis()

    async def on_resolution(market_id: str, wins: str) -> None:
        await pnl.record_resolution(market_id, wins)

    positions = PositionTracker(
        redis=redis_client,
        resolution_callback=on_resolution,
        poll_interval_s=settings.position_poll_interval_s,
    )
    await positions.load_from_redis()

    # Rebalancer
    rebalancer = Rebalancer(
        redis=redis_client,
        api_key=settings.anthropic_api_key,
        max_auto_rebalance_pct=settings.max_auto_rebalance_pct,
        rebalance_day_utc=settings.rebalance_day_utc,
        rebalance_hour_utc=settings.rebalance_hour_utc,
    )

    # Daily report
    daily_report = DailyReportGenerator(
        redis=redis_client,
        pnl_tracker=pnl,
        position_tracker=positions,
        rebalancer=rebalancer,
        report_hour_utc=settings.daily_summary_hour_utc,
        report_min_utc=settings.daily_summary_min_utc,
    )

    # Shutdown handler
    stop_event = asyncio.Event()

    def _handle_signal(sig: signal.Signals) -> None:
        logger.info("agent5_shutdown_signal", signal=sig.name)
        stop_event.set()

    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, _handle_signal, sig)

    # Health server
    runner = await start_health_server(
        settings.health_check_host,
        health_port,
        ctx={"pnl": pnl, "positions": positions, "rebalancer": rebalancer},
    )

    logger.info("agent5_running")

    await asyncio.gather(
        run_execution_listener(redis_client, pnl, positions, stop_event),
        positions.run_resolution_poller(stop_event),
        rebalancer.run(stop_event),
        daily_report.run(stop_event),
        return_exceptions=True,
    )

    await runner.cleanup()
    await redis_client.aclose()
    logger.info("agent5_stopped", signal_counts=dict(_signal_counts))


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        sys.exit(0)
