"""
Agent 1 — Data Ingestion main entry point.

Starts three async data streams in parallel:
  1. Polymarket CLOB WebSocket (orderbook updates)
  2. Binance Trade WebSocket  (CVD signals for BTC/ETH)
  3. Gold price poller        (XAU/USD, 60s interval)

Each event is checked by the AnomalyDetector (heuristic pre-filter +
Haiku 4.5 LLM, rate-capped at 20 calls/hour) before being published
to Redis.

A lightweight HTTP health check runs on port 8001 (configurable).

Graceful shutdown on SIGINT / SIGTERM: drains in-flight tasks and
closes all connections cleanly.

Run:
    python -m agents.agent1_ingestion.main
"""
from __future__ import annotations

import asyncio
import json
import signal
import sys
import time
from collections import defaultdict, deque
from datetime import datetime, timezone

import structlog
from aiohttp import web

from agents.agent1_ingestion.anomaly.detector import AnomalyDetector
from agents.agent1_ingestion.binance.websocket import BinanceWebSocket
from agents.agent1_ingestion.gold.api_client import GoldAPIClient
from agents.agent1_ingestion.polymarket.websocket import PolymarketWebSocket
from agents.agent1_ingestion.publisher.redis_pub import RedisPublisher
from agents.agent1_ingestion.schemas.events import MarketEvent
from config.settings import get_settings

# ---------------------------------------------------------------------------
# Structured logging setup
# ---------------------------------------------------------------------------
import os as _os
_os.makedirs("logs", exist_ok=True)
_log_file = open("logs/agent1.jsonl", "a", buffering=1)  # line-buffered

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
# Global state for health check endpoint
# ---------------------------------------------------------------------------
_start_time = datetime.now(timezone.utc)
_event_counts: dict[str, int] = {
    "polymarket": 0,
    "binance": 0,
    "gold": 0,
    "anomalies": 0,
}
_last_event_ts: dict[str, datetime | None] = {
    "polymarket": None,
    "binance": None,
    "gold": None,
}
_source_errors: dict[str, int] = defaultdict(int)
_stream_restarts: dict[str, int] = defaultdict(int)
_latency_stats: dict[str, dict[str, float]] = {
    "polymarket": {"count": 0, "total_ms": 0.0, "max_ms": 0.0},
    "binance": {"count": 0, "total_ms": 0.0, "max_ms": 0.0},
    "gold": {"count": 0, "total_ms": 0.0, "max_ms": 0.0},
}


def _record_latency(source: str, elapsed_ms: float) -> None:
    stats = _latency_stats[source]
    stats["count"] += 1
    stats["total_ms"] += elapsed_ms
    stats["max_ms"] = max(stats["max_ms"], elapsed_ms)


# ---------------------------------------------------------------------------
# Stream handlers
# ---------------------------------------------------------------------------

async def run_polymarket(
    publisher: RedisPublisher,
    detector: AnomalyDetector,
) -> None:
    """
    Consume Polymarket WebSocket stream and publish events.

    Seeds orderbook with REST snapshots before streaming.
    Continues on any per-event exception.
    """
    async with PolymarketWebSocket() as pws:
        # Seed initial snapshots via REST
        snapshots = await pws.fetch_snapshots()
        for ev in snapshots:
            t0 = time.perf_counter()
            checked = await detector.check(ev)
            await publisher.publish(checked)
            _event_counts["polymarket"] += 1
            _last_event_ts["polymarket"] = datetime.now(timezone.utc)
            _record_latency("polymarket", (time.perf_counter() - t0) * 1000)

        async for event in pws.stream():
            try:
                t0 = time.perf_counter()
                checked = await detector.check(event)
                await publisher.publish(checked)
                _event_counts["polymarket"] += 1
                _last_event_ts["polymarket"] = datetime.now(timezone.utc)
                _record_latency("polymarket", (time.perf_counter() - t0) * 1000)
                if checked.is_anomaly:
                    _event_counts["anomalies"] += 1
            except Exception as exc:
                _source_errors["polymarket"] += 1
                logger.error("polymarket_event_error", error=str(exc))


async def run_binance(
    publisher: RedisPublisher,
    detector: AnomalyDetector,
) -> None:
    """
    Consume Binance trade stream (CVD) and publish events.

    Continues on any per-event exception.
    """
    async with BinanceWebSocket() as bws:
        async for event in bws.stream():
            try:
                t0 = time.perf_counter()
                checked = await detector.check(event)
                await publisher.publish(checked)
                _event_counts["binance"] += 1
                _last_event_ts["binance"] = datetime.now(timezone.utc)
                _record_latency("binance", (time.perf_counter() - t0) * 1000)
                if checked.is_anomaly:
                    _event_counts["anomalies"] += 1
            except Exception as exc:
                _source_errors["binance"] += 1
                logger.error("binance_event_error", error=str(exc))


async def run_gold(
    publisher: RedisPublisher,
    detector: AnomalyDetector,
) -> None:
    """
    Poll gold price and publish price_tick events.

    Continues on any per-tick exception.
    """
    async with GoldAPIClient() as gold:
        async for event in gold.stream():
            try:
                t0 = time.perf_counter()
                checked = await detector.check(event)
                await publisher.publish(checked)
                _event_counts["gold"] += 1
                _last_event_ts["gold"] = datetime.now(timezone.utc)
                _record_latency("gold", (time.perf_counter() - t0) * 1000)
                if checked.is_anomaly:
                    _event_counts["anomalies"] += 1
            except Exception as exc:
                _source_errors["gold"] += 1
                logger.error("gold_event_error", error=str(exc))


# ---------------------------------------------------------------------------
# Health check HTTP server (port 8001)
# ---------------------------------------------------------------------------

async def health_handler(request: web.Request) -> web.Response:
    """
    GET /health — returns JSON with uptime and per-source event counts.
    """
    now = datetime.now(timezone.utc)
    uptime_s = (now - _start_time).total_seconds()
    latency = {}
    for src, stats in _latency_stats.items():
        c = int(stats["count"])
        latency[src] = {
            "avg_ms": round((stats["total_ms"] / c), 3) if c else 0.0,
            "max_ms": round(stats["max_ms"], 3),
            "samples": c,
        }
    source_health = {}
    for src, ts in _last_event_ts.items():
        source_health[src] = {
            "last_event_ts": ts.isoformat() if ts else None,
            "stale_seconds": round((now - ts).total_seconds(), 1) if ts else None,
            "errors": _source_errors.get(src, 0),
            "restarts": _stream_restarts.get(src, 0),
        }
    body = {
        "status": "ok",
        "agent": "agent1_ingestion",
        "uptime_seconds": round(uptime_s, 1),
        "events": dict(_event_counts),
        "source_health": source_health,
        "processing_latency_ms": latency,
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }
    return web.Response(
        text=json.dumps(body),
        content_type="application/json",
    )


async def start_health_server(host: str, port: int) -> web.AppRunner:
    """
    Start the aiohttp health check server.

    Returns the runner so it can be cleaned up on shutdown.
    """
    app = web.Application()
    app.router.add_get("/health", health_handler)
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, host, port)
    await site.start()
    logger.info("health_check_started", host=host, port=port)
    return runner


# ---------------------------------------------------------------------------
# Main orchestration
# ---------------------------------------------------------------------------

async def main() -> None:
    """
    Start all agent components and run until shutdown signal.

    Streams run concurrently via asyncio.gather. If one stream task
    raises an unhandled exception it is logged and the others continue.
    SIGINT / SIGTERM trigger graceful shutdown.
    """
    settings = get_settings()
    logger.info("agent1_starting", environment=settings.environment)

    # Redis publisher (shared across all streams)
    publisher = await RedisPublisher.create(settings)

    # Anomaly detector (shared, stateful rate limiter)
    detector = AnomalyDetector()

    # Health check server
    runner = await start_health_server(
        settings.health_check_host,
        settings.health_check_port,
    )

    # Shutdown event
    stop_event = asyncio.Event()

    def _handle_signal(sig: signal.Signals) -> None:
        logger.info("agent1_shutdown_signal", signal=sig.name)
        stop_event.set()

    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, _handle_signal, sig)

    async def _guarded_stream(coro_fn, name: str) -> None:
        """
        Run a stream coroutine in a restart loop until stop_event is set.

        If the stream exits normally (e.g. no markets configured) or raises
        an unexpected exception, it is restarted after a brief wait.
        This ensures one stream finishing early never shuts down the agent.
        """
        while not stop_event.is_set():
            try:
                await coro_fn()
                if not stop_event.is_set():
                    _stream_restarts[name] += 1
                    logger.warning(
                        "agent1_stream_exited_restarting",
                        stream=name,
                        retry_in=10,
                    )
            except asyncio.CancelledError:
                break
            except Exception as exc:
                _stream_restarts[name] += 1
                _source_errors[name] += 1
                logger.error(
                    "agent1_stream_crashed",
                    stream=name,
                    error=str(exc),
                    retry_in=10,
                )
            if not stop_event.is_set():
                await asyncio.sleep(10)

    # Launch the three data streams as independent guarded tasks
    tasks = [
        asyncio.create_task(
            _guarded_stream(lambda: run_polymarket(publisher, detector), "polymarket"),
            name="polymarket",
        ),
        asyncio.create_task(
            _guarded_stream(lambda: run_binance(publisher, detector), "binance"),
            name="binance",
        ),
        asyncio.create_task(
            _guarded_stream(lambda: run_gold(publisher, detector), "gold"),
            name="gold",
        ),
    ]

    logger.info("agent1_running", streams=["polymarket", "binance", "gold"])

    # Block until SIGINT / SIGTERM
    await stop_event.wait()

    # Graceful shutdown
    logger.info("agent1_shutting_down")
    for task in tasks:
        task.cancel()
    await asyncio.gather(*tasks, return_exceptions=True)

    await runner.cleanup()
    await publisher.close()
    logger.info("agent1_stopped", total_events=dict(_event_counts))


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        sys.exit(0)
