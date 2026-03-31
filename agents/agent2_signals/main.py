"""
Agent 2 — Signal Generator main entry point.

Three parallel signal loops:
  - arbitrage_loop:     every 60s, scans orderbook cache for pair mispricing
  - copy_trading_loop:  every 300s refresh wallets; every 30s check positions
  - cvd_flow_loop:      real-time, consumes cvd_signals channel

All signals published to Redis 'pending_signals' → Agent 3.

Health check HTTP on port 8003.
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
from aiohttp import ClientSession, web

from agents.agent2_signals.arbitrage.detector import ArbitrageDetector
from agents.agent2_signals.common.redis_consumer import consume_cvd_signals, consume_orderbook
from agents.agent2_signals.common.signal_publisher import SignalPublisher
from agents.agent2_signals.copy_trading.signal_gen import CopyTradingSignalGen
from agents.agent2_signals.copy_trading.wallet_tracker import WalletTracker
from agents.agent2_signals.cvd_flow.signal_gen import CVDFlowSignalGen
from config.settings import get_settings

# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------
os.makedirs("logs", exist_ok=True)
_log_file = open("logs/agent2.jsonl", "a", buffering=1)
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
_last_signal_ts: datetime | None = None
_loop_errors: dict[str, int] = defaultdict(int)
_loop_restarts: dict[str, int] = defaultdict(int)
_last_input_ts: dict[str, datetime | None] = {
    "orderbook": None,
    "cvd": None,
}
_latency_stats: dict[str, dict[str, float]] = {
    "orderbook_cache_update": {"count": 0, "total_ms": 0.0, "max_ms": 0.0},
    "arbitrage_cycle": {"count": 0, "total_ms": 0.0, "max_ms": 0.0},
    "copy_trading_cycle": {"count": 0, "total_ms": 0.0, "max_ms": 0.0},
    "cvd_event": {"count": 0, "total_ms": 0.0, "max_ms": 0.0},
}
_no_signal_stats: dict[str, int] = defaultdict(int)

# In-memory orderbook cache shared across all sub-modules
_orderbook_cache: dict[str, dict[str, Any]] = {}

# Market metadata cache: market_id → {question, yes_volume_24h}
# Populated from Gamma API so orderbook events get enriched with question + real volume.
_market_meta: dict[str, dict[str, Any]] = {}

# Module-level pointers used by health_handler (avoids app-state threading issues)
_arbitrage_detector: ArbitrageDetector | None = None
_wallets_top_count: int = 0
_cvd_signal_gen: CVDFlowSignalGen | None = None

_GAMMA_URL = "https://gamma-api.polymarket.com/markets"
_GAMMA_PARAMS = {
    "active": "true",
    "closed": "false",
    "limit": 300,
    "order": "volume24hr",
    "ascending": "false",
}


def _record_latency(name: str, elapsed_ms: float) -> None:
    stats = _latency_stats[name]
    stats["count"] += 1
    stats["total_ms"] += elapsed_ms
    stats["max_ms"] = max(stats["max_ms"], elapsed_ms)


# ---------------------------------------------------------------------------
# Gamma market metadata refresh
# ---------------------------------------------------------------------------

async def _refresh_market_meta(http: ClientSession) -> None:
    """
    Fetch active market metadata from Gamma API and populate _market_meta.

    Stores: market_id (YES token) → {question, yes_volume_24h}
    This is required because the CLOB /book endpoint does not return volume
    or question, so orderbook events arrive with yes_volume_24h=0 and question="".
    """
    global _market_meta
    try:
        async with http.get(_GAMMA_URL, params=_GAMMA_PARAMS, timeout=15) as resp:
            if resp.status != 200:
                logger.warning("gamma_meta_bad_status", status=resp.status)
                return
            markets = await resp.json()
    except Exception as exc:
        logger.warning("gamma_meta_fetch_error", error=str(exc))
        return

    meta: dict[str, dict[str, Any]] = {}
    for m in markets:
        question = (m.get("question") or "")[:150]
        volume = float(m.get("volume24hr") or m.get("volume") or 0)
        token_ids_raw = m.get("clobTokenIds") or []
        if isinstance(token_ids_raw, str):
            try:
                token_ids_raw = json.loads(token_ids_raw)
            except Exception:
                token_ids_raw = []
        # Index both YES (0) and NO (1) tokens — agent1 WS uses YES tokens but
        # some discover paths may use NO tokens; covering both ensures enrichment.
        for tid in token_ids_raw[:2]:
            meta[str(tid)] = {"question": question, "yes_volume_24h": volume}

    _market_meta = meta
    logger.info("market_meta_refreshed", markets_with_meta=len(meta))


async def market_meta_loop(
    stop_event: asyncio.Event,
    interval_s: int = 14_400,  # 4 hours
) -> None:
    """Periodically refresh market metadata (question + volume) from Gamma."""
    async with ClientSession() as http:
        while not stop_event.is_set():
            await _refresh_market_meta(http)
            try:
                await asyncio.wait_for(stop_event.wait(), timeout=interval_s)
            except asyncio.TimeoutError:
                pass


# ---------------------------------------------------------------------------
# Orderbook cache updater
# ---------------------------------------------------------------------------

async def run_orderbook_cache(
    redis: aioredis.Redis,
    stop_event: asyncio.Event,
    channel: str = "polymarket_orderbook",
) -> None:
    """Keep _orderbook_cache fresh from polymarket_orderbook channel."""
    async for msg in consume_orderbook(redis, stop_event, channel):
        try:
            t0 = time.perf_counter()
            data_raw = msg.get("data", {})
            data = json.loads(data_raw) if isinstance(data_raw, str) else data_raw
            market_id = msg.get("market_id", "")
            if not market_id:
                continue

            entry = dict(data)

            # Enrich with question and real volume from Gamma meta cache.
            # The CLOB /book endpoint never returns question or 24h volume,
            # so without this enrichment the arbitrage detector sees empty
            # questions (no pair matching) and volume=0 (liquidity filter drops all).
            meta = _market_meta.get(market_id, {})
            if meta.get("question"):
                entry["question"] = meta["question"]
            elif msg.get("question"):
                entry["question"] = msg["question"]

            if meta.get("yes_volume_24h", 0) > 0:
                entry["yes_volume_24h"] = meta["yes_volume_24h"]

            _orderbook_cache[market_id] = entry
            _last_input_ts["orderbook"] = datetime.now(timezone.utc)
            _record_latency("orderbook_cache_update", (time.perf_counter() - t0) * 1000)
        except Exception as exc:
            _loop_errors["orderbook_cache"] += 1
            logger.warning("orderbook_cache_parse_error", error=str(exc))


# ---------------------------------------------------------------------------
# Arbitrage loop
# ---------------------------------------------------------------------------

async def arbitrage_loop(
    publisher: SignalPublisher,
    stop_event: asyncio.Event,
    interval_s: int = 60,
) -> None:
    global _last_signal_ts, _arbitrage_detector
    settings = get_settings()
    detector = ArbitrageDetector(
        min_spread=settings.arbitrage_min_spread,
        min_zscore=settings.arbitrage_min_zscore,
    )
    _arbitrage_detector = detector
    logger.info("arbitrage_loop_started")

    while not stop_event.is_set():
        try:
            t0 = time.perf_counter()
            signals = detector.analizar(_orderbook_cache)
            if not _orderbook_cache:
                _no_signal_stats["arbitrage_empty_cache"] += 1
            if detector.active_pairs == 0:
                _no_signal_stats["arbitrage_no_pairs"] += 1
            if not signals:
                _no_signal_stats["arbitrage_no_signal_cycles"] += 1
            if _orderbook_cache:
                # Log first 5 markets for diagnostics (only once, until pairs form)
                if detector.active_pairs == 0 and len(_orderbook_cache) > 0:
                    sample = list(_orderbook_cache.items())[:5]
                    for mid, d in sample:
                        logger.debug(
                            "arbitrage_market_sample",
                            market_id=mid[:20],
                            question=d.get("question", "")[:60],
                            yes_volume_24h=d.get("yes_volume_24h", 0),
                            mid_price=d.get("mid_price"),
                        )
            for sig in signals:
                await publisher.publish(sig)
                _signal_counts["arbitrage"] += 1
                _last_signal_ts = datetime.now(timezone.utc)
            _record_latency("arbitrage_cycle", (time.perf_counter() - t0) * 1000)
        except Exception as exc:
            _loop_errors["arbitrage"] += 1
            logger.error("arbitrage_loop_error", error=str(exc))

        try:
            await asyncio.wait_for(stop_event.wait(), timeout=interval_s)
        except asyncio.TimeoutError:
            pass


# ---------------------------------------------------------------------------
# Copy trading loop
# ---------------------------------------------------------------------------

async def copy_trading_loop(
    redis: aioredis.Redis,
    publisher: SignalPublisher,
    stop_event: asyncio.Event,
    refresh_interval_s: int = 14_400,  # 4 hours
    check_interval_s: int = 30,
) -> None:
    global _last_signal_ts, _wallets_top_count
    settings = get_settings()
    tracker = WalletTracker(
        subgraph_url=settings.polymarket_subgraph_url,
        refresh_hours=refresh_interval_s / 3600,
    )
    gen = CopyTradingSignalGen(min_position_usd=settings.copy_trading_min_position_usd)
    logger.info("copy_trading_loop_started")

    async with ClientSession() as http:
        while not stop_event.is_set():
            try:
                t0 = time.perf_counter()
                if tracker.needs_refresh():
                    await tracker.refresh(http)
                    await tracker.persist(redis)
                    _wallets_top_count = len(tracker.top_wallets)

                if tracker.top_wallets:
                    signals = gen.analizar(
                        tracker.top_wallets,
                        tracker.wallet_db,
                        _orderbook_cache,
                    )
                    if not signals:
                        _no_signal_stats["copy_trading_no_signal_cycles"] += 1
                    for sig in signals:
                        await publisher.publish(sig)
                        _signal_counts["copy_trading"] += 1
                        _last_signal_ts = datetime.now(timezone.utc)
                else:
                    _no_signal_stats["copy_trading_no_wallets"] += 1
                _record_latency("copy_trading_cycle", (time.perf_counter() - t0) * 1000)

            except Exception as exc:
                _loop_errors["copy_trading"] += 1
                logger.error("copy_trading_loop_error", error=str(exc))

            try:
                await asyncio.wait_for(stop_event.wait(), timeout=check_interval_s)
            except asyncio.TimeoutError:
                pass


# ---------------------------------------------------------------------------
# CVD flow loop
# ---------------------------------------------------------------------------

async def cvd_flow_loop(
    redis: aioredis.Redis,
    publisher: SignalPublisher,
    stop_event: asyncio.Event,
    channel: str = "cvd_signals",
) -> None:
    global _last_signal_ts
    global _cvd_signal_gen
    settings = get_settings()
    gen = CVDFlowSignalGen(
        min_delta_std=settings.cvd_min_delta_std,
        cooldown_s=int(settings.cvd_lookback_minutes * 60),
    )
    _cvd_signal_gen = gen
    logger.info("cvd_flow_loop_started")

    async for cvd_event in consume_cvd_signals(redis, stop_event, channel):
        try:
            t0 = time.perf_counter()
            _no_signal_stats["cvd_events_seen"] += 1
            signals = gen.analizar(cvd_event, _orderbook_cache)
            _last_input_ts["cvd"] = datetime.now(timezone.utc)
            if not signals:
                _no_signal_stats["cvd_events_no_signal"] += 1
            for sig in signals:
                await publisher.publish(sig)
                _signal_counts["cvd_flow"] += 1
                _last_signal_ts = datetime.now(timezone.utc)
            _record_latency("cvd_event", (time.perf_counter() - t0) * 1000)
        except Exception as exc:
            _loop_errors["cvd_flow"] += 1
            logger.error("cvd_flow_loop_error", error=str(exc))


# ---------------------------------------------------------------------------
# Health check
# ---------------------------------------------------------------------------

async def health_handler(request: web.Request) -> web.Response:
    now = datetime.now(timezone.utc)
    uptime = (now - _start_time).total_seconds()
    latency = {}
    for k, stats in _latency_stats.items():
        c = int(stats["count"])
        latency[k] = {
            "avg_ms": round((stats["total_ms"] / c), 3) if c else 0.0,
            "max_ms": round(stats["max_ms"], 3),
            "samples": c,
        }
    body = {
        "status": "ok",
        "agent": "agent2_signals",
        "uptime_seconds": round(uptime, 1),
        "markets_monitoreados": len(_orderbook_cache),
        "markets_con_meta": len(_market_meta),
        "pares_arbitrage_activos": _arbitrage_detector.active_pairs if _arbitrage_detector else 0,
        "wallets_top_tracked": _wallets_top_count,
        "signals_generadas_1h": dict(_signal_counts),
        "ultima_senal": _last_signal_ts.isoformat() if _last_signal_ts else None,
        "motivos_no_senal": dict(_no_signal_stats),
        "cvd_diagnostico": (
            _cvd_signal_gen.analyzer.stats if _cvd_signal_gen is not None else {}
        ),
        "input_health": {
            "orderbook_last_ts": _last_input_ts["orderbook"].isoformat() if _last_input_ts["orderbook"] else None,
            "orderbook_stale_seconds": round((now - _last_input_ts["orderbook"]).total_seconds(), 1)
            if _last_input_ts["orderbook"] else None,
            "cvd_last_ts": _last_input_ts["cvd"].isoformat() if _last_input_ts["cvd"] else None,
            "cvd_stale_seconds": round((now - _last_input_ts["cvd"]).total_seconds(), 1)
            if _last_input_ts["cvd"] else None,
        },
        "loop_errors": dict(_loop_errors),
        "loop_restarts": dict(_loop_restarts),
        "processing_latency_ms": latency,
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }
    return web.Response(text=json.dumps(body), content_type="application/json")


async def start_health_server(host: str, port: int) -> web.AppRunner:
    app = web.Application()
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
    logger.info("agent2_starting", environment=settings.environment)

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

    publisher = SignalPublisher(redis_client)
    stop_event = asyncio.Event()

    def _handle_signal(sig: signal.Signals) -> None:
        logger.info("agent2_shutdown_signal", signal=sig.name)
        stop_event.set()

    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, _handle_signal, sig)

    runner = await start_health_server(settings.health_check_host, settings.signals_health_port)

    logger.info("agent2_running")

    await asyncio.gather(
        run_orderbook_cache(redis_client, stop_event, settings.redis_channel_orderbook),
        arbitrage_loop(publisher, stop_event),
        copy_trading_loop(redis_client, publisher, stop_event),
        cvd_flow_loop(redis_client, publisher, stop_event, settings.redis_channel_cvd),
        market_meta_loop(stop_event),
        return_exceptions=True,
    )

    await runner.cleanup()
    await redis_client.aclose()
    logger.info("agent2_stopped", signal_counts=dict(_signal_counts))


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        sys.exit(0)
