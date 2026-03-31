"""
Agent 2A - Polymarket specialist.

Generates candidate signals from Polymarket-only structure (arbitrage/mispricing)
and publishes to Redis channel `candidate_signals`.
"""
from __future__ import annotations

import asyncio
import json
import os
import signal
import sys
from collections import defaultdict
from datetime import datetime, timezone
from typing import Any

import redis.asyncio as aioredis
import structlog
from aiohttp import ClientSession, web

from agents.agent2_signals.arbitrage.detector import ArbitrageDetector
from agents.agent2_signals.common.redis_consumer import consume_orderbook
from agents.agent3_risk.schemas.signals import SignalIn
from config.settings import get_settings

os.makedirs("logs", exist_ok=True)
_log_file = open("logs/agent2a.jsonl", "a", buffering=1)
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

_start = datetime.now(timezone.utc)
_orderbook_cache: dict[str, dict[str, Any]] = {}
_market_meta: dict[str, dict[str, Any]] = {}
_counts: dict[str, int] = defaultdict(int)
_last_signal_ts: datetime | None = None
_arbitrage_detector: ArbitrageDetector | None = None

_GAMMA_URL = "https://gamma-api.polymarket.com/markets"
_GAMMA_PARAMS = {
    "active": "true",
    "closed": "false",
    "limit": 300,
    "order": "volume24hr",
    "ascending": "false",
}


async def _refresh_market_meta(http: ClientSession) -> None:
    global _market_meta
    try:
        async with http.get(_GAMMA_URL, params=_GAMMA_PARAMS, timeout=15) as resp:
            if resp.status != 200:
                return
            markets = await resp.json()
    except Exception:
        return
    meta: dict[str, dict[str, Any]] = {}
    for m in markets:
        q = (m.get("question") or "")[:150]
        v = float(m.get("volume24hr") or m.get("volume") or 0)
        token_ids = m.get("clobTokenIds") or []
        if isinstance(token_ids, str):
            try:
                token_ids = json.loads(token_ids)
            except Exception:
                token_ids = []
        for tid in token_ids[:2]:
            meta[str(tid)] = {"question": q, "yes_volume_24h": v}
    _market_meta = meta


async def market_meta_loop(stop_event: asyncio.Event) -> None:
    async with ClientSession() as http:
        while not stop_event.is_set():
            await _refresh_market_meta(http)
            try:
                await asyncio.wait_for(stop_event.wait(), timeout=14_400)
            except asyncio.TimeoutError:
                pass


async def orderbook_loop(redis: aioredis.Redis, stop_event: asyncio.Event, channel: str) -> None:
    async for msg in consume_orderbook(redis, stop_event, channel):
        try:
            data_raw = msg.get("data", {})
            data = json.loads(data_raw) if isinstance(data_raw, str) else data_raw
            market_id = msg.get("market_id", "")
            if not market_id:
                continue
            entry = dict(data)
            meta = _market_meta.get(market_id, {})
            if meta.get("question"):
                entry["question"] = meta["question"]
            if meta.get("yes_volume_24h", 0) > 0:
                entry["yes_volume_24h"] = meta["yes_volume_24h"]
            _orderbook_cache[market_id] = entry
        except Exception as exc:
            logger.warning("agent2a_orderbook_parse_error", error=str(exc))


async def candidate_loop(redis: aioredis.Redis, stop_event: asyncio.Event) -> None:
    global _last_signal_ts, _arbitrage_detector
    settings = get_settings()
    detector = ArbitrageDetector(
        min_spread=settings.arbitrage_min_spread,
        min_zscore=settings.arbitrage_min_zscore,
    )
    _arbitrage_detector = detector
    while not stop_event.is_set():
        try:
            signals = detector.analizar(_orderbook_cache)
            for sig in signals:
                await redis.publish("candidate_signals", sig.to_json())
                _counts["candidate_signals"] += 1
                _last_signal_ts = datetime.now(timezone.utc)
                logger.info(
                    "candidate_signal_published",
                    signal_id=sig.signal_id,
                    tipo=sig.tipo,
                    market_id=sig.market_id[:16],
                    score=round(sig.score, 3),
                )
        except Exception as exc:
            logger.error("agent2a_candidate_loop_error", error=str(exc))
        try:
            await asyncio.wait_for(stop_event.wait(), timeout=60)
        except asyncio.TimeoutError:
            pass


async def health_handler(request: web.Request) -> web.Response:
    body = {
        "status": "ok",
        "agent": "agent2a_polymarket",
        "uptime_seconds": round((datetime.now(timezone.utc) - _start).total_seconds(), 1),
        "markets_monitoreados": len(_orderbook_cache),
        "markets_con_meta": len(_market_meta),
        "pares_arbitrage_activos": _arbitrage_detector.active_pairs if _arbitrage_detector else 0,
        "candidate_signals": _counts["candidate_signals"],
        "ultima_senal": _last_signal_ts.isoformat() if _last_signal_ts else None,
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }
    return web.Response(text=json.dumps(body), content_type="application/json")


async def start_health_server(host: str, port: int) -> web.AppRunner:
    app = web.Application()
    app.router.add_get("/health", health_handler)
    runner = web.AppRunner(app)
    await runner.setup()
    await web.TCPSite(runner, host, port).start()
    return runner


async def main() -> None:
    settings = get_settings()
    redis = aioredis.Redis(
        host=settings.redis_host,
        port=settings.redis_port,
        db=settings.redis_db,
        password=settings.redis_password or None,
        decode_responses=True,
    )
    await redis.ping()
    stop = asyncio.Event()

    def _handle(sig: signal.Signals) -> None:
        logger.info("agent2a_shutdown_signal", signal=sig.name)
        stop.set()

    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, _handle, sig)

    runner = await start_health_server(settings.health_check_host, settings.signals_health_port)
    await asyncio.gather(
        market_meta_loop(stop),
        orderbook_loop(redis, stop, settings.redis_channel_orderbook),
        candidate_loop(redis, stop),
        return_exceptions=True,
    )
    await runner.cleanup()
    await redis.aclose()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        sys.exit(0)

