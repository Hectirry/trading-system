"""
Agent 2B - confirmations + research enrichment.

Consumes:
  - candidate_signals (from Agent 2A)
  - cvd_signals + polymarket_orderbook (for confirmation context)

Publishes:
  - enriched_signals (for Agent 3)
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

from agents.agent2_signals.common.redis_consumer import consume_cvd_signals, consume_orderbook
from agents.agent2_signals.cvd_flow.signal_gen import CVDFlowSignalGen
from agents.agent2b_confirmations.enricher import ConfirmationEnricher
from agents.agent2b_confirmations.gold_signal_gen import GoldPriceSignalGen
from agents.agent3_risk.schemas.signals import SignalIn
from config.settings import get_settings

os.makedirs("logs", exist_ok=True)
_log_file = open("logs/agent2b.jsonl", "a", buffering=1)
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
_last_cvd_ts: datetime | None = None
_last_orderbook_ts: datetime | None = None
_last_gold_ts: datetime | None = None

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
    logger.info("agent2b_market_meta_refreshed", markets_with_meta=len(meta))


async def market_meta_loop(stop: asyncio.Event) -> None:
    async with ClientSession() as http:
        while not stop.is_set():
            await _refresh_market_meta(http)
            try:
                await asyncio.wait_for(stop.wait(), timeout=14_400)
            except asyncio.TimeoutError:
                pass


async def run_orderbook_cache(redis: aioredis.Redis, stop: asyncio.Event, channel: str) -> None:
    global _last_orderbook_ts
    async for msg in consume_orderbook(redis, stop, channel):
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
            elif msg.get("question"):
                entry["question"] = msg["question"]
            if meta.get("yes_volume_24h", 0) > 0:
                entry["yes_volume_24h"] = meta["yes_volume_24h"]
            _orderbook_cache[market_id] = entry
            _last_orderbook_ts = datetime.now(timezone.utc)
            _counts["orderbook_events"] += 1
        except Exception as exc:
            logger.warning("agent2b_orderbook_parse_error", error=str(exc))


async def run_cvd_cache(
    redis: aioredis.Redis,
    stop: asyncio.Event,
    enricher: ConfirmationEnricher,
    cvd_gen: CVDFlowSignalGen,
    channel: str,
) -> None:
    global _last_cvd_ts, _last_signal_ts
    async for cvd in consume_cvd_signals(redis, stop, channel):
        enricher.update_cvd(cvd)
        _last_cvd_ts = datetime.now(timezone.utc)
        _counts["cvd_events"] += 1
        try:
            signals = cvd_gen.analizar(cvd, _orderbook_cache)
            for sig in signals:
                enriched = enricher.enrich(sig, _orderbook_cache)
                await redis.publish("enriched_signals", enriched.to_json())
                _counts["cvd_signals"] += 1
                _counts["enriched_signals"] += 1
                _last_signal_ts = datetime.now(timezone.utc)
                logger.info(
                    "cvd_enriched_signal_published",
                    signal_id=enriched.signal_id,
                    market_id=enriched.market_id[:16],
                    score=round(enriched.score, 3),
                )
        except Exception as exc:
            logger.error("agent2b_cvd_gen_error", error=str(exc))


async def run_gold_signals(
    redis: aioredis.Redis,
    stop: asyncio.Event,
    gold_gen: GoldPriceSignalGen,
    enricher: ConfirmationEnricher,
) -> None:
    """Subscribe to gold_prices channel and emit gold_flow signals."""
    global _last_gold_ts, _last_signal_ts
    pubsub = redis.pubsub()
    await pubsub.subscribe("gold_prices")
    try:
        async for message in pubsub.listen():
            if stop.is_set():
                break
            if message["type"] != "message":
                continue
            try:
                import json as _json
                raw = message["data"]
                event = _json.loads(raw) if isinstance(raw, str) else raw
            except Exception as exc:
                logger.warning("agent2b_gold_parse_error", error=str(exc))
                continue

            _last_gold_ts = datetime.now(timezone.utc)
            _counts["gold_ticks"] += 1

            try:
                signals = gold_gen.process_tick(event, _orderbook_cache)
                for sig in signals:
                    enriched = enricher.enrich(sig, _orderbook_cache)
                    await redis.publish("enriched_signals", enriched.to_json())
                    _counts["gold_signals"] += 1
                    _counts["enriched_signals"] += 1
                    _last_signal_ts = datetime.now(timezone.utc)
                    logger.info(
                        "gold_signal_published",
                        signal_id=enriched.signal_id,
                        market_id=enriched.market_id[:16],
                        score=round(enriched.score, 3),
                        direccion=enriched.direccion,
                    )
            except Exception as exc:
                logger.error("agent2b_gold_gen_error", error=str(exc))
    finally:
        await pubsub.unsubscribe("gold_prices")
        await pubsub.aclose()


async def run_candidate_consumer(redis: aioredis.Redis, stop: asyncio.Event, enricher: ConfirmationEnricher) -> None:
    global _last_signal_ts
    pubsub = redis.pubsub()
    await pubsub.subscribe("candidate_signals")
    try:
        async for message in pubsub.listen():
            if stop.is_set():
                break
            if message["type"] != "message":
                continue
            try:
                sig = SignalIn.from_json(message["data"])
                _counts["candidate_signals"] += 1
            except Exception as exc:
                _counts["deserialize_errors"] += 1
                logger.warning("agent2b_candidate_parse_error", error=str(exc))
                continue

            try:
                enriched = enricher.enrich(sig, _orderbook_cache)
                await redis.publish("enriched_signals", enriched.to_json())
                _counts["enriched_signals"] += 1
                _last_signal_ts = datetime.now(timezone.utc)
                logger.info(
                    "enriched_signal_published",
                    signal_id=enriched.signal_id,
                    market_id=enriched.market_id[:16],
                    score=round(enriched.score, 3),
                )
            except Exception as exc:
                _counts["enrich_errors"] += 1
                logger.error("agent2b_enrich_error", error=str(exc))
    finally:
        await pubsub.unsubscribe("candidate_signals")
        await pubsub.aclose()


async def health_handler(request: web.Request) -> web.Response:
    now = datetime.now(timezone.utc)
    orderbook_stale_s = (
        round((now - _last_orderbook_ts).total_seconds(), 1)
        if _last_orderbook_ts
        else None
    )
    cvd_stale_s = (
        round((now - _last_cvd_ts).total_seconds(), 1)
        if _last_cvd_ts
        else None
    )
    gold_stale_s = (
        round((now - _last_gold_ts).total_seconds(), 1)
        if _last_gold_ts
        else None
    )
    body = {
        "status": "ok",
        "agent": "agent2b_confirmations",
        "uptime_seconds": round((now - _start).total_seconds(), 1),
        "orderbook_markets": len(_orderbook_cache),
        "markets_con_meta": len(_market_meta),
        "input_health": {
            "orderbook_stale_seconds": orderbook_stale_s,
            "cvd_stale_seconds": cvd_stale_s,
            "gold_stale_seconds": gold_stale_s,
        },
        "counts": dict(_counts),
        "candidate_signals": int(_counts.get("candidate_signals", 0)),
        "cvd_signals": int(_counts.get("cvd_signals", 0)),
        "gold_signals": int(_counts.get("gold_signals", 0)),
        "gold_ticks": int(_counts.get("gold_ticks", 0)),
        "enriched_signals": int(_counts.get("enriched_signals", 0)),
        "last_cvd_ts": _last_cvd_ts.isoformat() if _last_cvd_ts else None,
        "last_orderbook_ts": _last_orderbook_ts.isoformat() if _last_orderbook_ts else None,
        "last_gold_ts": _last_gold_ts.isoformat() if _last_gold_ts else None,
        "last_signal_ts": _last_signal_ts.isoformat() if _last_signal_ts else None,
        "timestamp": now.isoformat(),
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
    enricher = ConfirmationEnricher()

    def _handle(sig: signal.Signals) -> None:
        logger.info("agent2b_shutdown_signal", signal=sig.name)
        stop.set()

    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, _handle, sig)

    cvd_gen = CVDFlowSignalGen(
        min_delta_std=settings.cvd_min_delta_std,
        cooldown_s=int(settings.cvd_lookback_minutes * 60),
    )
    gold_gen = GoldPriceSignalGen(
        move_threshold_pct=float(getattr(settings, "gold_move_threshold_pct", 0.30)),
        cooldown_s=int(getattr(settings, "gold_signal_cooldown_s", 900)),
    )

    runner = await start_health_server(settings.health_check_host, settings.confirmations_health_port)
    await asyncio.gather(
        market_meta_loop(stop),
        run_orderbook_cache(redis, stop, settings.redis_channel_orderbook),
        run_cvd_cache(redis, stop, enricher, cvd_gen, settings.redis_channel_cvd),
        run_candidate_consumer(redis, stop, enricher),
        run_gold_signals(redis, stop, gold_gen, enricher),
        return_exceptions=True,
    )
    await runner.cleanup()
    await redis.aclose()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        sys.exit(0)
