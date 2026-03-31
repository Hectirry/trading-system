"""
Agent 3 — Risk Manager main entry point.

Consumes trade signals from Redis channel 'pending_signals'.
Evaluates each signal against:
  1. Hard rules (Python-only, fail-fast)
  2. Half-Kelly position sizing
  3. Optional LLM evaluation (Sonnet, grey-zone only)

Publishes:
  - approved_signals  → approved RiskDecision (goes to Agent 4)
  - rejected_signals  → rejected RiskDecision (audit trail)

Maintains portfolio state in Redis (positions, capital, drawdown).
Serves health check on port 8002.

Run:
    python -m agents.agent3_risk.main
"""
from __future__ import annotations

import asyncio
import json
import os
import signal
import sys
import time
from collections import defaultdict, deque
from datetime import datetime, timezone
from typing import Any

import redis.asyncio as aioredis
import structlog
from aiohttp import ClientSession, web

from agents.agent3_risk.evaluator.correlation import mercados_correlacionados
from agents.agent3_risk.evaluator.hard_rules import (
    check_correlacion,
    check_drawdown_sistema,
    check_exposicion_estrategia,
    check_gas_poligon,
    check_liquidez,
    check_mercado_cercano_resolucion,
    check_posicion_maxima,
    check_precio_extremo,
    check_score_minimo,
    check_spread,
)
from agents.agent3_risk.evaluator.llm_evaluator import LLMEvaluator
from agents.agent3_risk.evaluator.position_sizer import (
    calcular_kelly_binario,
    calcular_position_size,
    estimar_gas_usd,
    estimar_slippage_pct,
)
from agents.agent3_risk.portfolio.state import PortfolioState
from agents.agent3_risk.schemas.signals import RiskDecision, SignalIn
from config.settings import get_settings

# ---------------------------------------------------------------------------
# Structured logging
# ---------------------------------------------------------------------------
import os as _os
_os.makedirs("logs", exist_ok=True)
_log_file = open("logs/agent3.jsonl", "a", buffering=1)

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
# Global counters for health check
# ---------------------------------------------------------------------------
_start_time = datetime.now(timezone.utc)
_counts: dict[str, int] = {
    "evaluadas": 0,
    "aprobadas": 0,
    "rechazadas": 0,
}
_rejection_reasons: dict[str, int] = defaultdict(int)

# In-memory orderbook cache: market_id → latest orderbook data dict
_orderbook_cache: dict[str, dict[str, Any]] = {}
_orderbook_last_update: datetime | None = None
_last_signal_ts: datetime | None = None
_consumer_errors: dict[str, int] = defaultdict(int)
_eval_latency = {"count": 0, "total_ms": 0.0, "max_ms": 0.0}

# Gamma market metadata cache: market_id → {question, yes_volume_24h}
_market_meta: dict[str, dict[str, Any]] = {}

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
                logger.warning("agent3_gamma_meta_bad_status", status=resp.status)
                return
            markets = await resp.json()
    except Exception as exc:
        logger.warning("agent3_gamma_meta_fetch_error", error=str(exc))
        return
    meta: dict[str, dict[str, Any]] = {}
    for m in markets:
        q = (m.get("question") or "")[:150]
        v = float(m.get("volume24hr") or m.get("volume") or 0)
        token_ids = m.get("clobTokenIds") or []
        if isinstance(token_ids, str):
            try:
                import json as _json
                token_ids = _json.loads(token_ids)
            except Exception:
                token_ids = []
        for tid in token_ids[:2]:
            meta[str(tid)] = {"question": q, "yes_volume_24h": v}
    _market_meta = meta
    logger.info("agent3_market_meta_refreshed", markets_with_meta=len(meta))


async def market_meta_loop(stop_event: asyncio.Event) -> None:
    async with ClientSession() as http:
        while not stop_event.is_set():
            await _refresh_market_meta(http)
            try:
                await asyncio.wait_for(stop_event.wait(), timeout=14_400)
            except asyncio.TimeoutError:
                pass


# ---------------------------------------------------------------------------
# Signal evaluation pipeline
# ---------------------------------------------------------------------------

async def evaluar_signal(
    signal: SignalIn,
    portfolio: PortfolioState,
    llm: LLMEvaluator,
    settings,
) -> RiskDecision:
    """
    Run the full evaluation pipeline for one signal.

    Pipeline:
    1. All 10 hard rules (fail-fast on first failure)
    2. Kelly position sizing
    3. Gas hard rule (requires size)
    4. LLM evaluation (if in grey zone or complex context)
    5. Build and return RiskDecision
    """
    t0 = time.perf_counter()
    log = logger.bind(signal_id=signal.signal_id, market_id=signal.market_id[:16])

    # Fetch portfolio state once — used by multiple rules
    state = await portfolio.get_portfolio_state()
    market_data = _orderbook_cache.get(signal.market_id, {})

    # ------------------------------------------------------------------
    # 1. Hard rules — fail-fast
    # ------------------------------------------------------------------
    hard_checks = [
        ("check_drawdown_sistema", lambda: check_drawdown_sistema(state)),
        ("check_score_minimo",     lambda: check_score_minimo(signal, settings.risk_min_score)),
        ("check_precio_extremo",   lambda: check_precio_extremo(signal)),
        ("check_liquidez",         lambda: check_liquidez(market_data, settings.risk_min_liquidity_usd)),
        ("check_spread",           lambda: check_spread(market_data, settings.risk_max_spread_pct)),
        ("check_posicion_maxima",  lambda: check_posicion_maxima(
            signal, state["capital_total"], state,
            settings.risk_max_position_pct, settings.min_position_usd,
        )),
        ("check_exposicion_estrategia", lambda: check_exposicion_estrategia(
            signal, state, state["capital_total"], settings.risk_max_strategy_pct,
        )),
        ("check_correlacion",      lambda: check_correlacion(
            signal, state["posiciones_abiertas"]
        )),
        ("check_mercado_cercano",  lambda: check_mercado_cercano_resolucion(market_data)),
    ]

    for rule_name, rule_fn in hard_checks:
        passed, motivo = rule_fn()
        if not passed:
            log.info("signal_rejected_hard_rule", regla=rule_name, motivo=motivo)
            return RiskDecision.rejected(
                signal_id=signal.signal_id,
                motivo=motivo,
                regla=rule_name,
            )

    # ------------------------------------------------------------------
    # 2. Kelly sizing
    # ------------------------------------------------------------------
    kelly = calcular_kelly_binario(signal.score, signal.precio_entrada)
    size_usd = calcular_position_size(
        kelly_fraction=kelly,
        capital_disponible=state["capital_disponible"],
        max_posicion_pct=settings.risk_max_position_pct,
        min_posicion_usd=settings.min_position_usd,
        max_posicion_usd=settings.max_position_usd,
    )

    if size_usd <= 0:
        return RiskDecision.rejected(
            signal_id=signal.signal_id,
            motivo="Kelly sizing resultó en posición cero (sin edge)",
            regla="calcular_kelly_binario",
            kelly_fraction=kelly,
        )

    # ------------------------------------------------------------------
    # 3. Gas hard rule (requires size)
    # ------------------------------------------------------------------
    passed, motivo = check_gas_poligon(
        position_size_usd=size_usd,
        matic_price_usd=settings.matic_price_usd,
        gas_units=settings.gas_units_polygon,
        max_gas_pct=settings.risk_max_gas_pct,
    )
    if not passed:
        log.info("signal_rejected_gas", motivo=motivo, size_usd=size_usd)
        return RiskDecision.rejected(
            signal_id=signal.signal_id,
            motivo=motivo,
            regla="check_gas_poligon",
            kelly_fraction=kelly,
        )

    gas_usd      = estimar_gas_usd(size_usd, matic_price_usd=settings.matic_price_usd, gas_units=settings.gas_units_polygon)
    slippage_pct = estimar_slippage_pct(market_data)

    # ------------------------------------------------------------------
    # 4. LLM evaluation (grey zone or complex context)
    # ------------------------------------------------------------------
    evaluacion_llm: str | None = None

    if LLMEvaluator.debe_evaluar(signal.score, signal.justificacion):
        correlacionados = mercados_correlacionados(
            signal.market_question, state["posiciones_abiertas"]
        )
        aprobada_llm, motivo_llm, ajuste = llm.evaluar(
            signal_id=signal.signal_id,
            market_question=signal.market_question,
            direccion=signal.direccion,
            precio_entrada=signal.precio_entrada,
            score=signal.score,
            justificacion=signal.justificacion,
            size_usd=size_usd,
            portfolio_state=state,
            correlacionados=correlacionados,
        )
        evaluacion_llm = motivo_llm

        if not aprobada_llm:
            return RiskDecision.rejected(
                signal_id=signal.signal_id,
                motivo=f"LLM rechazó: {motivo_llm}",
                regla="llm_evaluator",
                kelly_fraction=kelly,
            )

        size_usd = round(size_usd * ajuste, 2)
        if size_usd < settings.min_position_usd:
            return RiskDecision.rejected(
                signal_id=signal.signal_id,
                motivo=f"LLM ajustó tamaño a ${size_usd:.2f} < mínimo",
                regla="llm_evaluator_size_adjustment",
                kelly_fraction=kelly,
            )

    # ------------------------------------------------------------------
    # 5. Approved
    # ------------------------------------------------------------------
    log.info(
        "signal_approved",
        size_usd=size_usd,
        kelly=kelly,
        gas_usd=gas_usd,
        slippage_pct=slippage_pct,
        llm_used=(evaluacion_llm is not None),
    )
    return RiskDecision.approved(
        signal_id=signal.signal_id,
        position_size_usd=size_usd,
        precio_entrada=signal.precio_entrada,
        kelly_fraction=kelly,
        gas_estimado_usd=gas_usd,
        slippage_estimado_pct=slippage_pct,
        evaluacion_llm=evaluacion_llm,
    )


def _record_eval_latency(elapsed_ms: float) -> None:
    _eval_latency["count"] += 1
    _eval_latency["total_ms"] += elapsed_ms
    _eval_latency["max_ms"] = max(_eval_latency["max_ms"], elapsed_ms)


# ---------------------------------------------------------------------------
# Redis stream handlers
# ---------------------------------------------------------------------------

async def run_signal_consumer(
    redis_client: aioredis.Redis,
    portfolio: PortfolioState,
    llm: LLMEvaluator,
    settings,
    stop_event: asyncio.Event,
) -> None:
    """Subscribe to pending_signals and process each signal."""
    global _last_signal_ts
    pubsub = redis_client.pubsub()
    channels = ("enriched_signals", "pending_signals")
    await pubsub.subscribe(*channels)
    logger.info("risk_manager_subscribed", channels=list(channels))

    try:
        async for message in pubsub.listen():
            if stop_event.is_set():
                break
            if message["type"] != "message":
                continue

            raw = message["data"]
            try:
                signal = SignalIn.from_json(raw)
            except Exception as exc:
                _consumer_errors["signal_deserialize"] += 1
                logger.error("signal_deserialize_error", error=str(exc))
                continue

            _counts["evaluadas"] += 1
            _last_signal_ts = datetime.now(timezone.utc)

            try:
                t0 = time.perf_counter()
                decision = await evaluar_signal(signal, portfolio, llm, settings)
                _record_eval_latency((time.perf_counter() - t0) * 1000)
            except Exception as exc:
                _consumer_errors["signal_evaluation"] += 1
                logger.error(
                    "signal_evaluation_unhandled_error",
                    signal_id=signal.signal_id,
                    error=str(exc),
                )
                continue

            # Publish to appropriate channel
            channel = "approved_signals" if decision.aprobada else "rejected_signals"
            await redis_client.publish(channel, decision.to_json())

            if decision.aprobada:
                _counts["aprobadas"] += 1
                await portfolio.update_position_opened(
                    signal_id=signal.signal_id,
                    size_usd=decision.position_size_usd,
                    market_id=signal.market_id,
                    market_question=signal.market_question,
                    direction=signal.direccion,
                    tipo=signal.tipo,
                    precio_entrada=signal.precio_entrada,
                )
            else:
                _counts["rechazadas"] += 1
                regla = decision.regla_bloqueante or "unknown"
                _rejection_reasons[regla] += 1

    finally:
        await pubsub.unsubscribe(*channels)
        await pubsub.aclose()


async def run_orderbook_cache(
    redis_client: aioredis.Redis,
    stop_event: asyncio.Event,
) -> None:
    """
    Subscribe to polymarket_orderbook and keep _orderbook_cache fresh.

    This gives the evaluator up-to-date liquidity/spread data without
    making synchronous REST calls during signal evaluation.
    """
    global _orderbook_last_update
    pubsub = redis_client.pubsub()
    await pubsub.subscribe("polymarket_orderbook")
    logger.info("orderbook_cache_subscribed", channel="polymarket_orderbook")

    try:
        async for message in pubsub.listen():
            if stop_event.is_set():
                break
            if message["type"] != "message":
                continue
            try:
                event = json.loads(message["data"])
                data_raw = event.get("data", "{}")
                data = json.loads(data_raw) if isinstance(data_raw, str) else data_raw
                market_id = event.get("market_id", "")
                if market_id:
                    entry = dict(data)
                    meta = _market_meta.get(market_id, {})
                    if meta.get("question"):
                        entry["question"] = meta["question"]
                    if meta.get("yes_volume_24h", 0) > 0:
                        entry["yes_volume_24h"] = meta["yes_volume_24h"]
                    _orderbook_cache[market_id] = entry
                    _orderbook_last_update = datetime.now(timezone.utc)
            except Exception as exc:
                _consumer_errors["orderbook_parse"] += 1
                logger.warning("orderbook_cache_parse_error", error=str(exc))
    finally:
        await pubsub.unsubscribe("polymarket_orderbook")
        await pubsub.aclose()


# ---------------------------------------------------------------------------
# Health check
# ---------------------------------------------------------------------------

async def health_handler(request: web.Request) -> web.Response:
    settings = request.app["settings"]
    portfolio = request.app["portfolio"]

    try:
        state = await portfolio.get_portfolio_state()
    except Exception:
        state = {}

    now = datetime.now(timezone.utc)
    uptime = (now - _start_time).total_seconds()
    c = int(_eval_latency["count"])

    body = {
        "status": "ok",
        "agent": "agent3_risk",
        "uptime_seconds": round(uptime, 1),
        "capital_disponible": round(state.get("capital_disponible", 0), 2),
        "posiciones_abiertas": len(state.get("posiciones_abiertas", [])),
        "drawdown_actual_pct": round(state.get("drawdown_actual", 0.0) * 100, 2),
        "modo_conservador": state.get("modo_conservador", False),
        "signals_evaluadas": _counts["evaluadas"],
        "signals_aprobadas": _counts["aprobadas"],
        "signals_rechazadas": _counts["rechazadas"],
        "motivos_rechazo": dict(_rejection_reasons),
        "ultima_senal_ts": _last_signal_ts.isoformat() if _last_signal_ts else None,
        "orderbook_cache_last_ts": _orderbook_last_update.isoformat() if _orderbook_last_update else None,
        "orderbook_cache_stale_seconds": round((now - _orderbook_last_update).total_seconds(), 1)
        if _orderbook_last_update else None,
        "markets_con_meta": len(_market_meta),
        "consumer_errors": dict(_consumer_errors),
        "eval_latency_ms": {
            "avg_ms": round((_eval_latency["total_ms"] / c), 3) if c else 0.0,
            "max_ms": round(_eval_latency["max_ms"], 3),
            "samples": c,
        },
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }
    return web.Response(
        text=json.dumps(body), content_type="application/json"
    )


async def start_health_server(host: str, port: int, settings, portfolio) -> web.AppRunner:
    app = web.Application()
    app["settings"] = settings
    app["portfolio"] = portfolio
    app.router.add_get("/health", health_handler)
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, host, port)
    await site.start()
    logger.info("health_check_started", host=host, port=port)
    return runner


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

async def main() -> None:
    settings = get_settings()
    logger.info("agent3_starting", environment=settings.environment)

    # Redis connection
    try:
        redis_client = aioredis.Redis(
            host=settings.redis_host,
            port=settings.redis_port,
            db=settings.redis_db,
            password=settings.redis_password or None,
            decode_responses=True,
        )
        await redis_client.ping()
        logger.info("redis_connected", host=settings.redis_host)
    except Exception as exc:
        logger.critical("redis_connection_failed", error=str(exc))
        # Don't crash — keep retrying is handled by systemd restart
        raise

    # Portfolio state
    portfolio = PortfolioState(redis_client, settings.capital_inicial)
    await portfolio.initialize()

    # LLM evaluator
    llm = LLMEvaluator(
        api_key=settings.anthropic_api_key,
        model="claude-sonnet-4-6",
        max_calls_per_hour=settings.llm_risk_max_calls_per_hour,
    )

    # Health check server
    runner = await start_health_server(
        settings.health_check_host,
        settings.risk_health_port,
        settings,
        portfolio,
    )

    # Shutdown event
    stop_event = asyncio.Event()

    def _handle_signal(sig: signal.Signals) -> None:
        logger.info("agent3_shutdown_signal", signal=sig.name)
        stop_event.set()

    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, _handle_signal, sig)

    logger.info("agent3_running")

    # Run consumers concurrently
    await asyncio.gather(
        market_meta_loop(stop_event),
        run_signal_consumer(redis_client, portfolio, llm, settings, stop_event),
        run_orderbook_cache(redis_client, stop_event),
        return_exceptions=True,
    )

    await runner.cleanup()
    await redis_client.aclose()
    logger.info("agent3_stopped", counts=dict(_counts))


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        sys.exit(0)
