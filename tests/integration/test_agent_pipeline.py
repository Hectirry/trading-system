"""
Integration tests for the Redis event pipeline across agents.

Flow covered:
  Agent 2 (SignalPublisher) -> pending_signals
  Agent 3 (run_signal_consumer) -> approved_signals / rejected_signals
  Agent 4 (run_signal_consumer) -> execution_results
"""
from __future__ import annotations

import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest
import pytest_asyncio

try:
    import fakeredis.aioredis as fakeredis_async
    _HAS_FAKEREDIS = True
except ImportError:
    _HAS_FAKEREDIS = False

from agents.agent2_signals.common.signal_publisher import SignalPublisher
from agents.agent3_risk.main import run_signal_consumer as run_agent3_consumer
from agents.agent3_risk.portfolio.state import PortfolioState
from agents.agent3_risk.schemas.signals import RiskDecision, SignalIn
from agents.agent4_execution.executor.order_manager import OrderManager
from agents.agent4_execution.main import run_signal_consumer as run_agent4_consumer
from agents.agent4_execution.schemas.execution import ExecutionReport

pytestmark = pytest.mark.skipif(
    not _HAS_FAKEREDIS, reason="fakeredis not installed"
)


def _risk_settings() -> SimpleNamespace:
    return SimpleNamespace(
        risk_min_score=0.70,
        risk_min_liquidity_usd=5_000.0,
        risk_max_slippage_pct=0.02,
        risk_max_spread_pct=0.10,
        risk_max_position_pct=0.10,
        risk_max_strategy_pct=0.20,
        risk_max_gas_pct=0.005,
        min_position_usd=5.0,
        max_position_usd=100.0,
        matic_price_usd=0.50,
        gas_units_polygon=100_000,
    )


class _LLMStub:
    def evaluar(self, **_: object) -> tuple[bool, str, float]:
        return True, "llm_stub", 1.0


async def _next_message(pubsub, timeout_s: float = 2.0) -> str:
    deadline = asyncio.get_running_loop().time() + timeout_s
    while asyncio.get_running_loop().time() < deadline:
        message = await pubsub.get_message(
            ignore_subscribe_messages=True, timeout=0.1
        )
        if message and message.get("type") == "message":
            return message["data"]
        await asyncio.sleep(0.01)
    raise TimeoutError("No pubsub message received before timeout")


@pytest_asyncio.fixture
async def fake_redis():
    r = fakeredis_async.FakeRedis(decode_responses=True)
    yield r
    await r.aclose()


@pytest_asyncio.fixture
async def portfolio(fake_redis):
    ps = PortfolioState(fake_redis, capital_inicial=1000.0)
    await ps.initialize()
    return ps


def _make_signal(score: float = 0.90, justificacion: str = "flujo tecnico limpio") -> SignalIn:
    return SignalIn(
        tipo="arbitrage",
        market_id="market-integration-001",
        market_question="Will BTC be above 100k by year-end?",
        direccion="YES",
        score=score,
        precio_entrada=0.50,
        precio_objetivo=0.80,
        justificacion=justificacion,
        metadata={"source": "integration_test"},
    )


@pytest.mark.asyncio
async def test_agent2_to_agent3_approved_signal(fake_redis, portfolio):
    settings = _risk_settings()
    stop_event = asyncio.Event()
    llm = _LLMStub()

    approved_sub = fake_redis.pubsub()
    await approved_sub.subscribe("approved_signals")

    task = asyncio.create_task(
        run_agent3_consumer(fake_redis, portfolio, llm, settings, stop_event)
    )
    signal = _make_signal(score=0.90, justificacion="microestructura favorable")

    try:
        await asyncio.sleep(0.05)  # let consumer subscribe before publishing
        publisher = SignalPublisher(fake_redis)
        await publisher.publish(signal)

        raw_decision = await _next_message(approved_sub)
        decision = RiskDecision.from_json(raw_decision)
        assert decision.aprobada is True
        assert decision.signal_id == signal.signal_id
        assert decision.position_size_usd > 0
    finally:
        stop_event.set()
        await fake_redis.publish("pending_signals", signal.to_json())
        await asyncio.wait_for(task, timeout=2.0)
        await approved_sub.unsubscribe("approved_signals")
        await approved_sub.aclose()


@pytest.mark.asyncio
async def test_agent2_to_agent3_rejected_signal(fake_redis, portfolio):
    settings = _risk_settings()
    stop_event = asyncio.Event()
    llm = _LLMStub()

    rejected_sub = fake_redis.pubsub()
    await rejected_sub.subscribe("rejected_signals")

    task = asyncio.create_task(
        run_agent3_consumer(fake_redis, portfolio, llm, settings, stop_event)
    )
    signal = _make_signal(score=0.60, justificacion="score bajo")

    try:
        await asyncio.sleep(0.05)  # let consumer subscribe before publishing
        publisher = SignalPublisher(fake_redis)
        await publisher.publish(signal)

        raw_decision = await _next_message(rejected_sub)
        decision = RiskDecision.from_json(raw_decision)
        assert decision.aprobada is False
        assert decision.signal_id == signal.signal_id
        assert decision.regla_bloqueante == "check_score_minimo"
    finally:
        stop_event.set()
        await fake_redis.publish("pending_signals", signal.to_json())
        await asyncio.wait_for(task, timeout=2.0)
        await rejected_sub.unsubscribe("rejected_signals")
        await rejected_sub.aclose()


@pytest.mark.asyncio
async def test_agent2_agent3_agent4_end_to_end_execution_results(fake_redis, portfolio):
    settings = _risk_settings()
    stop_event_3 = asyncio.Event()
    stop_event_4 = asyncio.Event()
    llm = _LLMStub()

    clob = MagicMock()
    clob.get_current_price = AsyncMock(return_value=0.50)
    clob.place_limit_order = AsyncMock(return_value={"orderID": "dry-1"})
    clob.get_order_status = AsyncMock(return_value={"status": "matched", "size_matched": "50"})
    clob.cancel_order = AsyncMock(return_value=True)

    manager = OrderManager(
        clob=clob,
        mode="dry_run",
        redis=fake_redis,
        orderbook_cache={"market-integration-001": {"yes_volume_24h": 10_000.0, "mid_price": 0.50}},
        chunk_delay_s=0.0,
        max_chunk_usd=100.0,
        max_gas_pct=0.005,
        max_slippage_pct=settings.risk_max_slippage_pct,
    )

    execution_sub = fake_redis.pubsub()
    await execution_sub.subscribe("execution_results")

    task3 = asyncio.create_task(
        run_agent3_consumer(fake_redis, portfolio, llm, settings, stop_event_3)
    )
    task4 = asyncio.create_task(
        run_agent4_consumer(fake_redis, manager, "dry_run", stop_event_4)
    )
    signal = _make_signal(score=0.92, justificacion="estructura de mercado estable")

    try:
        await asyncio.sleep(0.05)  # let consumers subscribe before publishing
        publisher = SignalPublisher(fake_redis)
        await publisher.publish(signal)

        raw_execution = await _next_message(execution_sub, timeout_s=3.0)
        report = ExecutionReport.from_json(raw_execution)
        assert report.signal_id == signal.signal_id
        assert report.modo == "dry_run"
        assert len(report.orders) >= 1
        assert report.orders[0].status in ("dry_run", "filled")
    finally:
        stop_event_3.set()
        stop_event_4.set()
        await fake_redis.publish("pending_signals", signal.to_json())
        approved_dummy = RiskDecision.approved(
            signal_id="dummy-stop",
            position_size_usd=10.0,
            precio_entrada=0.5,
            kelly_fraction=0.05,
            gas_estimado_usd=0.001,
            slippage_estimado_pct=0.01,
        )
        await fake_redis.publish("approved_signals", approved_dummy.to_json())
        await asyncio.wait_for(task3, timeout=2.0)
        await asyncio.wait_for(task4, timeout=2.0)
        await execution_sub.unsubscribe("execution_results")
        await execution_sub.aclose()
