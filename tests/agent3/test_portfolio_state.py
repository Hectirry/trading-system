"""
Tests for Agent 3 PortfolioState — uses fakeredis to avoid real Redis dependency.

Install: pip install fakeredis  (already in requirements if agent1 tests use it)
"""
from __future__ import annotations

import json

import pytest
import pytest_asyncio

try:
    import fakeredis.aioredis as fakeredis_async
    _HAS_FAKEREDIS = True
except ImportError:
    _HAS_FAKEREDIS = False

from agents.agent3_risk.portfolio.state import (
    K_CAPITAL_DISPONIBLE,
    K_CAPITAL_TOTAL,
    K_DRAWDOWN,
    K_MODO_CONSERVADOR,
    K_POSICIONES,
    PortfolioState,
)

pytestmark = pytest.mark.skipif(
    not _HAS_FAKEREDIS, reason="fakeredis not installed"
)


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------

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


# ---------------------------------------------------------------------------
# test_estado_inicial_desde_env
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_estado_inicial_desde_env(portfolio):
    state = await portfolio.get_portfolio_state()
    assert state["capital_total"] == 1000.0
    assert state["capital_disponible"] == 1000.0
    assert state["posiciones_abiertas"] == []
    assert state["drawdown_actual"] == 0.0
    assert state["modo_conservador"] is False


@pytest.mark.asyncio
async def test_initialize_no_sobreescribe_estado_existente(fake_redis):
    """If state already exists in Redis, initialize() should not reset it."""
    await fake_redis.set(K_CAPITAL_TOTAL, 800.0)
    ps = PortfolioState(fake_redis, capital_inicial=1000.0)
    await ps.initialize()  # should detect existing key and skip
    state = await ps.get_portfolio_state()
    assert state["capital_total"] == 800.0


# ---------------------------------------------------------------------------
# test_update_position_opened
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_update_position_opened(portfolio):
    await portfolio.update_position_opened(
        signal_id="sig-001",
        size_usd=50.0,
        market_id="market-abc",
        market_question="Will BTC hit 100k?",
        direction="YES",
        tipo="arbitrage",
        precio_entrada=0.60,
    )
    state = await portfolio.get_portfolio_state()
    assert len(state["posiciones_abiertas"]) == 1
    pos = state["posiciones_abiertas"][0]
    assert pos["signal_id"] == "sig-001"
    assert pos["size_usd"] == 50.0
    # Capital should be deducted
    assert state["capital_disponible"] == 950.0


# ---------------------------------------------------------------------------
# test_update_position_closed_con_ganancia
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_update_position_closed_con_ganancia(portfolio):
    # Open a position first
    await portfolio.update_position_opened(
        signal_id="sig-002",
        size_usd=50.0,
        market_id="market-xyz",
        market_question="Will ETH hit 10k?",
        direction="YES",
        tipo="cvd_flow",
        precio_entrada=0.50,
    )
    # Close with +$20 profit
    await portfolio.update_position_closed(signal_id="sig-002", pnl_usd=20.0)

    state = await portfolio.get_portfolio_state()
    # Position should be removed
    assert state["posiciones_abiertas"] == []
    # capital_total = 1000 + 20 = 1020
    assert state["capital_total"] == pytest.approx(1020.0)
    # capital_disponible = (1000 - 50) + 50 + 20 = 1020
    assert state["capital_disponible"] == pytest.approx(1020.0)
    # No drawdown on gain
    assert state["drawdown_actual"] == 0.0


# ---------------------------------------------------------------------------
# test_update_position_closed_con_perdida
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_update_position_closed_con_perdida(portfolio):
    await portfolio.update_position_opened(
        signal_id="sig-003",
        size_usd=50.0,
        market_id="market-loss",
        market_question="Will gold hit 3000?",
        direction="NO",
        tipo="copy_trading",
        precio_entrada=0.40,
    )
    # Close with -$30 loss
    await portfolio.update_position_closed(signal_id="sig-003", pnl_usd=-30.0)

    state = await portfolio.get_portfolio_state()
    assert state["posiciones_abiertas"] == []
    # capital_total = 1000 - 30 = 970
    assert state["capital_total"] == pytest.approx(970.0)
    # drawdown = (1000 - 970) / 1000 = 0.03
    assert state["drawdown_actual"] == pytest.approx(0.03, rel=1e-3)


# ---------------------------------------------------------------------------
# test_drawdown_calculado_correctamente
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_drawdown_calculado_correctamente(portfolio):
    # Open and close with a 10% loss
    await portfolio.update_position_opened(
        signal_id="sig-004",
        size_usd=100.0,
        market_id="m1",
        market_question="Test market",
        direction="YES",
        tipo="arbitrage",
        precio_entrada=0.50,
    )
    await portfolio.update_position_closed(signal_id="sig-004", pnl_usd=-100.0)

    state = await portfolio.get_portfolio_state()
    # capital dropped from 1000 to 900 → drawdown = 10%
    assert state["drawdown_actual"] == pytest.approx(0.10, rel=1e-3)


# ---------------------------------------------------------------------------
# test_modo_conservador_activa_sobre_15pct
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_modo_conservador_activa_sobre_15pct(portfolio):
    # Loss > 15% should auto-activate conservative mode
    await portfolio.update_position_opened(
        signal_id="sig-005",
        size_usd=200.0,
        market_id="m2",
        market_question="Big loss market",
        direction="YES",
        tipo="arbitrage",
        precio_entrada=0.50,
    )
    # -$160 → capital = 840 → drawdown = 16% > 15%
    await portfolio.update_position_closed(signal_id="sig-005", pnl_usd=-160.0)

    state = await portfolio.get_portfolio_state()
    assert state["drawdown_actual"] >= 0.15
    assert state["modo_conservador"] is True


@pytest.mark.asyncio
async def test_modo_conservador_no_se_resetea_automaticamente(portfolio):
    """Conservative mode must be reset manually, never automatically."""
    # Trigger conservative mode
    await portfolio.update_position_opened(
        signal_id="sig-006", size_usd=200.0, market_id="m3",
        market_question="q", direction="YES", tipo="arbitrage", precio_entrada=0.5,
    )
    await portfolio.update_position_closed(signal_id="sig-006", pnl_usd=-160.0)

    # Open + close with profit — mode should NOT auto-reset
    await portfolio.update_position_opened(
        signal_id="sig-007", size_usd=10.0, market_id="m4",
        market_question="q2", direction="YES", tipo="arbitrage", precio_entrada=0.5,
    )
    await portfolio.update_position_closed(signal_id="sig-007", pnl_usd=500.0)

    state = await portfolio.get_portfolio_state()
    # Even with recovery, mode_conservador stays True until manual reset
    assert state["modo_conservador"] is True


@pytest.mark.asyncio
async def test_resetear_modo_conservador_funciona(portfolio):
    await portfolio.activar_modo_conservador()
    await portfolio.resetear_modo_conservador()
    state = await portfolio.get_portfolio_state()
    assert state["modo_conservador"] is False
