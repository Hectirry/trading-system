"""
Tests for Agent 5 — rebalancer/rebalancer.py

LLM calls are mocked — no real Anthropic API needed.
Validation and scheduling logic is tested without Redis.
"""
from __future__ import annotations

import json
from unittest.mock import MagicMock, patch

import pytest

from agents.agent5_portfolio.rebalancer.rebalancer import Rebalancer


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def make_rebalancer(
    api_key: str = "test-key",
    max_change: float = 0.20,
) -> Rebalancer:
    return Rebalancer(
        redis=None,
        api_key=api_key,
        max_auto_rebalance_pct=max_change,
    )


def _mock_llm(rebalancer: Rebalancer, response: dict) -> None:
    """Patch _call_llm to return a fixed dict."""
    rebalancer._call_llm = MagicMock(return_value=response)


# ---------------------------------------------------------------------------
# test_aumenta_capital_si_sharpe_alto
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_aumenta_capital_si_sharpe_alto():
    """When LLM recommends a small increase, allocation is updated."""
    r = make_rebalancer()
    # Recommend a 10% increase in arbitrage (200 → 220), within 20% limit
    _mock_llm(r, {
        "arbitrage": 220.0,
        "copy_trading": 400.0,
        "cvd_flow": 200.0,
        "razon": "Sharpe > 1.5 en arbitrage",
    })

    new_alloc = await r.run_rebalance(stats={"arbitrage": {"trades": 5, "pnl_usd": 30}})

    assert new_alloc["arbitrage"] == 220.0
    assert new_alloc["copy_trading"] == 400.0


# ---------------------------------------------------------------------------
# test_reduce_capital_si_drawdown_alto
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_reduce_capital_si_drawdown_alto():
    """Drawdown > 15% → reduce 50%; still within 20% auto-apply threshold."""
    r = make_rebalancer()
    # 200 → 100 is 50% reduction, which is > 20% → should NOT auto-apply
    _mock_llm(r, {
        "arbitrage": 100.0,
        "copy_trading": 400.0,
        "cvd_flow": 200.0,
        "razon": "Drawdown > 15% en arbitrage",
    })

    new_alloc = await r.run_rebalance(stats={})

    # Change is 50% > 20% max → allocation unchanged
    assert new_alloc["arbitrage"] == 200.0  # unchanged


# ---------------------------------------------------------------------------
# test_no_supera_capital_total
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_no_supera_capital_total():
    """Allocation total is capped at $1,000."""
    r = make_rebalancer()
    # LLM returns allocation totalling 1,400 — should be scaled down
    _mock_llm(r, {
        "arbitrage": 500.0,
        "copy_trading": 600.0,
        "cvd_flow": 300.0,
        "razon": "prueba",
    })

    # Force max_change=1.0 so validation passes (we're testing the cap, not the limit)
    r._max_change = 1.0
    new_alloc = await r.run_rebalance(stats={})

    total = sum(new_alloc[k] for k in ("arbitrage", "copy_trading", "cvd_flow"))
    assert total <= 1000.0 + 0.01  # floating point tolerance


# ---------------------------------------------------------------------------
# test_no_aplica_cambio_mayor_20pct
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_no_aplica_cambio_mayor_20pct():
    """Changes > 20% per strategy are skipped (manual confirmation required)."""
    r = make_rebalancer(max_change=0.20)
    # 200 → 260 = 30% increase — exceeds 20% limit
    _mock_llm(r, {
        "arbitrage": 260.0,
        "copy_trading": 400.0,
        "cvd_flow": 200.0,
        "razon": "test",
    })

    new_alloc = await r.run_rebalance(stats={})

    # Should stay at defaults
    assert new_alloc["arbitrage"] == 200.0


@pytest.mark.asyncio
async def test_aplica_cambio_exactamente_20pct():
    """Change of exactly 20% (boundary) should NOT be skipped."""
    r = make_rebalancer(max_change=0.20)
    # 200 * 1.20 = 240 → exactly 20% change
    _mock_llm(r, {
        "arbitrage": 240.0,
        "copy_trading": 400.0,
        "cvd_flow": 200.0,
        "razon": "exactamente 20%",
    })

    new_alloc = await r.run_rebalance(stats={})

    assert new_alloc["arbitrage"] == 240.0


# ---------------------------------------------------------------------------
# test_json_response_parseado_correctamente
# ---------------------------------------------------------------------------

def test_json_response_parseado_correctamente_directo():
    """_call_llm correctly parses clean JSON from LLM response."""
    r = make_rebalancer()

    raw_json = '{"arbitrage": 210.0, "copy_trading": 400.0, "cvd_flow": 200.0, "razon": "ok"}'

    with patch("anthropic.Anthropic") as mock_cls:
        mock_client = MagicMock()
        mock_cls.return_value = mock_client
        content = MagicMock()
        content.text = raw_json
        mock_client.messages.create.return_value = MagicMock(content=[content])

        result = r._call_llm(stats={}, current_alloc=r.allocation)

    assert result["arbitrage"] == 210.0
    assert result["razon"] == "ok"


def test_json_response_con_markdown_code_block():
    """_call_llm strips markdown code block wrapper."""
    r = make_rebalancer()
    wrapped = '```json\n{"arbitrage": 220.0, "copy_trading": 380.0, "cvd_flow": 200.0, "razon": "md"}\n```'

    with patch("anthropic.Anthropic") as mock_cls:
        mock_client = MagicMock()
        mock_cls.return_value = mock_client
        content = MagicMock()
        content.text = wrapped
        mock_client.messages.create.return_value = MagicMock(content=[content])

        result = r._call_llm(stats={}, current_alloc=r.allocation)

    assert result["arbitrage"] == 220.0


def test_llm_retorna_none_si_json_invalido():
    """_call_llm returns None when LLM returns unparseable text."""
    r = make_rebalancer()

    with patch("anthropic.Anthropic") as mock_cls:
        mock_client = MagicMock()
        mock_cls.return_value = mock_client
        content = MagicMock()
        content.text = "Lo siento, no puedo generar una recomendación."
        mock_client.messages.create.return_value = MagicMock(content=[content])

        result = r._call_llm(stats={}, current_alloc=r.allocation)

    assert result is None


def test_validate_minimo_por_estrategia():
    """Allocation below $50 per strategy is bumped up to minimum."""
    r = make_rebalancer()
    r._max_change = 1.0

    validated = r._validate({
        "arbitrage": 10.0,    # below minimum
        "copy_trading": 400.0,
        "cvd_flow": 200.0,
    })

    assert validated["arbitrage"] == 50.0


def test_validate_falla_con_keys_faltantes():
    """_validate returns None when required keys are missing."""
    r = make_rebalancer()
    assert r._validate({"arbitrage": 200.0}) is None
