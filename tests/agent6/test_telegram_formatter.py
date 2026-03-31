"""
Tests for Agent 6 — telegram/formatter.py

All tests run without real Anthropic API calls.
LLM path is tested via mock; template fallback is tested directly.
"""
from __future__ import annotations

from unittest.mock import MagicMock, patch

import pytest

from agents.agent6_monitoring.telegram.formatter import AlertFormatter


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def make_formatter(max_calls: int = 30, api_key: str = "test-key") -> AlertFormatter:
    return AlertFormatter(api_key=api_key, max_calls_per_hour=max_calls)


def _mock_llm_response(text: str) -> MagicMock:
    content_block = MagicMock()
    content_block.text = text
    response = MagicMock()
    response.content = [content_block]
    return response


# ---------------------------------------------------------------------------
# test_formato_trade_ejecutado
# ---------------------------------------------------------------------------

def test_formato_trade_ejecutado_via_template():
    """Template fallback produces a valid trade message."""
    formatter = make_formatter(api_key="")  # no API key → always template

    data = {
        "emoji": "🔵",
        "mercado": "¿Ganará Trump las elecciones?",
        "direccion": "YES",
        "size": 45.20,
        "precio": 0.67,
        "gas": 0.02,
        "slippage": 0.003,
        "modo": "dry_run",
    }
    result = formatter.format_alert("trade_dry_run", data)

    assert "🔵" in result
    assert "45.20" in result
    assert "0.670" in result


def test_formato_trade_ejecutado_via_llm():
    """LLM path is called when within rate limit and API key present."""
    formatter = make_formatter()
    expected = "🔵 Trade simulado\nMercado: ¿Ganará Trump?\nYES $45.20 @ 0.67"

    with patch("anthropic.Anthropic") as mock_cls:
        mock_client = MagicMock()
        mock_cls.return_value = mock_client
        mock_client.messages.create.return_value = _mock_llm_response(expected)

        data = {
            "emoji": "🔵",
            "mercado": "¿Ganará Trump las elecciones?",
            "direccion": "YES",
            "size": 45.20,
            "precio": 0.67,
        }
        result = formatter.format_alert("trade_dry_run", data)

    assert result == expected
    assert formatter.stats["llm_calls"] == 1


# ---------------------------------------------------------------------------
# test_formato_alerta_drawdown
# ---------------------------------------------------------------------------

def test_formato_alerta_drawdown_medio_template():
    """Drawdown medio template includes percentage and capital."""
    formatter = make_formatter(api_key="")

    data = {
        "emoji": "🟡",
        "dd_pct": 9.5,
        "capital": 910.0,
        "umbral": 8.0,
    }
    result = formatter.format_alert("drawdown_medio", data)

    assert "🟡" in result
    assert "9.5" in result
    assert "910" in result


def test_formato_alerta_drawdown_critico_template():
    """Drawdown crítico template includes CRÍTICA wording."""
    formatter = make_formatter(api_key="")

    data = {
        "emoji": "🔴",
        "dd_pct": 16.2,
        "capital": 840.0,
        "umbral": 15.0,
    }
    result = formatter.format_alert("drawdown_critico", data)

    assert "🔴" in result
    assert "16.2" in result
    assert "840" in result


# ---------------------------------------------------------------------------
# test_fallback_sin_llm_cuando_limite
# ---------------------------------------------------------------------------

def test_fallback_sin_llm_cuando_limite():
    """When rate limit is exhausted, template fallback is used."""
    formatter = make_formatter(max_calls=2)

    # Exhaust limit by injecting timestamps directly
    import time
    formatter._call_timestamps.extend([time.time(), time.time()])

    assert not formatter._within_rate_limit()

    data = {
        "emoji": "🟢",
        "mercado": "Mercado test",
        "direccion": "YES",
        "size": 10.0,
        "precio": 0.5,
        "gas": 0.01,
    }
    result = formatter.format_alert("trade_live", data)

    # Should have used template, not LLM
    assert "🟢" in result
    assert formatter.stats["template_calls"] == 1
    assert formatter.stats["llm_calls"] == 0


def test_fallback_sin_llm_sin_api_key():
    """Without API key, always uses template."""
    formatter = make_formatter(api_key="")

    data = {"emoji": "💀", "agente": "agent1_ingestion", "puerto": 8001}
    result = formatter.format_alert("agente_caido", data)

    assert "💀" in result
    assert formatter.stats["template_calls"] == 1
    assert formatter.stats["llm_calls"] == 0


# ---------------------------------------------------------------------------
# test_mensaje_arranque_sistema
# ---------------------------------------------------------------------------

def test_mensaje_arranque_sistema_template():
    """Arranque template includes the state of agents."""
    formatter = make_formatter(api_key="")

    estado = "agent1: ✅ | agent2: ❌"
    data = {"emoji": "🚀", "estado_agentes": estado}
    result = formatter.format_alert("arranque", data)

    assert "🚀" in result
    assert "agent1" in result


def test_default_template_para_tipo_desconocido():
    """Unknown alert type falls back to default template without crash."""
    formatter = make_formatter(api_key="")

    data = {"emoji": "⚠️", "tipo": "evento_raro", "detalle": "algo pasó"}
    result = formatter.format_alert("evento_desconocido", data)

    assert "⚠️" in result


def test_formato_degradacion_silenciosa_template():
    formatter = make_formatter(api_key="")
    result = formatter.format_alert(
        "degradacion_silenciosa",
        {
            "emoji": "🟠",
            "agente": "agent1_ingestion",
            "stream": "polymarket",
            "stale_s": 420,
            "threshold_s": 180,
        },
    )
    assert "agent1_ingestion" in result
    assert "polymarket" in result


def test_stats_acumulan_correctamente():
    """Stats counters track llm vs template calls accurately."""
    formatter = make_formatter(api_key="")

    for _ in range(3):
        formatter.format_alert("trade_dry_run", {
            "emoji": "🔵", "mercado": "X", "direccion": "YES",
            "size": 10.0, "precio": 0.5,
        })

    assert formatter.stats["template_calls"] == 3
    assert formatter.stats["llm_calls"] == 0
    assert formatter.stats["calls_this_hour"] == 0
