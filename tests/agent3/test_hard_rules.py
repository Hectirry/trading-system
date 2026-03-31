"""
Tests for Agent 3 hard blocking rules.

No Redis, no network, no LLM — pure Python unit tests.
"""
from __future__ import annotations

from datetime import datetime, timedelta, timezone

import pytest

from agents.agent3_risk.evaluator.hard_rules import (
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
from agents.agent3_risk.schemas.signals import SignalIn


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def make_signal(
    score: float = 0.80,
    precio_entrada: float = 0.50,
    market_id: str = "market-abc-123",
    market_question: str = "Will BTC hit 100k?",
    tipo: str = "arbitrage",
) -> SignalIn:
    return SignalIn(
        tipo=tipo,
        market_id=market_id,
        market_question=market_question,
        direccion="YES",
        score=score,
        precio_entrada=precio_entrada,
        precio_objetivo=0.9,
        justificacion="Test signal",
    )


def make_portfolio_state(
    capital_disponible: float = 500.0,
    capital_total: float = 1000.0,
    posiciones_abiertas: list | None = None,
    drawdown_actual: float = 0.0,
    modo_conservador: bool = False,
) -> dict:
    return {
        "capital_total": capital_total,
        "capital_disponible": capital_disponible,
        "posiciones_abiertas": posiciones_abiertas or [],
        "drawdown_actual": drawdown_actual,
        "modo_conservador": modo_conservador,
        "pnl_historico": [],
        "peak_capital": capital_total,
    }


# ---------------------------------------------------------------------------
# 1. Score mínimo
# ---------------------------------------------------------------------------

def test_score_minimo_rechaza_bajo_07():
    signal = make_signal(score=0.65)
    passed, motivo = check_score_minimo(signal, min_score=0.70)
    assert not passed
    assert "0.650" in motivo


def test_score_minimo_aprueba_sobre_07():
    signal = make_signal(score=0.75)
    passed, _ = check_score_minimo(signal, min_score=0.70)
    assert passed


def test_score_minimo_aprueba_exactamente_07():
    signal = make_signal(score=0.70)
    passed, _ = check_score_minimo(signal, min_score=0.70)
    assert passed


# ---------------------------------------------------------------------------
# 2. Liquidez
# ---------------------------------------------------------------------------

def test_liquidez_rechaza_bajo_5000():
    market_data = {"yes_volume_24h": 3000.0, "mid_price": 0.5, "spread": 0.01}
    passed, motivo = check_liquidez(market_data, min_liquidez_usd=5000.0)
    assert not passed
    assert "3,000" in motivo or "3000" in motivo


def test_liquidez_aprueba_sobre_5000():
    market_data = {"yes_volume_24h": 10000.0, "mid_price": 0.5, "spread": 0.01}
    passed, _ = check_liquidez(market_data, min_liquidez_usd=5000.0)
    assert passed


def test_liquidez_aprueba_sin_market_data():
    passed, _ = check_liquidez({})
    assert passed


# ---------------------------------------------------------------------------
# 3. Spread
# ---------------------------------------------------------------------------

def test_spread_rechaza_alto():
    # spread=0.10, mid=0.50 → spread_pct=20% > 5%
    market_data = {"spread": 0.10, "mid_price": 0.50}
    passed, motivo = check_spread(market_data, max_spread_pct=0.05)
    assert not passed
    assert "20.0%" in motivo or "20%" in motivo


def test_spread_aprueba_normal():
    # spread=0.01, mid=0.50 → spread_pct=2% < 5%
    market_data = {"spread": 0.01, "mid_price": 0.50}
    passed, _ = check_spread(market_data, max_spread_pct=0.05)
    assert passed


def test_spread_aprueba_sin_market_data():
    passed, _ = check_spread({})
    assert passed


# ---------------------------------------------------------------------------
# 4. Posición máxima
# ---------------------------------------------------------------------------

def test_posicion_maxima_rechaza_mercado_duplicado():
    signal = make_signal(market_id="market-xyz")
    state = make_portfolio_state(
        posiciones_abiertas=[
            {"market_id": "market-xyz", "size_usd": 50.0, "tipo": "arbitrage"}
        ]
    )
    passed, motivo = check_posicion_maxima(signal, 1000.0, state)
    assert not passed
    assert "market-xyz" in motivo


def test_posicion_maxima_rechaza_sin_capital():
    signal = make_signal()
    state = make_portfolio_state(capital_disponible=2.0)
    passed, motivo = check_posicion_maxima(
        signal, 1000.0, state, min_posicion_usd=5.0
    )
    assert not passed
    assert "2.00" in motivo


def test_posicion_maxima_aprueba_capital_suficiente():
    signal = make_signal(market_id="new-market")
    state = make_portfolio_state(capital_disponible=500.0)
    passed, _ = check_posicion_maxima(signal, 1000.0, state, min_posicion_usd=5.0)
    assert passed


# ---------------------------------------------------------------------------
# 5. Exposición por estrategia
# ---------------------------------------------------------------------------

def test_exposicion_estrategia_rechaza_sobre_20pct():
    signal = make_signal(tipo="arbitrage")
    # 200 USD in arbitrage already = 20% of 1000
    state = make_portfolio_state(
        capital_total=1000.0,
        posiciones_abiertas=[
            {"tipo": "arbitrage", "size_usd": 200.0, "market_id": "other"}
        ],
    )
    passed, motivo = check_exposicion_estrategia(
        signal, state, capital_total=1000.0, max_estrategia_pct=0.20
    )
    assert not passed
    assert "arbitrage" in motivo


def test_exposicion_estrategia_aprueba_bajo_20pct():
    signal = make_signal(tipo="arbitrage")
    state = make_portfolio_state(
        capital_total=1000.0,
        posiciones_abiertas=[
            {"tipo": "arbitrage", "size_usd": 100.0, "market_id": "other"}
        ],
    )
    passed, _ = check_exposicion_estrategia(
        signal, state, capital_total=1000.0, max_estrategia_pct=0.20
    )
    assert passed


# ---------------------------------------------------------------------------
# 7. Gas en Polygon
# ---------------------------------------------------------------------------

def test_gas_rechaza_sobre_05pct():
    # position_size=1.0 → gas_usd = 100000 * 50 / 1e9 * 0.50 = 0.0025
    # gas_pct = 0.0025 / 1.0 = 0.25% — wait, that's < 0.5%
    # Need smaller size: gas_usd = 0.0025, need size where 0.0025/size > 0.005
    # → size < 0.5 USD → use 0.4 USD (but min check is separate)
    # Let's use large gwei to force failure: gwei=200, gas_usd = 0.01, size=1.0 → 1% > 0.5%
    passed, motivo = check_gas_poligon(
        position_size_usd=1.0,
        gas_estimado_gwei=200.0,
        matic_price_usd=0.50,
        gas_units=100_000,
        max_gas_pct=0.005,
    )
    assert not passed
    assert "Gas" in motivo


def test_gas_aprueba_bajo_05pct():
    # position_size=100.0 → gas_usd=0.0025 → 0.0025% < 0.5%
    passed, _ = check_gas_poligon(
        position_size_usd=100.0,
        gas_estimado_gwei=50.0,
        matic_price_usd=0.50,
        gas_units=100_000,
        max_gas_pct=0.005,
    )
    assert passed


def test_gas_rechaza_tamano_cero():
    passed, motivo = check_gas_poligon(position_size_usd=0.0)
    assert not passed
    assert "cero" in motivo.lower() or "negativo" in motivo.lower()


# ---------------------------------------------------------------------------
# 9. Precio extremo
# ---------------------------------------------------------------------------

def test_precio_extremo_rechaza_bajo_003():
    signal = make_signal(precio_entrada=0.02)
    passed, motivo = check_precio_extremo(signal)
    assert not passed
    assert "0.020" in motivo or "0.02" in motivo


def test_precio_extremo_rechaza_sobre_097():
    signal = make_signal(precio_entrada=0.98)
    passed, motivo = check_precio_extremo(signal)
    assert not passed
    assert "0.980" in motivo or "0.98" in motivo


def test_precio_extremo_aprueba_normal():
    signal = make_signal(precio_entrada=0.50)
    passed, _ = check_precio_extremo(signal)
    assert passed


def test_precio_extremo_aprueba_en_limite_inferior():
    signal = make_signal(precio_entrada=0.03)
    passed, _ = check_precio_extremo(signal)
    assert passed


def test_precio_extremo_aprueba_en_limite_superior():
    signal = make_signal(precio_entrada=0.97)
    passed, _ = check_precio_extremo(signal)
    assert passed


# ---------------------------------------------------------------------------
# 10. Drawdown del sistema
# ---------------------------------------------------------------------------

def test_drawdown_bloquea_todo_sobre_15pct():
    state = make_portfolio_state(drawdown_actual=0.20, modo_conservador=True)
    passed, motivo = check_drawdown_sistema(state)
    assert not passed
    assert "conservador" in motivo.lower() or "drawdown" in motivo.lower()


def test_drawdown_aprueba_bajo_15pct():
    state = make_portfolio_state(drawdown_actual=0.10, modo_conservador=False)
    passed, _ = check_drawdown_sistema(state)
    assert passed


def test_drawdown_bloquea_exactamente_15pct():
    state = make_portfolio_state(drawdown_actual=0.15, modo_conservador=False)
    passed, motivo = check_drawdown_sistema(state)
    assert not passed
    assert "pausa" in motivo.lower() or "15%" in motivo


def test_drawdown_bloquea_modo_conservador_aunque_dd_bajo():
    # Even if drawdown is 0, if modo_conservador is True → block
    state = make_portfolio_state(drawdown_actual=0.0, modo_conservador=True)
    passed, _ = check_drawdown_sistema(state)
    assert not passed


# ---------------------------------------------------------------------------
# 8. Mercado cercano a resolución
# ---------------------------------------------------------------------------

def test_mercado_cercano_rechaza_menos_1hora():
    end = datetime.now(timezone.utc) + timedelta(minutes=30)
    market_data = {"end_date": end.isoformat()}
    passed, motivo = check_mercado_cercano_resolucion(market_data, min_horas=1.0)
    assert not passed
    assert "h" in motivo


def test_mercado_cercano_aprueba_mas_2horas():
    end = datetime.now(timezone.utc) + timedelta(hours=5)
    market_data = {"end_date": end.isoformat()}
    passed, _ = check_mercado_cercano_resolucion(market_data, min_horas=1.0)
    assert passed


def test_mercado_sin_fecha_aprueba():
    passed, _ = check_mercado_cercano_resolucion({})
    assert passed


def test_mercado_fecha_invalida_aprueba():
    passed, _ = check_mercado_cercano_resolucion({"end_date": "not-a-date"})
    assert passed
