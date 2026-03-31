"""
Tests for Agent 3 position sizer — Half-Kelly for binary markets.

Pure Python, no Redis, no network.
"""
from __future__ import annotations

import pytest

from agents.agent3_risk.evaluator.position_sizer import (
    calcular_kelly_binario,
    calcular_position_size,
)


# ---------------------------------------------------------------------------
# calcular_kelly_binario
# ---------------------------------------------------------------------------

def test_kelly_binario_calculo_correcto():
    """
    Manual verification of the Kelly formula.

    p=0.80, price=0.50
    f = (0.80*(1-0.50) - 0.20*0.50) / (1-0.50)
      = (0.40 - 0.10) / 0.50
      = 0.60
    half-Kelly = 0.30
    """
    result = calcular_kelly_binario(prob_estimada=0.80, precio_actual=0.50)
    assert abs(result - 0.30) < 1e-4


def test_half_kelly_aplicado():
    """Full Kelly would be 0.60 — half-Kelly must be 0.30."""
    full_kelly_fraction = 0.60
    half = calcular_kelly_binario(prob_estimada=0.80, precio_actual=0.50)
    assert abs(half - full_kelly_fraction * 0.5) < 1e-4


def test_kelly_negativo_retorna_cero():
    """If p < precio (negative EV), Kelly should be 0."""
    # p=0.30, price=0.70 → negative EV
    result = calcular_kelly_binario(prob_estimada=0.30, precio_actual=0.70)
    assert result == 0.0


def test_kelly_precio_extremo_cero_retorna_cero():
    result = calcular_kelly_binario(prob_estimada=0.80, precio_actual=0.0)
    assert result == 0.0


def test_kelly_precio_extremo_uno_retorna_cero():
    result = calcular_kelly_binario(prob_estimada=0.80, precio_actual=1.0)
    assert result == 0.0


def test_kelly_prob_igual_precio_retorna_cero():
    """If p == price, EV = 0, Kelly = 0."""
    result = calcular_kelly_binario(prob_estimada=0.50, precio_actual=0.50)
    assert result == 0.0


def test_kelly_alta_probabilidad_precio_bajo():
    """Strong edge: p=0.90, price=0.30 → large fraction."""
    result = calcular_kelly_binario(prob_estimada=0.90, precio_actual=0.30)
    assert result > 0.0
    assert result <= 0.5  # capped at half-Kelly ≤ 0.5


# ---------------------------------------------------------------------------
# calcular_position_size
# ---------------------------------------------------------------------------

def test_nunca_supera_10pct_capital():
    """Even with a large Kelly fraction, size must not exceed 10% of capital."""
    size = calcular_position_size(
        kelly_fraction=0.50,  # 50% — way above cap
        capital_disponible=1000.0,
        max_posicion_pct=0.10,
        min_posicion_usd=5.0,
        max_posicion_usd=100.0,
    )
    assert size <= 100.0  # 10% of 1000


def test_limite_maximo_100_usd():
    """Position never exceeds max_posicion_usd even if capital allows."""
    size = calcular_position_size(
        kelly_fraction=0.10,
        capital_disponible=5000.0,
        max_posicion_pct=0.10,
        min_posicion_usd=5.0,
        max_posicion_usd=100.0,
    )
    assert size <= 100.0


def test_limite_minimo_5_usd():
    """If raw size < min_posicion_usd, returns 0.0 (not worth the gas)."""
    size = calcular_position_size(
        kelly_fraction=0.001,
        capital_disponible=100.0,  # 0.001 * 100 = 0.10 < 5
        max_posicion_pct=0.10,
        min_posicion_usd=5.0,
        max_posicion_usd=100.0,
    )
    assert size == 0.0


def test_kelly_cero_retorna_cero():
    size = calcular_position_size(
        kelly_fraction=0.0,
        capital_disponible=1000.0,
    )
    assert size == 0.0


def test_capital_cero_retorna_cero():
    size = calcular_position_size(
        kelly_fraction=0.10,
        capital_disponible=0.0,
    )
    assert size == 0.0


def test_tamaño_normal_calculado_correctamente():
    """
    kelly=0.05, capital=500 → raw=25 → within [5, 100] and ≤ 10% of 500=50
    → size = 25.0
    """
    size = calcular_position_size(
        kelly_fraction=0.05,
        capital_disponible=500.0,
        max_posicion_pct=0.10,
        min_posicion_usd=5.0,
        max_posicion_usd=100.0,
    )
    assert size == 25.0


def test_tamaño_respeta_pct_maximo():
    """
    kelly=0.30, capital=200 → capped by 10% → fraction=0.10 → size=20
    """
    size = calcular_position_size(
        kelly_fraction=0.30,
        capital_disponible=200.0,
        max_posicion_pct=0.10,
        min_posicion_usd=5.0,
        max_posicion_usd=100.0,
    )
    assert size == 20.0
