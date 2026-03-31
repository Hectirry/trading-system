"""Tests for arbitrage z-score and half-life calculations."""
from __future__ import annotations

from collections import deque

import pytest

from agents.agent2_signals.arbitrage.zscore import (
    calcular_halflife,
    calcular_score_from_zscore,
    calcular_zscore,
)


def test_zscore_con_historia_vacia_retorna_0():
    assert calcular_zscore(deque(), 0.1) == 0.0


def test_zscore_con_un_dato_retorna_0():
    h = deque([0.05])
    assert calcular_zscore(h, 0.1) == 0.0


def test_zscore_calculo_correcto_con_historia():
    # history: 10 values all = 0.0 → mean=0, std≈0.0 — would be 0
    # Use a real distribution: values 0..9
    h = deque(float(i) for i in range(10))
    # mean=4.5, std≈3.028
    z = calcular_zscore(h, 10.0)  # 10 is (10-4.5)/std ≈ 1.82
    assert z > 1.5


def test_zscore_negativo_cuando_spread_bajo_media():
    h = deque([0.10] * 10)
    # Inject some variance
    h.append(0.20)
    z = calcular_zscore(h, 0.01)  # well below mean
    assert z < 0


def test_zscore_std_cero_retorna_0():
    h = deque([0.05] * 20)
    z = calcular_zscore(h, 0.05)
    assert z == 0.0


def test_halflife_calculo_ou_process():
    """A mean-reverting series (alternating signs) should yield finite half-life."""
    # y_t = (-0.7)^t → Δy = (-1.7) * y_{t-1}, so λ = -1.7 < 0 → finite HL
    values = [(-0.7) ** i for i in range(50)]
    h = deque(values)
    hl = calcular_halflife(h)
    assert hl != float("inf")
    assert hl > 0


def test_halflife_con_pocos_datos_retorna_inf():
    h = deque([0.1, 0.2, 0.15])
    assert calcular_halflife(h) == float("inf")


def test_halflife_sin_reversion_retorna_inf():
    # Random walk (no mean reversion): just increasing values
    h = deque(float(i) * 0.01 for i in range(50))
    hl = calcular_halflife(h)
    assert hl == float("inf")


def test_score_from_zscore_minimo_con_z_bajo():
    assert calcular_score_from_zscore(1.5) == 0.70


def test_score_from_zscore_sube_con_z_alto():
    s2 = calcular_score_from_zscore(2.0)
    s3 = calcular_score_from_zscore(3.0)
    assert s3 > s2


def test_score_from_zscore_capped_at_max():
    assert calcular_score_from_zscore(100.0) == 0.95
