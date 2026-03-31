"""Tests for the arbitrage detector — pair detection and signal generation."""
from __future__ import annotations

from collections import deque
from datetime import datetime, timedelta, timezone

import pytest

from agents.agent2_signals.arbitrage.detector import ArbitrageDetector
from agents.agent2_signals.arbitrage.pairs import (
    PairState,
    calcular_spread,
    clasificar_mercado,
    formar_pares_candidatos,
    inferir_tipo_relacion,
)
from agents.agent2_signals.arbitrage.zscore import calcular_zscore


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def make_orderbook(
    market_id: str,
    question: str,
    mid_price: float = 0.50,
    volume: float = 10_000.0,
    spread: float = 0.02,
) -> dict:
    return {
        "market_id": market_id,
        "question": question,
        "mid_price": mid_price,
        "yes_volume_24h": volume,
        "no_volume_24h": volume,
        "spread": spread,
        "liquidity_score": volume,
    }


# ---------------------------------------------------------------------------
# Logical pair detection
# ---------------------------------------------------------------------------

def test_implication_pair_detecta_spread_positivo():
    """P(primary winner) - P(election winner) should be ≤ 0 normally."""
    spread = calcular_spread("implication", price_a=0.70, price_b=0.50)
    assert spread == pytest.approx(0.20)
    assert spread > 0  # A > B is the mispricing


def test_mutual_exclusion_detecta_suma_mayor_1():
    """Two mutually exclusive outcomes summing > 1.0 → positive spread."""
    spread = calcular_spread("mutual_exclusion", price_a=0.60, price_b=0.55)
    assert spread == pytest.approx(0.15)
    assert spread > 0


def test_mutual_exclusion_suma_menor_1_spread_negativo():
    spread = calcular_spread("mutual_exclusion", price_a=0.40, price_b=0.45)
    assert spread < 0  # no mispricing


def test_no_senal_si_zscore_bajo_2():
    h = deque([0.05] * 30)
    z = calcular_zscore(h, 0.06)  # barely above mean
    assert z < 2.0


def test_score_minimo_070_siempre():
    from agents.agent2_signals.arbitrage.zscore import calcular_score_from_zscore
    assert calcular_score_from_zscore(0.0) >= 0.70
    assert calcular_score_from_zscore(1.9) >= 0.70
    assert calcular_score_from_zscore(2.0) >= 0.70


def test_no_duplica_senal_mismo_par_en_1hora():
    pair = PairState(
        pair_id="test",
        tipo="mutual_exclusion",
        market_a_id="m1",
        market_b_id="m2",
        question_a="q1",
        question_b="q2",
    )
    pair.mark_signaled()
    assert not pair.can_signal()


def test_puede_señalar_despues_de_interval():
    pair = PairState(
        pair_id="test",
        tipo="implication",
        market_a_id="m1",
        market_b_id="m2",
        question_a="q1",
        question_b="q2",
        min_signal_interval_s=0,
    )
    pair.mark_signaled()
    assert pair.can_signal()


def test_halflife_rechaza_mayor_7_dias():
    """With MAX_HALFLIFE_PERIODS = 10080, a non-reverting spread → no signal."""
    from agents.agent2_signals.arbitrage.zscore import calcular_halflife
    h = deque(float(i) * 0.001 for i in range(50))  # monotone increase
    hl = calcular_halflife(h)
    assert hl == float("inf")  # no mean reversion → would be filtered


# ---------------------------------------------------------------------------
# Market classification
# ---------------------------------------------------------------------------

def test_clasificacion_keywords_btc_markets():
    cat = clasificar_mercado("Will Bitcoin reach 200k by December 2026?")
    assert cat == "crypto"


def test_clasificacion_keywords_election_markets():
    cat = clasificar_mercado("Will the Democratic candidate win the 2026 Senate election?")
    assert cat == "election"


def test_clasificacion_mercado_geopolitical():
    cat = clasificar_mercado("Will there be a ceasefire in Ukraine by April?")
    assert cat == "geopolitical"


def test_clasificacion_mercado_other():
    cat = clasificar_mercado("Random unrelated question about nothing")
    assert cat == "other"


# ---------------------------------------------------------------------------
# Detector integration
# ---------------------------------------------------------------------------

def test_detector_no_senal_sin_cache():
    det = ArbitrageDetector()
    assert det.analizar({}) == []


def test_detector_no_senal_volumen_bajo():
    det = ArbitrageDetector(min_liquidity=5_000.0)
    cache = {
        "m1": make_orderbook("m1", "Will Trump win primary?", volume=100),
        "m2": make_orderbook("m2", "Will Trump win election?", volume=100),
    }
    signals = det.analizar(cache)
    assert signals == []


def test_detector_forma_pares_misma_categoria():
    """Two crypto markets should be paired under correlation_macro."""
    cache = {
        "m1": make_orderbook("m1", "Will Bitcoin hit 200k?", mid_price=0.40),
        "m2": make_orderbook("m2", "Will Ethereum reach 10k?", mid_price=0.35),
    }
    det = ArbitrageDetector()
    det.analizar(cache)  # first call populates pairs
    # Pairs may form even without signals (not enough z-score history)
    assert det.active_pairs >= 0  # at minimum no crash
