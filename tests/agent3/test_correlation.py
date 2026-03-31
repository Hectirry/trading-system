"""
Tests for Agent 3 topic-based correlation.

Pure Python, no Redis, no network.
"""
from __future__ import annotations

import pytest

from agents.agent3_risk.evaluator.correlation import (
    calcular_similitud_tematica,
    mercados_correlacionados,
)


# ---------------------------------------------------------------------------
# calcular_similitud_tematica
# ---------------------------------------------------------------------------

def test_mismo_tema_detectado_como_correlacionado():
    """Two questions about Netanyahu resignation share high Jaccard similarity."""
    q1 = "Will Netanyahu resign by March 31?"
    q2 = "Will Netanyahu be removed from office by April?"
    sim = calcular_similitud_tematica(q1, q2)
    assert sim >= 0.20  # Both share "netanyahu"; Jaccard = 1/4 = 0.25


def test_temas_distintos_no_correlacionados():
    """BTC price and US election outcome share no meaningful keywords."""
    q1 = "Will Bitcoin reach 200k before 2027?"
    q2 = "Will the Democratic Party win the Senate in 2026?"
    sim = calcular_similitud_tematica(q1, q2)
    assert sim < 0.30


def test_preguntas_identicas_retornan_1():
    q = "Will Bitcoin hit 100k by December?"
    sim = calcular_similitud_tematica(q, q)
    assert sim == 1.0


def test_preguntas_sin_keywords_retornan_0():
    """Questions made entirely of stopwords → empty sets → 0."""
    # All words are stopwords or < 3 chars
    sim = calcular_similitud_tematica("a is an", "the or and")
    assert sim == 0.0


def test_similitud_simetrica():
    q1 = "Will the Fed cut rates in Q2?"
    q2 = "Will Powell announce rate cuts before June?"
    sim_ab = calcular_similitud_tematica(q1, q2)
    sim_ba = calcular_similitud_tematica(q2, q1)
    assert sim_ab == sim_ba


# ---------------------------------------------------------------------------
# mercados_correlacionados
# ---------------------------------------------------------------------------

def test_mercados_correlacionados_encuentra_match():
    """A Netanyahu question should match another Netanyahu position."""
    posiciones = [
        {
            "market_id": "abc",
            "market_question": "Will Netanyahu resign before April?",
            "size_usd": 50.0,
        },
        {
            "market_id": "def",
            "market_question": "Will Bitcoin reach 200k in 2026?",
            "size_usd": 30.0,
        },
    ]
    resultado = mercados_correlacionados(
        "Will Netanyahu be removed from office by March?",
        posiciones,
        umbral=0.20,
    )
    market_questions = [r[0] for r in resultado]
    assert any("Netanyahu" in q for q in market_questions)


def test_mercados_correlacionados_sin_match():
    """Completely different topics → empty result."""
    posiciones = [
        {
            "market_id": "abc",
            "market_question": "Will the Lakers win the NBA championship?",
            "size_usd": 50.0,
        },
    ]
    resultado = mercados_correlacionados(
        "Will Bitcoin reach 200k in 2026?",
        posiciones,
        umbral=0.70,
    )
    assert resultado == []


def test_mercados_correlacionados_lista_vacia():
    resultado = mercados_correlacionados(
        "Will Bitcoin hit 100k?",
        [],
        umbral=0.70,
    )
    assert resultado == []


def test_mercados_correlacionados_umbral_alto_no_match():
    """With umbral=1.0, only identical questions match."""
    posiciones = [
        {
            "market_id": "abc",
            "market_question": "Will Bitcoin reach 100k?",
            "size_usd": 50.0,
        },
    ]
    resultado = mercados_correlacionados(
        "Will Bitcoin hit 100k by December?",
        posiciones,
        umbral=1.0,
    )
    assert resultado == []
