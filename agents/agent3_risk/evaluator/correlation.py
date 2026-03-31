"""
Topic-based correlation for Polymarket binary markets.

Since we don't have enough price history for statistical correlation,
we use keyword-overlap (Jaccard similarity) on market question text.

"Correlation" in Polymarket means: two markets about the same
underlying real-world event or entity, e.g.:
  - "Will Netanyahu resign by March 31?" and
    "Will Netanyahu be removed from office in Q1?"
  → same person + same timeframe → correlated

Jaccard >= 0.7 threshold → treat as correlated.
"""
from __future__ import annotations

import re

# Common English/Spanish stopwords to filter out before comparison
_STOPWORDS: frozenset[str] = frozenset({
    # English
    "the", "a", "an", "will", "by", "in", "on", "at", "to", "for",
    "of", "or", "and", "be", "is", "are", "was", "were", "it", "its",
    "this", "that", "from", "with", "not", "no", "yes", "than",
    "have", "has", "do", "does", "did", "can", "could", "would",
    "should", "may", "might", "win", "lose", "reach", "hit", "end",
    "march", "april", "may", "june", "july", "2025", "2026",
    # Spanish
    "el", "la", "los", "las", "un", "una", "de", "del", "en", "por",
    "para", "con", "sin", "al", "se", "su", "que", "es", "son",
})

_MIN_TOKEN_LEN = 3


def _extraer_keywords(question: str) -> frozenset[str]:
    """
    Tokenize a market question into a set of meaningful keywords.

    Steps: lowercase → split on non-alpha → filter stopwords → min length.
    """
    tokens = re.split(r"[^a-zA-Z]+", question.lower())
    return frozenset(
        t for t in tokens
        if len(t) >= _MIN_TOKEN_LEN and t not in _STOPWORDS
    )


def calcular_similitud_tematica(question_a: str, question_b: str) -> float:
    """
    Jaccard similarity between the keyword sets of two market questions.

    Returns a float in [0.0, 1.0].
    Returns 0.0 if either question yields an empty keyword set.
    """
    kw_a = _extraer_keywords(question_a)
    kw_b = _extraer_keywords(question_b)

    if not kw_a or not kw_b:
        return 0.0

    intersection = len(kw_a & kw_b)
    union        = len(kw_a | kw_b)

    if union == 0:
        return 0.0

    return round(intersection / union, 4)


def mercados_correlacionados(
    question: str,
    posiciones_abiertas: list[dict],
    umbral: float = 0.7,
) -> list[tuple[str, float]]:
    """
    Return a list of (market_question, similarity) for open positions
    that are correlated with the given question above the threshold.

    Used by the correlation hard rule and for LLM context enrichment.
    """
    correlacionados = []
    for pos in posiciones_abiertas:
        pregunta_pos = pos.get("market_question", "")
        sim = calcular_similitud_tematica(question, pregunta_pos)
        if sim >= umbral:
            correlacionados.append((pregunta_pos, sim))
    return correlacionados
