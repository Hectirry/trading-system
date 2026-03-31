"""
Statistical helpers for arbitrage spread analysis.

Z-score: how many standard deviations the current spread is from its mean.
Half-life: estimated mean-reversion speed via AR(1) / OU process approximation.
"""
from __future__ import annotations

import math
from collections import deque


def calcular_zscore(spread_history: deque[float], current_spread: float) -> float:
    """
    Z-score of current_spread vs the history in the deque.

    Returns 0.0 if history has fewer than 2 observations (not enough data).
    The current_spread is NOT added to the deque here — caller manages state.
    """
    n = len(spread_history)
    if n < 2:
        return 0.0

    values = list(spread_history)
    mean = sum(values) / n
    variance = sum((v - mean) ** 2 for v in values) / max(n - 1, 1)
    std = math.sqrt(variance) if variance > 0 else 0.0

    if std == 0.0:
        return 0.0

    return round((current_spread - mean) / std, 4)


def calcular_halflife(spread_history: deque[float]) -> float:
    """
    Estimate mean-reversion half-life in periods using OLS regression on
    the AR(1) model: Δy_t = λ * y_{t-1} + ε

    Half-life = -ln(2) / λ  (in units of the observation period)

    Returns float('inf') if spread does not mean-revert (λ >= 0).
    Returns float('inf') if fewer than 10 observations.

    With 60-second polling, 1 period ≈ 1 minute → divide by 1440 for days.
    With the Polymarket loop running every 60s, caller converts to days.
    """
    values = list(spread_history)
    n = len(values)
    if n < 10:
        return float("inf")

    # Δy and lagged y
    y_lag = values[:-1]
    dy = [values[i + 1] - values[i] for i in range(n - 1)]
    m = len(dy)

    # OLS: λ = Σ(y_lag * dy) / Σ(y_lag²)
    numerator = sum(y_lag[i] * dy[i] for i in range(m))
    denominator = sum(y ** 2 for y in y_lag)

    if denominator == 0:
        return float("inf")

    lam = numerator / denominator

    if lam >= 0:
        return float("inf")  # no mean reversion

    half_life = -math.log(2) / lam
    return round(half_life, 2)


def calcular_score_from_zscore(
    z: float,
    min_score: float = 0.70,
    max_score: float = 0.95,
) -> float:
    """
    Map z-score ≥ 2.0 to a signal score in [min_score, max_score].

    score = min_score + (z - 2.0) * 0.05
    Clamped to [min_score, max_score].
    """
    if z < 2.0:
        return min_score
    score = min_score + (z - 2.0) * 0.05
    return round(min(score, max_score), 4)
