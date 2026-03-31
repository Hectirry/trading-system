"""
Position sizing — Half-Kelly for binary prediction markets.

Formula (Kelly for binary outcome):
    b = (1 - price) / price          # net odds per unit staked
    f = (p * b - (1 - p)) / b
      = (p * (1 - price) - (1 - p) * price) / (1 - price)

where:
    p     = signal score (estimated win probability)
    price = precio_entrada (CLOB mid-price of YES/NO contract)

Half-Kelly is applied unconditionally: f_final = f * 0.5
This halves the theoretical optimal bet to reduce volatility.
"""
from __future__ import annotations


def calcular_kelly_binario(
    prob_estimada: float,
    precio_actual: float,
) -> float:
    """
    Compute the half-Kelly fraction for a binary market.

    Args:
        prob_estimada: Estimated win probability (= signal score), 0–1.
        precio_actual: Current contract price (bid/ask midpoint), (0,1).

    Returns:
        Kelly fraction in [0, 1]. Returns 0.0 for negative-EV or edge cases.
    """
    p = prob_estimada
    price = precio_actual

    # Guard against degenerate prices
    if price <= 0 or price >= 1:
        return 0.0

    numerator   = p * (1 - price) - (1 - p) * price
    denominator = 1 - price

    if denominator <= 0:
        return 0.0

    f_full = numerator / denominator

    # Negative Kelly → no edge, don't bet
    if f_full <= 0:
        return 0.0

    # Cap at 1.0 before halving (shouldn't exceed 1 but guard it)
    f_full = min(f_full, 1.0)

    return round(f_full * 0.5, 6)   # half-Kelly


def calcular_position_size(
    kelly_fraction: float,
    capital_disponible: float,
    max_posicion_pct: float = 0.10,
    min_posicion_usd: float = 5.0,
    max_posicion_usd: float = 100.0,
) -> float:
    """
    Convert a Kelly fraction into a dollar position size with hard limits.

    Limits applied in order:
    1. kelly_fraction capped at max_posicion_pct (never > 10% of capital)
    2. size = min(fraction, max_posicion_pct) * capital_disponible
    3. size capped at max_posicion_usd ($100 hard cap — don't move price)
    4. If size < min_posicion_usd → return 0.0 (gas not worth it)

    Returns:
        Position size in USD, or 0.0 if not viable.
    """
    if kelly_fraction <= 0 or capital_disponible <= 0:
        return 0.0

    # Cap fraction at max_posicion_pct
    fraction = min(kelly_fraction, max_posicion_pct)

    size = fraction * capital_disponible

    # Hard cap at max_posicion_usd
    size = min(size, max_posicion_usd)

    # Floor at min_posicion_usd
    if size < min_posicion_usd:
        return 0.0

    return round(size, 2)


def estimar_gas_usd(
    position_size_usd: float,
    gas_estimado_gwei: float = 50.0,
    matic_price_usd: float = 0.50,
    gas_units: int = 100_000,
) -> float:
    """
    Estimate Polygon transaction gas cost in USD.

    gas_cost = (gas_units * gwei / 1e9) MATIC * matic_price
    """
    gas_matic = gas_units * gas_estimado_gwei / 1e9
    return round(gas_matic * matic_price_usd, 6)


def estimar_slippage_pct(market_data: dict) -> float:
    """
    Estimate slippage as spread / mid_price.

    Returns 0.0 if market data is unavailable.
    """
    if not market_data:
        return 0.0
    spread = float(market_data.get("spread", 0.0))
    mid    = float(market_data.get("mid_price", 0.5))
    if mid <= 0:
        return 0.0
    return round(spread / mid, 6)
