"""
Polygon gas estimator for Agent 4.

Fetches current MATIC price from Redis (published by Agent 1 via gold_prices
or market_events). Falls back to a conservative $0.30/tx if unavailable.

Typical Polymarket CLOB transaction: ~150,000 gas units on Polygon.
"""
from __future__ import annotations

import json

import structlog

logger = structlog.get_logger(__name__)

# Polygon transaction constants
GAS_UNITS_POLYMARKET = 150_000          # estimated gas per CLOB order
GWEI_DEFAULT = 50.0                     # fallback gas price in gwei
MATIC_PRICE_FALLBACK = 0.30             # USD, conservative fallback
GAS_FLAT_FALLBACK_USD = 0.30            # flat fallback if MATIC price unknown

# Redis key where Agent 1 caches MATIC price (injected via gold/market stream)
_REDIS_MATIC_KEY = "price:matic:usd"


async def get_matic_price_usd(redis) -> float:
    """
    Read MATIC/USD price from Redis cache.
    Returns MATIC_PRICE_FALLBACK if not found or Redis error.
    """
    try:
        raw = await redis.get(_REDIS_MATIC_KEY)
        if raw is not None:
            price = float(raw)
            if 0.01 < price < 100.0:  # sanity check
                return price
    except Exception as exc:
        logger.warning("matic_price_redis_error", error=str(exc))
    logger.debug("matic_price_fallback_used", fallback=MATIC_PRICE_FALLBACK)
    return MATIC_PRICE_FALLBACK


async def estimate_gas_usd(
    position_size_usd: float,
    redis=None,
    gas_units: int = GAS_UNITS_POLYMARKET,
    gas_price_gwei: float = GWEI_DEFAULT,
    max_gas_pct: float = 0.005,
) -> tuple[float, bool]:
    """
    Estimate gas cost in USD for one Polymarket CLOB transaction.

    Returns:
        (gas_usd, is_acceptable)
        is_acceptable = True when gas_usd / position_size_usd <= max_gas_pct
    """
    if position_size_usd <= 0:
        return GAS_FLAT_FALLBACK_USD, False

    if redis is not None:
        matic_price = await get_matic_price_usd(redis)
    else:
        matic_price = MATIC_PRICE_FALLBACK

    # gas_matic = gas_units * gwei / 1e9
    gas_matic = gas_units * gas_price_gwei / 1_000_000_000
    gas_usd = round(gas_matic * matic_price, 6)

    ratio = gas_usd / position_size_usd
    is_acceptable = ratio <= max_gas_pct

    logger.debug(
        "gas_estimated",
        gas_usd=gas_usd,
        matic_price=matic_price,
        ratio_pct=round(ratio * 100, 4),
        acceptable=is_acceptable,
    )
    return gas_usd, is_acceptable
