"""
Order splitting for Agent 4.

Divides large orders into chunks to avoid moving the price on thin Polymarket
orderbooks. Maximum $100 per chunk; minimum $5 per chunk.

Rules:
  - Each chunk ≤ max_chunk (default $100)
  - No chunk < min_chunk (default $5)
  - Sum of chunks == size_usd (within floating-point rounding)
  - If the last chunk would be < min_chunk, redistribute evenly
"""
from __future__ import annotations

import math


def calcular_chunks(
    size_usd: float,
    max_chunk: float = 100.0,
    min_chunk: float = 5.0,
) -> list[float]:
    """
    Split size_usd into execution chunks.

    Args:
        size_usd:  Total order size in USD.
        max_chunk: Maximum size per chunk. Default $100.
        min_chunk: Minimum viable chunk size. Default $5.

    Returns:
        List of chunk sizes (floats) that sum to size_usd.

    Raises:
        ValueError: If size_usd < min_chunk (should be caught by Risk Manager).

    Examples:
        250 → [100, 100, 50]
        103 → [51.5, 51.5]     (last chunk $3 < min → redistribute)
        100 → [100]
        50  → [50]
    """
    if size_usd < min_chunk:
        raise ValueError(
            f"size_usd {size_usd:.2f} < min_chunk {min_chunk:.2f}"
        )

    if size_usd <= max_chunk:
        return [round(size_usd, 2)]

    # How many full chunks fit?
    n_full = int(size_usd // max_chunk)
    remainder = round(size_usd - n_full * max_chunk, 10)

    if remainder == 0:
        return [round(max_chunk, 2)] * n_full

    if remainder >= min_chunk:
        return [round(max_chunk, 2)] * n_full + [round(remainder, 2)]

    # Remainder is too small → redistribute evenly across n_full+1 chunks
    n_total = n_full + 1
    even = size_usd / n_total
    chunks = [round(even, 2)] * n_total

    # Fix rounding drift: adjust last chunk to ensure exact sum
    diff = round(size_usd - sum(chunks), 2)
    if diff != 0:
        chunks[-1] = round(chunks[-1] + diff, 2)

    return chunks


def validar_chunks(
    chunks: list[float],
    size_usd: float,
    min_chunk: float = 5.0,
    tolerance: float = 0.01,
) -> bool:
    """
    Verify that chunks are valid.
    Returns True if all constraints are satisfied.
    """
    if not chunks:
        return False
    if any(c < min_chunk for c in chunks):
        return False
    if abs(sum(chunks) - size_usd) > tolerance:
        return False
    return True
