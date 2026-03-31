"""
Wallet quality scoring for copy-trading.

All functions are pure Python — no I/O, no Redis.
Filters wallets based on Sharpe, win-rate, concentration, and volume.
"""
from __future__ import annotations

import math
from typing import TypedDict


class WalletStats(TypedDict):
    wallet_id: str
    trades: int
    wins: int
    total_pnl_usd: float
    volume_usd: float
    pnl_history: list[float]        # per-trade PnL in USD
    positions: dict[str, float]     # market_id → current exposure USD


# Thresholds (match WALLET_FILTERS in spec)
MIN_TRADES = 20
MIN_SHARPE = 1.5
MIN_WIN_RATE = 0.55
MAX_CONCENTRATION = 0.40
MIN_VOLUME_USD = 500.0


def calcular_win_rate(stats: WalletStats) -> float:
    if stats["trades"] == 0:
        return 0.0
    return stats["wins"] / stats["trades"]


def calcular_sharpe(pnl_history: list[float], risk_free: float = 0.0) -> float:
    """
    Annualized Sharpe using per-trade PnL series.
    Returns 0.0 if fewer than 5 observations.
    """
    n = len(pnl_history)
    if n < 5:
        return 0.0
    mean = sum(pnl_history) / n
    variance = sum((x - mean) ** 2 for x in pnl_history) / max(n - 1, 1)
    std = math.sqrt(variance) if variance > 0 else 0.0
    if std == 0:
        return 0.0
    # Annualize assuming ~3 trades/day on Polymarket
    return round((mean - risk_free) / std * math.sqrt(3 * 252), 4)


def calcular_concentracion(positions: dict[str, float]) -> float:
    """
    Maximum concentration: largest position / total exposure.
    Returns 0.0 if no positions.
    """
    if not positions:
        return 0.0
    total = sum(positions.values())
    if total <= 0:
        return 0.0
    return max(positions.values()) / total


def filtrar_wallet(stats: WalletStats) -> tuple[bool, str]:
    """
    Apply all quality filters.
    Returns (passes, reason_if_rejected).
    """
    if stats["trades"] < MIN_TRADES:
        return False, f"trades {stats['trades']} < {MIN_TRADES}"

    win_rate = calcular_win_rate(stats)
    if win_rate < MIN_WIN_RATE:
        return False, f"win_rate {win_rate:.2f} < {MIN_WIN_RATE}"

    sharpe = calcular_sharpe(stats["pnl_history"])
    if sharpe < MIN_SHARPE:
        return False, f"sharpe {sharpe:.2f} < {MIN_SHARPE}"

    conc = calcular_concentracion(stats["positions"])
    if conc > MAX_CONCENTRATION:
        return False, f"concentration {conc:.2f} > {MAX_CONCENTRATION}"

    if stats["volume_usd"] < MIN_VOLUME_USD:
        return False, f"volume {stats['volume_usd']:.0f} < {MIN_VOLUME_USD}"

    return True, ""


def calcular_score_wallet(
    base_score: float,
    n_confirming_wallets: int,
    max_score: float = 0.90,
) -> float:
    """
    Score a copy-trading signal.
    base_score: 0.72
    +0.05 per additional top wallet opening same position.
    """
    score = base_score + (n_confirming_wallets * 0.05)
    return round(min(score, max_score), 4)
