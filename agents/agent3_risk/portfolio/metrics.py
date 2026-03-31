"""
Portfolio metrics — pure Python, no Redis dependency.

All functions are stateless and operate on plain lists/dicts
passed in from PortfolioState.get_portfolio_state().
"""
from __future__ import annotations

import math


def calcular_sharpe_ratio(
    pnl_historico: list[dict],
    periodo: str = "daily",
    risk_free: float = 0.0,
) -> float:
    """
    Annualized Sharpe ratio using the last 30 daily PnL observations.

    Returns 0.0 if fewer than 10 data points (not enough history).
    Annualization factor: sqrt(252) for daily, sqrt(52) for weekly.
    """
    if len(pnl_historico) < 10:
        return 0.0

    recent = pnl_historico[-30:]
    returns = [float(p["pnl_usd"]) for p in recent]
    n = len(returns)

    mean_r = sum(returns) / n
    variance = sum((r - mean_r) ** 2 for r in returns) / max(n - 1, 1)
    std_dev = math.sqrt(variance) if variance > 0 else 0.0

    if std_dev == 0.0:
        return 0.0

    sharpe = (mean_r - risk_free) / std_dev
    if periodo == "daily":
        sharpe *= math.sqrt(252)
    elif periodo == "weekly":
        sharpe *= math.sqrt(52)

    return round(sharpe, 4)


def calcular_win_rate(stats: dict) -> float:
    """Fraction of winning trades. Returns 0.0 if no trades."""
    total = stats.get("trades", 0)
    if total == 0:
        return 0.0
    return round(stats.get("wins", 0) / total, 4)


def calcular_max_drawdown(pnl_historico: list[dict]) -> float:
    """
    Maximum historical drawdown as a fraction (0.0–1.0).

    Computed from the cumulative PnL series — the largest peak-to-trough
    drop relative to the peak.
    """
    if not pnl_historico:
        return 0.0

    cumulative = 0.0
    peak = 0.0
    max_dd = 0.0

    for entry in pnl_historico:
        cumulative += float(entry["pnl_usd"])
        if cumulative > peak:
            peak = cumulative
        if peak > 0:
            dd = (peak - cumulative) / peak
            if dd > max_dd:
                max_dd = dd

    return round(max_dd, 4)


def calcular_exposicion_total(posiciones: list[dict]) -> float:
    """Sum of all open position sizes in USD."""
    return round(sum(float(p.get("size_usd", 0.0)) for p in posiciones), 2)
