"""Tests for copy-trading scorer and signal generator."""
from __future__ import annotations

import pytest

from agents.agent2_signals.copy_trading.scorer import (
    WalletStats,
    calcular_concentracion,
    calcular_sharpe,
    calcular_score_wallet,
    calcular_win_rate,
    filtrar_wallet,
)
from agents.agent2_signals.copy_trading.signal_gen import CopyTradingSignalGen


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def make_wallet(
    trades: int = 50,
    wins: int = 30,
    pnl_history: list[float] | None = None,
    volume_usd: float = 1000.0,
    positions: dict | None = None,
) -> WalletStats:
    if pnl_history is None:
        pnl_history = [10.0 if i % 3 != 0 else -5.0 for i in range(trades)]
    return WalletStats(
        wallet_id="0xtest",
        trades=trades,
        wins=wins,
        total_pnl_usd=sum(pnl_history),
        volume_usd=volume_usd,
        pnl_history=pnl_history,
        positions=positions or {"market-abc": 100.0},
    )


def make_good_wallet(**kwargs) -> WalletStats:
    """A wallet that passes all filters."""
    pnl = [15.0, 20.0, -2.0, 18.0, 12.0] * 10  # 50 trades, Sharpe > 1.5
    defaults = dict(
        trades=50,
        wins=40,
        pnl_history=pnl,
        volume_usd=2000.0,
        positions={"market-abc": 100.0, "market-xyz": 100.0, "market-def": 100.0},
    )
    defaults.update(kwargs)
    return make_wallet(**defaults)


def make_ob(market_id: str, volume: float = 10_000.0, mid: float = 0.60) -> dict:
    return {
        "yes_volume_24h": volume,
        "mid_price": mid,
        "question": f"Will market {market_id} resolve YES?",
    }


# ---------------------------------------------------------------------------
# Scorer filters
# ---------------------------------------------------------------------------

def test_wallet_filtrada_por_sharpe_bajo():
    # Flat PnL → near-zero Sharpe
    wallet = make_wallet(pnl_history=[1.0] * 50)
    passed, reason = filtrar_wallet(wallet)
    assert not passed
    assert "sharpe" in reason


def test_wallet_filtrada_por_win_rate_bajo():
    # 9 wins out of 50 → 18% < 55%
    pnl = [-5.0] * 41 + [50.0] * 9
    wallet = make_wallet(trades=50, wins=9, pnl_history=pnl, volume_usd=2000.0)
    passed, reason = filtrar_wallet(wallet)
    assert not passed
    assert "win_rate" in reason


def test_wallet_filtrada_por_concentracion_alta():
    # 90% in one market
    wallet = make_good_wallet(positions={"market-abc": 900.0, "market-xyz": 100.0})
    passed, reason = filtrar_wallet(wallet)
    assert not passed
    assert "concentration" in reason


def test_wallet_filtrada_por_trades_insuficientes():
    wallet = make_wallet(trades=5, wins=4)
    passed, reason = filtrar_wallet(wallet)
    assert not passed
    assert "trades" in reason


def test_wallet_pasa_todos_los_filtros():
    wallet = make_good_wallet()
    passed, _ = filtrar_wallet(wallet)
    assert passed


# ---------------------------------------------------------------------------
# Signal generator
# ---------------------------------------------------------------------------

def test_señal_generada_posicion_nueva_grande():
    """A new $100 position from a top wallet should generate a signal."""
    gen = CopyTradingSignalGen(min_position_usd=50.0)
    wid = "0xtopwallet"
    wallet = make_good_wallet(positions={"market-new": 100.0})
    wallet_db = {wid: wallet}
    ob = {"market-new": make_ob("market-new")}

    signals = gen.analizar([wid], wallet_db, ob)
    assert len(signals) == 1
    assert signals[0].tipo == "copy_trading"
    assert signals[0].market_id == "market-new"


def test_no_senal_posicion_pequeña_bajo_50():
    gen = CopyTradingSignalGen(min_position_usd=50.0)
    wid = "0xwallet"
    wallet = make_good_wallet(positions={"market-small": 20.0})
    wallet_db = {wid: wallet}
    ob = {"market-small": make_ob("market-small")}

    signals = gen.analizar([wid], wallet_db, ob)
    assert signals == []


def test_score_bonus_multiples_wallets():
    """Two confirming wallets → score = 0.72 + 0.05 = 0.77."""
    gen = CopyTradingSignalGen(min_position_usd=50.0)
    w1, w2 = "0xw1", "0xw2"
    for wid in [w1, w2]:
        pass  # will use same market below

    wallet1 = make_good_wallet(positions={"market-hot": 100.0})
    wallet2 = make_good_wallet(positions={"market-hot": 80.0})
    wallet_db = {w1: wallet1, w2: wallet2}
    ob = {"market-hot": make_ob("market-hot")}

    signals = gen.analizar([w1, w2], wallet_db, ob)
    assert len(signals) == 1
    assert signals[0].score == pytest.approx(0.77)


def test_no_señal_volumen_bajo():
    gen = CopyTradingSignalGen(min_position_usd=50.0)
    wid = "0xwallet"
    wallet = make_good_wallet(positions={"market-illiquid": 100.0})
    wallet_db = {wid: wallet}
    ob = {"market-illiquid": make_ob("market-illiquid", volume=100.0)}  # low volume

    signals = gen.analizar([wid], wallet_db, ob)
    assert signals == []


def test_score_wallet_calculo():
    assert calcular_score_wallet(0.72, 0) == 0.72
    assert calcular_score_wallet(0.72, 1) == pytest.approx(0.77)
    assert calcular_score_wallet(0.72, 10) == 0.90  # capped at max
