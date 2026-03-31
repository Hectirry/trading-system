"""
Tests for Agent 5 — tracker/pnl_tracker.py

No Redis required — tracker is initialised with redis=None.
All tests are synchronous PnL logic; async tests use pytest-asyncio.
"""
from __future__ import annotations

import pytest

from agents.agent5_portfolio.tracker.pnl_tracker import PnLTracker


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def make_report(
    signal_id: str = "sig-001",
    market_id: str = "market-abc",
    market_question: str = "¿Ganará X?",
    direccion: str = "YES",
    size_usd: float = 50.0,
    precio: float = 0.50,
    modo: str = "dry_run",
    tipo: str = "arbitrage",
) -> dict:
    return {
        "signal_id": signal_id,
        "market_id": market_id,
        "market_question": market_question,
        "tipo_estrategia": tipo,
        "modo": modo,
        "orders": [
            {
                "status": "dry_run" if modo == "dry_run" else "filled",
                "direccion": direccion,
                "size_filled_usd": size_usd,
                "precio_ejecutado": precio,
            }
        ],
    }


# ---------------------------------------------------------------------------
# test_trade_ganador_calcula_pnl_correcto
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_trade_ganador_calcula_pnl_correcto():
    """YES trade wins: PnL = (1.0 - precio) * (size / precio)."""
    tracker = PnLTracker(redis=None)
    await tracker.register_execution(make_report(size_usd=50.0, precio=0.50))

    await tracker.record_resolution("market-abc", wins_direction="YES")

    closed = tracker.get_closed_trades()
    assert len(closed) == 1
    trade = closed[0]
    # contratos = 50 / 0.50 = 100, pnl = (1.0 - 0.5) * 100 = 50.0
    assert abs(trade.pnl_usd - 50.0) < 0.01


@pytest.mark.asyncio
async def test_trade_perdedor_calcula_pnl_correcto():
    """YES trade loses: PnL = (0.0 - precio) * (size / precio) = -size."""
    tracker = PnLTracker(redis=None)
    await tracker.register_execution(make_report(size_usd=50.0, precio=0.50))

    await tracker.record_resolution("market-abc", wins_direction="NO")

    closed = tracker.get_closed_trades()
    assert len(closed) == 1
    # contratos = 100, pnl = (0.0 - 0.5) * 100 = -50.0
    assert abs(closed[0].pnl_usd - (-50.0)) < 0.01


@pytest.mark.asyncio
async def test_trade_no_direccion_ganador():
    """NO trade that wins: PnL = (1.0 - precio_no) * (size / precio_no)."""
    tracker = PnLTracker(redis=None)
    # NO token at 0.30 → implies YES at 0.70
    await tracker.register_execution(
        make_report(direccion="NO", size_usd=30.0, precio=0.30)
    )
    await tracker.record_resolution("market-abc", wins_direction="NO")

    closed = tracker.get_closed_trades()
    # contratos = 30/0.3 = 100, pnl = (1.0-0.3)*100 = 70
    assert abs(closed[0].pnl_usd - 70.0) < 0.01


# ---------------------------------------------------------------------------
# test_win_rate_calculado_correctamente
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_win_rate_calculado_correctamente():
    """Win rate = winners / total closed."""
    tracker = PnLTracker(redis=None)

    # 2 winners, 1 loser
    for i, (mkt, win) in enumerate([
        ("m1", True), ("m2", True), ("m3", False)
    ]):
        await tracker.register_execution(
            make_report(signal_id=f"s{i}", market_id=mkt)
        )
        direction_win = "YES" if win else "NO"
        await tracker.record_resolution(mkt, wins_direction=direction_win)

    m = tracker.metrics()
    assert abs(m["win_rate"] - 2 / 3) < 0.001
    assert m["trades_ganadores"] == 2
    assert m["trades_perdedores"] == 1


# ---------------------------------------------------------------------------
# test_profit_factor_correcto
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_profit_factor_correcto():
    """profit_factor = sum(wins) / abs(sum(losses))."""
    tracker = PnLTracker(redis=None)

    # Win: size=50, precio=0.5 → pnl=+50
    await tracker.register_execution(
        make_report(signal_id="w1", market_id="m1", size_usd=50, precio=0.50)
    )
    await tracker.record_resolution("m1", "YES")

    # Loss: size=50, precio=0.5 → pnl=-50
    await tracker.register_execution(
        make_report(signal_id="l1", market_id="m2", size_usd=50, precio=0.50)
    )
    await tracker.record_resolution("m2", "NO")

    m = tracker.metrics()
    # 50 / 50 = 1.0
    assert abs(m["profit_factor"] - 1.0) < 0.01


@pytest.mark.asyncio
async def test_profit_factor_cero_si_sin_perdidas():
    """profit_factor = 0 when there are no losses (avoid division by zero)."""
    tracker = PnLTracker(redis=None)
    await tracker.register_execution(
        make_report(signal_id="w1", market_id="m1", size_usd=50, precio=0.5)
    )
    await tracker.record_resolution("m1", "YES")

    m = tracker.metrics()
    assert m["profit_factor"] == 0.0  # no losses → returns 0


# ---------------------------------------------------------------------------
# test_pnl_acumulado_multiples_trades
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_pnl_acumulado_multiples_trades():
    """Total PnL accumulates correctly across multiple closed trades."""
    tracker = PnLTracker(redis=None)

    # Trade 1: +50 (size=50 @ 0.5, YES wins)
    await tracker.register_execution(
        make_report(signal_id="a", market_id="m1", size_usd=50, precio=0.50)
    )
    await tracker.record_resolution("m1", "YES")

    # Trade 2: -25 (size=25 @ 0.5, YES loses)
    await tracker.register_execution(
        make_report(signal_id="b", market_id="m2", size_usd=25, precio=0.50)
    )
    await tracker.record_resolution("m2", "NO")

    # Trade 3: still open
    await tracker.register_execution(
        make_report(signal_id="c", market_id="m3", size_usd=10, precio=0.70)
    )

    m = tracker.metrics()
    assert abs(m["pnl_total_usd"] - 25.0) < 0.01   # 50 - 25
    assert m["trades_abiertos"] == 1
    assert m["trades_cerrados"] == 2


@pytest.mark.asyncio
async def test_sin_trades_metricas_cero():
    """All metrics are 0/0.0 when no trades recorded."""
    tracker = PnLTracker(redis=None)
    m = tracker.metrics()

    assert m["pnl_total_usd"] == 0.0
    assert m["win_rate"] == 0.0
    assert m["profit_factor"] == 0.0
    assert m["trades_total"] == 0
