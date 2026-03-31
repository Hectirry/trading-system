"""
Tests for Agent 5 — reports/daily_report.py

All tests run without Redis (redis=None).
State is injected via real PnLTracker / PositionTracker instances.
"""
from __future__ import annotations

import pytest

from agents.agent5_portfolio.reports.daily_report import DailyReportGenerator
from agents.agent5_portfolio.tracker.pnl_tracker import PnLTracker
from agents.agent5_portfolio.tracker.position_tracker import PositionTracker
from agents.agent5_portfolio.rebalancer.rebalancer import Rebalancer


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def make_report_dict(
    signal_id: str = "s1",
    market_id: str = "m1",
    market_question: str = "¿Ganará?",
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
        "orders": [{
            "status": "dry_run" if modo == "dry_run" else "filled",
            "direccion": direccion,
            "size_filled_usd": size_usd,
            "precio_ejecutado": precio,
        }],
    }


def make_generator(
    pnl: PnLTracker | None = None,
    positions: PositionTracker | None = None,
    rebalancer: Rebalancer | None = None,
) -> DailyReportGenerator:
    return DailyReportGenerator(
        redis=None,
        pnl_tracker=pnl or PnLTracker(redis=None),
        position_tracker=positions or PositionTracker(redis=None),
        rebalancer=rebalancer or Rebalancer(redis=None),
    )


# ---------------------------------------------------------------------------
# test_daily_summary_formato_correcto
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_daily_summary_formato_correcto():
    """Summary contains all required keys."""
    pnl = PnLTracker(redis=None)
    gen = make_generator(pnl=pnl)

    summary = await gen.publish_report()

    required_keys = {
        "fecha", "pnl_dia_usd", "pnl_dia_pct", "trades_dia",
        "trades_dry_run", "trades_live", "win_rate_dia",
        "mejor_trade", "peor_trade", "capital_disponible",
        "allocation_actual", "signals_evaluadas", "signals_aprobadas",
        "mercado_mas_activo", "posiciones_abiertas", "posiciones_cerradas",
    }
    assert required_keys.issubset(summary.keys())


# ---------------------------------------------------------------------------
# test_summary_con_sin_trades
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_summary_sin_trades():
    """Summary with no trades has zero PnL and None trade fields."""
    gen = make_generator()
    summary = await gen.publish_report()

    assert summary["pnl_dia_usd"] == 0.0
    assert summary["trades_dia"] == 0
    assert summary["win_rate_dia"] == 0.0
    assert summary["mejor_trade"] is None
    assert summary["peor_trade"] is None
    assert summary["mercado_mas_activo"] is None


@pytest.mark.asyncio
async def test_summary_con_trades_abiertos():
    """Open trades are counted in positions but don't affect closed PnL."""
    pnl = PnLTracker(redis=None)
    positions = PositionTracker(redis=None)

    report = make_report_dict()
    await pnl.register_execution(report)
    await positions.open_position(report)

    gen = make_generator(pnl=pnl, positions=positions)
    summary = await gen.publish_report()

    assert summary["posiciones_abiertas"] == 1
    assert summary["pnl_dia_usd"] == 0.0   # not closed yet


# ---------------------------------------------------------------------------
# test_mejor_peor_trade_identificados
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_mejor_peor_trade_identificados():
    """Best and worst trades are correctly identified by PnL."""
    pnl = PnLTracker(redis=None)

    # Trade 1: +50 (wins)
    await pnl.register_execution(
        make_report_dict(signal_id="a", market_id="m1", size_usd=50, precio=0.5)
    )
    await pnl.record_resolution("m1", "YES")

    # Trade 2: -25 (loses)
    await pnl.register_execution(
        make_report_dict(signal_id="b", market_id="m2", size_usd=25, precio=0.5)
    )
    await pnl.record_resolution("m2", "NO")

    gen = make_generator(pnl=pnl)
    summary = await gen.publish_report()

    assert summary["mejor_trade"] is not None
    assert summary["mejor_trade"]["pnl_usd"] > 0

    assert summary["peor_trade"] is not None
    assert summary["peor_trade"]["pnl_usd"] < 0


@pytest.mark.asyncio
async def test_mercado_mas_activo_identificado():
    """Most active market (by trade count) is correctly identified."""
    pnl = PnLTracker(redis=None)

    # m1 appears 2 times, m2 once
    for i in range(2):
        await pnl.register_execution(
            make_report_dict(signal_id=f"m1_{i}", market_id="m1", size_usd=10, precio=0.5)
        )
    await pnl.register_execution(
        make_report_dict(signal_id="m2_0", market_id="m2", size_usd=10, precio=0.5)
    )

    gen = make_generator(pnl=pnl)
    summary = await gen.publish_report()

    assert summary["mercado_mas_activo"] == "m1"


@pytest.mark.asyncio
async def test_trades_dry_run_vs_live_contados_separado():
    """dry_run and live trade counts are reported separately."""
    pnl = PnLTracker(redis=None)

    # 2 dry_run trades (closed)
    for i in range(2):
        await pnl.register_execution(
            make_report_dict(
                signal_id=f"dry_{i}", market_id=f"md{i}",
                size_usd=10, precio=0.5, modo="dry_run"
            )
        )
        await pnl.record_resolution(f"md{i}", "YES")

    # 1 live trade (closed)
    await pnl.register_execution(
        make_report_dict(
            signal_id="live_1", market_id="ml1",
            size_usd=10, precio=0.5, modo="live"
        )
    )
    await pnl.record_resolution("ml1", "YES")

    gen = make_generator(pnl=pnl)
    summary = await gen.publish_report()

    assert summary["trades_dry_run"] == 2
    assert summary["trades_live"] == 1
    assert summary["trades_dia"] == 3


@pytest.mark.asyncio
async def test_allocation_actual_incluida():
    """Rebalancer allocation is included in summary."""
    rebalancer = Rebalancer(redis=None)
    gen = make_generator(rebalancer=rebalancer)
    summary = await gen.publish_report()

    alloc = summary["allocation_actual"]
    assert "arbitrage" in alloc
    assert "copy_trading" in alloc
    assert "cvd_flow" in alloc
