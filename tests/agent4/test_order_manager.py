"""
Tests for Agent 4 OrderManager.

All tests run in dry_run mode with a mocked CLOB client.
No real network calls, no real funds.
"""
from __future__ import annotations

import asyncio
from datetime import datetime, timezone
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
import pytest_asyncio

from agents.agent4_execution.executor.clob_client import PolymarketCLOBClient
from agents.agent4_execution.executor.order_manager import OrderManager
from agents.agent4_execution.schemas.execution import ExecutionReport, OrderResult


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def make_decision(
    signal_id: str = "sig-001",
    market_id: str = "market-abc",
    direccion: str = "YES",
    size_usd: float = 50.0,
    precio_entrada_signal: float = 0.50,
    slippage_estimado_pct: float = 0.02,
    aprobada: bool = True,
) -> MagicMock:
    d = MagicMock()
    d.signal_id = signal_id
    d.market_id = market_id
    d.direccion = direccion
    d.position_size_usd = size_usd
    d.precio_entrada_signal = precio_entrada_signal
    d.slippage_estimado_pct = slippage_estimado_pct
    d.aprobada = aprobada
    return d


def make_dry_clob(current_price: float = 0.50) -> MagicMock:
    clob = MagicMock(spec=PolymarketCLOBClient)
    clob.get_current_price = AsyncMock(return_value=current_price)
    clob.place_limit_order = AsyncMock(return_value={"orderID": "dry-123", "status": "dry_run"})
    clob.cancel_order = AsyncMock(return_value=True)
    clob.get_order_status = AsyncMock(return_value={"status": "matched", "size_matched": "50"})
    return clob


def make_manager(
    mode: str = "dry_run",
    current_price: float = 0.50,
    liquidity: float = 10_000.0,
    max_gas_pct: float = 0.005,
    max_price_drift_pct: float = 0.03,
) -> OrderManager:
    clob = make_dry_clob(current_price)
    ob_cache = {
        "market-abc": {
            "mid_price": current_price,
            "yes_volume_24h": liquidity,
            "spread": 0.02,
        }
    }
    return OrderManager(
        clob=clob,
        mode=mode,
        redis=None,
        orderbook_cache=ob_cache,
        max_chunk_usd=100.0,
        chunk_delay_s=0.0,   # no delay in tests
        max_gas_pct=max_gas_pct,
        max_price_drift_pct=max_price_drift_pct,
        min_liquidity_usd=5_000.0,
    )


# ---------------------------------------------------------------------------
# Tests
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_dry_run_no_ejecuta_orden_real():
    """In dry_run mode, place_limit_order must never be called."""
    clob = make_dry_clob(0.50)
    manager = OrderManager(
        clob=clob, mode="dry_run", orderbook_cache={"market-abc": {"mid_price": 0.50, "yes_volume_24h": 10_000.0}},
        chunk_delay_s=0.0,
    )
    decision = make_decision()
    report = await manager.execute_signal(decision)
    # In dry_run mode the clob place_limit_order should NOT be called
    clob.place_limit_order.assert_not_called()
    assert report.all_filled is True
    assert report.orders[0].dry_run is True


@pytest.mark.asyncio
async def test_cancela_si_precio_movio_mas_3pct():
    """Signal at 0.50, current price 0.55 → 10% drift → cancel."""
    manager = make_manager(current_price=0.55, max_price_drift_pct=0.03)
    decision = make_decision(precio_entrada_signal=0.50)
    report = await manager.execute_signal(decision)
    assert report.orders[0].status == "cancelled"
    assert "drift" in report.orders[0].error_msg.lower()


@pytest.mark.asyncio
async def test_no_cancela_con_drift_pequeno():
    """Signal at 0.50, current price 0.51 → 2% drift → OK."""
    manager = make_manager(current_price=0.51, max_price_drift_pct=0.03)
    decision = make_decision(precio_entrada_signal=0.50)
    report = await manager.execute_signal(decision)
    assert report.all_filled is True


@pytest.mark.asyncio
async def test_cancela_si_gas_alto():
    """With max_gas_pct ≈ 0, even cheap gas fails the ratio check → cancel."""
    clob = make_dry_clob(0.50)
    ob = {"market-abc": {"mid_price": 0.50, "yes_volume_24h": 10_000.0}}
    manager = OrderManager(
        clob=clob, mode="dry_run", orderbook_cache=ob,
        chunk_delay_s=0.0,
        max_gas_pct=0.000001,   # effectively zero → any gas fails
    )
    decision = make_decision(size_usd=50.0)
    report = await manager.execute_signal(decision)
    assert report.orders[0].status == "cancelled"
    assert "gas" in report.orders[0].error_msg.lower() or \
           "Gas" in report.orders[0].error_msg


@pytest.mark.asyncio
async def test_cancela_si_liquidez_insuficiente():
    """Liquidity dropped to $100 < $5,000 threshold → cancel."""
    clob = make_dry_clob(0.50)
    ob = {"market-abc": {"mid_price": 0.50, "yes_volume_24h": 100.0}}
    manager = OrderManager(
        clob=clob, mode="dry_run", orderbook_cache=ob,
        chunk_delay_s=0.0, min_liquidity_usd=5_000.0,
    )
    decision = make_decision()
    report = await manager.execute_signal(decision)
    assert report.orders[0].status == "cancelled"
    assert "liquidity" in report.orders[0].error_msg.lower() or \
           "iquidity" in report.orders[0].error_msg.lower()


@pytest.mark.asyncio
async def test_split_ejecuta_multiples_chunks():
    """$250 signal → 3 chunks of ~$83.3 each (all dry_run filled)."""
    clob = make_dry_clob(0.50)
    ob = {"market-abc": {"mid_price": 0.50, "yes_volume_24h": 20_000.0}}
    manager = OrderManager(
        clob=clob, mode="dry_run", orderbook_cache=ob,
        max_chunk_usd=100.0, chunk_delay_s=0.0, max_gas_pct=1.0,  # high limit
    )
    decision = make_decision(size_usd=250.0)
    report = await manager.execute_signal(decision)
    assert len(report.orders) == 3
    assert report.all_filled is True
    assert abs(report.total_filled_usd - 250.0) < 0.10


@pytest.mark.asyncio
async def test_timeout_30s_cancela_orden():
    """A very short timeout should result in a cancelled/failed report."""
    clob = make_dry_clob(0.50)
    # Make get_current_price block longer than timeout
    async def slow_price(*a, **kw):
        await asyncio.sleep(5)
        return 0.50
    clob.get_current_price = slow_price

    ob = {"market-abc": {"mid_price": 0.50, "yes_volume_24h": 10_000.0}}
    manager = OrderManager(clob=clob, mode="dry_run", orderbook_cache=ob, chunk_delay_s=0.0)
    decision = make_decision()
    report = await manager.execute_signal(decision, timeout_s=0.1)
    assert report.orders[0].status in ("cancelled", "failed")


@pytest.mark.asyncio
async def test_dry_run_report_contiene_slippage():
    """Dry run fill should compute slippage vs signal price (within drift limit)."""
    # Use 0.51 (2% drift) — within the 3% drift threshold
    manager = make_manager(current_price=0.51, max_price_drift_pct=0.03)
    decision = make_decision(precio_entrada_signal=0.50, size_usd=50.0)
    report = await manager.execute_signal(decision)
    result = report.orders[0]
    assert result.slippage_real_pct is not None
    assert abs(result.slippage_real_pct - 0.02) < 0.001  # (0.51-0.50)/0.50
