"""Tests for Agent 4 execution schemas."""
from __future__ import annotations

from datetime import datetime, timezone

import pytest

from agents.agent4_execution.schemas.execution import (
    ExecutionReport,
    OrderRequest,
    OrderResult,
)


# ---------------------------------------------------------------------------
# OrderResult
# ---------------------------------------------------------------------------

def test_order_result_dry_run_valido():
    r = OrderResult.dry_run_fill(
        signal_id="sig-001",
        size_usd=50.0,
        precio_actual=0.52,
        precio_entrada_signal=0.50,
        gas_usd=0.002,
    )
    assert r.status == "dry_run"
    assert r.dry_run is True
    assert r.size_filled_usd == 50.0
    assert r.precio_ejecutado == pytest.approx(0.52)
    assert r.slippage_real_pct == pytest.approx(0.04)  # (0.52-0.50)/0.50


def test_order_result_cancelled():
    r = OrderResult.cancelled("sig-002", "Price drifted 4%")
    assert r.status == "cancelled"
    assert "Price drifted" in r.error_msg


def test_order_result_failed():
    r = OrderResult.failed("sig-003", "Network timeout")
    assert r.status == "failed"
    assert r.size_filled_usd == 0.0


def test_order_result_serialization_roundtrip():
    r = OrderResult.dry_run_fill("sid", 25.0, 0.60, 0.58)
    restored = OrderResult.model_validate_json(r.to_json())
    assert restored.signal_id == "sid"
    assert restored.size_filled_usd == 25.0


def test_slippage_calculado_correctamente():
    r = OrderResult.dry_run_fill(
        signal_id="x",
        size_usd=100.0,
        precio_actual=0.55,
        precio_entrada_signal=0.50,
    )
    # slippage = (0.55 - 0.50) / 0.50 = 0.10 = 10%
    assert r.slippage_real_pct == pytest.approx(0.10)


def test_slippage_negativo_cuando_mejor_precio():
    r = OrderResult.dry_run_fill(
        signal_id="x",
        size_usd=100.0,
        precio_actual=0.48,
        precio_entrada_signal=0.50,
    )
    # Execution at better price → negative slippage (improvement)
    assert r.slippage_real_pct == pytest.approx(-0.04)


# ---------------------------------------------------------------------------
# ExecutionReport
# ---------------------------------------------------------------------------

def test_execution_report_multiples_orders():
    r1 = OrderResult.dry_run_fill("s1", 100.0, 0.50, 0.50, gas_usd=0.001)
    r2 = OrderResult.dry_run_fill("s1", 100.0, 0.51, 0.50, gas_usd=0.001)
    report = ExecutionReport(signal_id="s1", orders=[r1, r2], modo="dry_run")
    assert report.total_filled_usd == pytest.approx(200.0)
    assert report.total_gas_usd == pytest.approx(0.002)
    assert report.all_filled is True


def test_execution_report_vacio_all_filled_false():
    report = ExecutionReport(signal_id="s2", orders=[], modo="dry_run")
    assert report.all_filled is False
    assert report.total_filled_usd == 0.0


def test_execution_report_con_fallo_all_filled_false():
    r1 = OrderResult.dry_run_fill("s3", 50.0, 0.50, 0.50)
    r2 = OrderResult.failed("s3", "timeout")
    report = ExecutionReport(signal_id="s3", orders=[r1, r2], modo="dry_run")
    assert report.all_filled is False


def test_execution_report_serialization():
    r = OrderResult.dry_run_fill("s4", 75.0, 0.60, 0.58)
    report = ExecutionReport(
        signal_id="s4",
        orders=[r],
        execution_time_ms=123.4,
        modo="dry_run",
    )
    restored = ExecutionReport.from_json(report.to_json())
    assert restored.signal_id == "s4"
    assert restored.total_filled_usd == pytest.approx(75.0)
    assert restored.execution_time_ms == pytest.approx(123.4)


# ---------------------------------------------------------------------------
# OrderRequest
# ---------------------------------------------------------------------------

def test_order_request_valid():
    req = OrderRequest(
        signal_id="sig-010",
        market_id="0xabc",
        direccion="YES",
        size_usd=50.0,
        precio_limite=0.52,
        precio_entrada_signal=0.50,
    )
    assert req.split_required is False


def test_order_request_split_required():
    req = OrderRequest(
        signal_id="sig-011",
        market_id="0xabc",
        direccion="NO",
        size_usd=250.0,
        precio_limite=0.42,
        precio_entrada_signal=0.40,
        split_required=True,
    )
    assert req.split_required is True
    assert req.size_usd == 250.0
