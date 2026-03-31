from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone

from agents.agent7_backtesting.engine import replay_backtest


def _iso(dt: datetime) -> str:
    return dt.isoformat()


def test_replay_backtest_generates_trade_and_metrics(tmp_path):
    t0 = datetime(2026, 3, 31, 0, 0, tzinfo=timezone.utc)
    p = tmp_path / "session.ndjson"

    rows = [
        {
            "recorded_at": _iso(t0),
            "channel": "pending_signals",
            "payload": {
                "signal_id": "s1",
                "timestamp": _iso(t0),
                "tipo": "arbitrage",
                "market_id": "m1",
                "direccion": "YES",
                "precio_entrada": 0.50,
            },
        },
        {
            "recorded_at": _iso(t0 + timedelta(seconds=1)),
            "channel": "approved_signals",
            "payload": {"signal_id": "s1", "aprobada": True},
        },
        {
            "recorded_at": _iso(t0 + timedelta(seconds=2)),
            "channel": "execution_results",
            "payload": {
                "signal_id": "s1",
                "orders": [
                    {"status": "dry_run", "precio_ejecutado": 0.50, "size_filled_usd": 100.0}
                ],
            },
        },
        {
            "recorded_at": _iso(t0 + timedelta(seconds=3)),
            "channel": "polymarket_orderbook",
            "payload": {
                "timestamp": _iso(t0 + timedelta(seconds=3)),
                "market_id": "m1",
                "data": {"mid_price": 0.50},
            },
        },
        {
            "recorded_at": _iso(t0 + timedelta(minutes=60, seconds=1)),
            "channel": "polymarket_orderbook",
            "payload": {
                "timestamp": _iso(t0 + timedelta(minutes=60, seconds=1)),
                "market_id": "m1",
                "data": {"mid_price": 0.60},
            },
        },
    ]
    p.write_text("\n".join(json.dumps(r) for r in rows), encoding="utf-8")

    summary, trades = replay_backtest(str(p), horizon_minutes=60, capital_inicial=1000.0)
    assert summary.signals_total == 1
    assert summary.signals_aprobadas == 1
    assert summary.signals_ejecutadas == 1
    assert summary.trades_backtested == 1
    assert len(trades) == 1
    assert trades[0].pnl_usd > 0
    assert summary.pnl_total_usd > 0


def test_replay_backtest_handles_no_exit_price(tmp_path):
    t0 = datetime(2026, 3, 31, 0, 0, tzinfo=timezone.utc)
    p = tmp_path / "session.ndjson"
    rows = [
        {
            "recorded_at": _iso(t0),
            "channel": "pending_signals",
            "payload": {
                "signal_id": "s1",
                "timestamp": _iso(t0),
                "tipo": "cvd_flow",
                "market_id": "m1",
                "direccion": "YES",
                "precio_entrada": 0.45,
            },
        },
        {
            "recorded_at": _iso(t0 + timedelta(seconds=1)),
            "channel": "approved_signals",
            "payload": {"signal_id": "s1", "aprobada": True},
        },
    ]
    p.write_text("\n".join(json.dumps(r) for r in rows), encoding="utf-8")

    summary, trades = replay_backtest(str(p), horizon_minutes=30)
    assert summary.signals_total == 1
    assert summary.trades_backtested == 0
    assert summary.skipped_no_exit_price == 1
    assert trades == []

