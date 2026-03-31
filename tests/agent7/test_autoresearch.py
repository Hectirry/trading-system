from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone

from agents.agent7_backtesting.autoresearch import run_autoresearch


def _iso(dt: datetime) -> str:
    return dt.isoformat()


def test_autoresearch_runs_and_returns_best_params(tmp_path):
    t0 = datetime(2026, 1, 1, 0, 0, tzinfo=timezone.utc)
    p = tmp_path / "auto.ndjson"

    rows = []
    # market tape
    for i in range(0, 180, 5):
        rows.append(
            {
                "recorded_at": _iso(t0 + timedelta(minutes=i)),
                "channel": "polymarket_orderbook",
                "payload": {
                    "timestamp": _iso(t0 + timedelta(minutes=i)),
                    "market_id": "m1",
                    "data": {"mid_price": 0.50 + (i / 1800), "yes_volume_24h": 15000, "spread": 0.01},
                },
            }
        )
    # signals
    for i in range(0, 100, 10):
        rows.append(
            {
                "recorded_at": _iso(t0 + timedelta(minutes=i)),
                "channel": "pending_signals",
                "payload": {
                    "signal_id": f"s{i}",
                    "timestamp": _iso(t0 + timedelta(minutes=i)),
                    "market_id": "m1",
                    "direccion": "YES",
                    "score": 0.8,
                    "precio_entrada": 0.50 + (i / 2000),
                    "precio_objetivo": 0.60,
                    "tipo": "cvd_flow",
                },
            }
        )

    p.write_text("\n".join(json.dumps(r) for r in rows), encoding="utf-8")
    result = run_autoresearch(str(p), generations=8, train_ratio=0.7, capital=1000.0, seed=7)

    assert result["signals_total"] >= 5
    assert result["generations"] == 8
    assert "best_params" in result
    assert "best_validation" in result
    assert len(result["history"]) == 9  # baseline + 8 generations


def test_autoresearch_handles_empty_input(tmp_path):
    p = tmp_path / "empty.ndjson"
    p.write_text("", encoding="utf-8")
    result = run_autoresearch(str(p), generations=3)
    assert result["signals_total"] == 0
    assert len(result["history"]) == 4

