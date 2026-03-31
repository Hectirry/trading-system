from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any


@dataclass
class RecordedEnvelope:
    ts: datetime
    channel: str
    payload: dict[str, Any]


@dataclass
class ReplayTrade:
    signal_id: str
    tipo: str
    market_id: str
    direction: str
    ts_entry: datetime
    ts_exit: datetime
    entry_price: float
    exit_price: float
    size_usd: float
    pnl_usd: float
    pnl_pct: float


@dataclass
class BacktestSummary:
    created_at: str
    input_file: str
    capital_inicial: float
    horizon_minutes: int
    signals_total: int
    signals_aprobadas: int
    signals_ejecutadas: int
    trades_backtested: int
    skipped_no_exit_price: int
    approval_rate: float
    execution_rate: float
    win_rate: float
    pnl_total_usd: float
    pnl_total_pct: float
    avg_pnl_usd: float
    profit_factor: float
    max_drawdown_pct: float
    by_strategy: dict[str, dict[str, float]] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "created_at": self.created_at,
            "input_file": self.input_file,
            "capital_inicial": self.capital_inicial,
            "horizon_minutes": self.horizon_minutes,
            "signals_total": self.signals_total,
            "signals_aprobadas": self.signals_aprobadas,
            "signals_ejecutadas": self.signals_ejecutadas,
            "trades_backtested": self.trades_backtested,
            "skipped_no_exit_price": self.skipped_no_exit_price,
            "approval_rate": self.approval_rate,
            "execution_rate": self.execution_rate,
            "win_rate": self.win_rate,
            "pnl_total_usd": self.pnl_total_usd,
            "pnl_total_pct": self.pnl_total_pct,
            "avg_pnl_usd": self.avg_pnl_usd,
            "profit_factor": self.profit_factor,
            "max_drawdown_pct": self.max_drawdown_pct,
            "by_strategy": self.by_strategy,
        }


def utc_now() -> datetime:
    return datetime.now(timezone.utc)

