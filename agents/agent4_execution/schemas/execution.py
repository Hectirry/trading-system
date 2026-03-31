"""
Execution schemas for Agent 4 — Execution Engine.

OrderRequest:    what to execute (built from RiskDecision).
OrderResult:     outcome of a single order (one chunk).
ExecutionReport: full report for one signal (aggregates all chunks).
"""
from __future__ import annotations

import uuid
from datetime import datetime, timezone
from typing import Any, Literal

from pydantic import BaseModel, Field, computed_field, model_validator


class OrderRequest(BaseModel):
    """
    Execution request built from a RiskDecision.

    precio_limite:       max price to pay (entrada * (1 + slippage))
    precio_entrada_signal: mid-price recorded at signal-generation time
    split_required:      True when size_usd > MAX_CHUNK_USD
    """
    signal_id: str
    market_id: str                          # Polymarket token_id (YES side)
    direccion: Literal["YES", "NO"]
    size_usd: float = Field(..., gt=0)
    precio_limite: float = Field(..., gt=0, lt=1)
    precio_entrada_signal: float = Field(..., gt=0, lt=1)
    max_slippage_pct: float = Field(default=0.02, ge=0, le=0.10)
    split_required: bool = False

    model_config = {"use_enum_values": True}

    @classmethod
    def from_risk_decision(
        cls,
        decision: Any,                      # RiskDecision from Agent 3
        max_chunk_usd: float = 100.0,
        max_slippage_pct: float = 0.02,
    ) -> "OrderRequest":
        precio_limite = min(
            decision.precio_entrada * (1 + max_slippage_pct), 0.97
        ) if hasattr(decision, "precio_entrada") else decision.position_size_usd
        # RiskDecision doesn't carry precio_entrada directly — use slippage_estimado
        # as a proxy for how close to limit we should set the price.
        entrada = getattr(decision, "precio_entrada_signal", 0.50)
        precio_lim = round(min(entrada * (1 + max_slippage_pct), 0.97), 6)
        return cls(
            signal_id=decision.signal_id,
            market_id=getattr(decision, "market_id", ""),
            direccion=getattr(decision, "direccion", "YES"),
            size_usd=decision.position_size_usd,
            precio_limite=precio_lim,
            precio_entrada_signal=entrada,
            max_slippage_pct=max_slippage_pct,
            split_required=decision.position_size_usd > max_chunk_usd,
        )

    def to_json(self) -> str:
        return self.model_dump_json()


class OrderResult(BaseModel):
    """
    Outcome of one chunk order.

    order_id is None for dry_run or immediate failures.
    slippage_real_pct is positive for adverse slippage, negative for improvement.
    """
    signal_id: str
    order_id: str | None = None
    status: Literal["filled", "partial", "failed", "dry_run", "cancelled"]
    size_filled_usd: float = Field(default=0.0, ge=0)
    precio_ejecutado: float | None = None
    slippage_real_pct: float | None = None
    gas_usado_usd: float | None = None
    timestamp: datetime = Field(
        default_factory=lambda: datetime.now(timezone.utc)
    )
    dry_run: bool = False
    error_msg: str | None = None

    model_config = {"use_enum_values": True}

    @classmethod
    def dry_run_fill(
        cls,
        signal_id: str,
        size_usd: float,
        precio_actual: float,
        precio_entrada_signal: float,
        gas_usd: float = 0.0,
    ) -> "OrderResult":
        slippage = round(
            (precio_actual - precio_entrada_signal) / precio_entrada_signal, 6
        ) if precio_entrada_signal > 0 else 0.0
        return cls(
            signal_id=signal_id,
            status="dry_run",
            size_filled_usd=size_usd,
            precio_ejecutado=precio_actual,
            slippage_real_pct=slippage,
            gas_usado_usd=gas_usd,
            dry_run=True,
        )

    @classmethod
    def failed(
        cls,
        signal_id: str,
        error_msg: str,
        dry_run: bool = False,
    ) -> "OrderResult":
        return cls(
            signal_id=signal_id,
            status="failed",
            dry_run=dry_run,
            error_msg=error_msg,
        )

    @classmethod
    def cancelled(
        cls,
        signal_id: str,
        reason: str,
        dry_run: bool = False,
    ) -> "OrderResult":
        return cls(
            signal_id=signal_id,
            status="cancelled",
            dry_run=dry_run,
            error_msg=reason,
        )

    def to_json(self) -> str:
        return self.model_dump_json()


class ExecutionReport(BaseModel):
    """
    Full execution report for one approved signal.

    Aggregates all chunk OrderResults; computed fields summarise totals.
    """
    signal_id: str
    orders: list[OrderResult] = Field(default_factory=list)
    execution_time_ms: float = Field(default=0.0, ge=0)
    modo: Literal["dry_run", "live"] = "dry_run"

    model_config = {"use_enum_values": True}

    @computed_field  # type: ignore[misc]
    @property
    def total_filled_usd(self) -> float:
        return round(sum(o.size_filled_usd for o in self.orders), 2)

    @computed_field  # type: ignore[misc]
    @property
    def total_gas_usd(self) -> float:
        return round(sum(o.gas_usado_usd or 0.0 for o in self.orders), 6)

    @computed_field  # type: ignore[misc]
    @property
    def all_filled(self) -> bool:
        if not self.orders:
            return False
        return all(o.status in ("filled", "dry_run") for o in self.orders)

    def to_json(self) -> str:
        return self.model_dump_json()

    @classmethod
    def from_json(cls, raw: str) -> "ExecutionReport":
        return cls.model_validate_json(raw)
