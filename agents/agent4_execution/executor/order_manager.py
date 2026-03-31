"""
Order manager for Agent 4 — core execution pipeline.

Receives a RiskDecision, runs pre-flight checks, splits if needed,
and executes via PolymarketCLOBClient (real or dry_run).

Safety principles:
  - All pre-flight checks run in both DRY_RUN and LIVE modes
  - Price drift > 3% from signal → cancel (stale signal)
  - Gas too high → cancel (protect from fee drain)
  - Liquidity dropped → cancel (protect from slippage)
  - Any unhandled exception → cancel + log, never raise silently
"""
from __future__ import annotations

import asyncio
import time
from typing import Any

import structlog

from agents.agent4_execution.executor.clob_client import (
    ExecutionError,
    PolymarketCLOBClient,
)
from agents.agent4_execution.executor.gas_estimator import estimate_gas_usd
from agents.agent4_execution.executor.split_orders import calcular_chunks
from agents.agent4_execution.schemas.execution import (
    ExecutionReport,
    OrderRequest,
    OrderResult,
)

logger = structlog.get_logger(__name__)

# Pre-flight thresholds (configurable via kwargs)
MAX_PRICE_DRIFT_PCT = 0.03     # 3% from signal price → stale
MIN_LIQUIDITY_USD = 5_000.0    # must still be liquid
EXECUTION_TIMEOUT_S = 30.0     # per-signal timeout
ORDER_TTL_S = 300              # GTC order expires after 5 min
CHUNK_DELAY_S = 2.0            # delay between chunks


class OrderManager:
    """
    Orchestrates the full execution pipeline for one approved signal.
    Thread-safe: all I/O is done in asyncio.to_thread or async calls.
    """

    def __init__(
        self,
        clob: PolymarketCLOBClient,
        mode: str = "dry_run",
        redis: Any = None,
        orderbook_cache: dict | None = None,
        max_chunk_usd: float = 100.0,
        chunk_delay_s: float = CHUNK_DELAY_S,
        max_gas_pct: float = 0.005,
        max_price_drift_pct: float = MAX_PRICE_DRIFT_PCT,
        min_liquidity_usd: float = MIN_LIQUIDITY_USD,
        order_ttl_s: int = ORDER_TTL_S,
        max_slippage_pct: float = 0.02,
    ) -> None:
        self._clob = clob
        self._mode = mode
        self._redis = redis
        self._ob_cache = orderbook_cache or {}
        self._max_chunk = max_chunk_usd
        self._chunk_delay = chunk_delay_s
        self._max_gas_pct = max_gas_pct
        self._max_drift = max_price_drift_pct
        self._min_liq = min_liquidity_usd
        self._order_ttl = order_ttl_s
        self._max_slippage = max_slippage_pct

    # ------------------------------------------------------------------
    # Public
    # ------------------------------------------------------------------

    async def execute_signal(
        self,
        decision: Any,   # RiskDecision from Agent 3
        timeout_s: float = EXECUTION_TIMEOUT_S,
    ) -> ExecutionReport:
        """
        Run the complete execution pipeline for one approved signal.

        Always returns an ExecutionReport (never raises).
        """
        t0 = time.monotonic()
        sid = decision.signal_id
        log = logger.bind(signal_id=sid)

        try:
            report = await asyncio.wait_for(
                self._execute(decision, log),
                timeout=timeout_s,
            )
        except asyncio.TimeoutError:
            log.error("execution_timeout", timeout_s=timeout_s)
            report = ExecutionReport(
                signal_id=sid,
                orders=[OrderResult.cancelled(
                    sid, f"Execution timeout after {timeout_s}s", self._mode == "dry_run"
                )],
                modo=self._mode,
            )
        except Exception as exc:
            log.error("execution_unhandled_error", error=str(exc))
            report = ExecutionReport(
                signal_id=sid,
                orders=[OrderResult.failed(sid, str(exc), self._mode == "dry_run")],
                modo=self._mode,
            )

        elapsed_ms = round((time.monotonic() - t0) * 1000, 1)
        report = report.model_copy(update={"execution_time_ms": elapsed_ms})
        log.info(
            "execution_complete",
            status="filled" if report.all_filled else "not_filled",
            total_usd=report.total_filled_usd,
            elapsed_ms=elapsed_ms,
        )
        return report

    # ------------------------------------------------------------------
    # Internal pipeline
    # ------------------------------------------------------------------

    async def _execute(self, decision: Any, log) -> ExecutionReport:
        sid = decision.signal_id
        size_usd = decision.position_size_usd
        market_id = getattr(decision, "market_id", "")
        direccion = getattr(decision, "direccion", "YES")
        entrada_signal = getattr(decision, "precio_entrada_signal", 0.50)
        slippage_max = getattr(decision, "slippage_estimado_pct", 0.02)
        slippage_max = min(max(slippage_max, 0.005), self._max_slippage)  # floor 0.5%, cap at configured max

        is_dry = self._mode == "dry_run"

        # 1. Price drift check
        current_price = await self._get_price(market_id)
        if current_price is not None and entrada_signal > 0:
            drift = abs(current_price - entrada_signal) / entrada_signal
            if drift > self._max_drift:
                reason = (
                    f"Price drifted {drift*100:.1f}% from signal "
                    f"(signal={entrada_signal:.3f}, now={current_price:.3f})"
                )
                log.warning("execution_cancelled_price_drift", drift_pct=round(drift*100, 2))
                return ExecutionReport(
                    signal_id=sid,
                    orders=[OrderResult.cancelled(sid, reason, is_dry)],
                    modo=self._mode,
                )

        # 2. Gas check
        gas_usd, gas_ok = await estimate_gas_usd(
            size_usd, self._redis, max_gas_pct=self._max_gas_pct
        )
        if not gas_ok:
            reason = f"Gas {gas_usd:.4f} USD exceeds {self._max_gas_pct*100:.1f}% of {size_usd:.2f}"
            log.warning("execution_cancelled_gas", gas_usd=gas_usd)
            return ExecutionReport(
                signal_id=sid,
                orders=[OrderResult.cancelled(sid, reason, is_dry)],
                modo=self._mode,
            )

        # 3. Liquidity check
        ob = self._ob_cache.get(market_id, {})
        liquidity = float(ob.get("yes_volume_24h", 0) or ob.get("liquidity_score", 0))
        if liquidity > 0 and liquidity < self._min_liq:
            reason = f"Liquidity {liquidity:.0f} < {self._min_liq:.0f} USD"
            log.warning("execution_cancelled_liquidity", liquidity=liquidity)
            return ExecutionReport(
                signal_id=sid,
                orders=[OrderResult.cancelled(sid, reason, is_dry)],
                modo=self._mode,
            )

        # 4. Split
        chunks = calcular_chunks(size_usd, self._max_chunk)
        precio_limite = round(
            min((current_price or entrada_signal) * (1 + slippage_max), 0.97), 6
        )

        # 5. Execute chunks
        results: list[OrderResult] = []
        for i, chunk_size in enumerate(chunks):
            if i > 0:
                await asyncio.sleep(self._chunk_delay)
            result = await self._execute_chunk(
                sid=sid,
                market_id=market_id,
                direccion=direccion,
                size_usd=chunk_size,
                precio_limite=precio_limite,
                entrada_signal=entrada_signal,
                gas_usd=gas_usd / len(chunks),
                is_dry=is_dry,
                log=log,
            )
            results.append(result)

        return ExecutionReport(
            signal_id=sid,
            orders=results,
            modo=self._mode,
        )

    async def _execute_chunk(
        self,
        sid: str,
        market_id: str,
        direccion: str,
        size_usd: float,
        precio_limite: float,
        entrada_signal: float,
        gas_usd: float,
        is_dry: bool,
        log,
    ) -> OrderResult:
        """Execute a single chunk order."""
        # In Polymarket: YES side = BUY the YES token
        # NO side = BUY the NO token (same token_id, side="BUY" at inverted price)
        side = "BUY"
        price = precio_limite

        if is_dry:
            current = await self._get_price(market_id) or entrada_signal
            return OrderResult.dry_run_fill(
                signal_id=sid,
                size_usd=size_usd,
                precio_actual=current,
                precio_entrada_signal=entrada_signal,
                gas_usd=gas_usd,
            )

        # LIVE path
        try:
            order_resp = await self._clob.place_limit_order(
                token_id=market_id,
                side=side,
                price=price,
                size=size_usd,
                ttl_seconds=self._order_ttl,
            )
        except ExecutionError as exc:
            log.error("place_order_failed", error=str(exc))
            return OrderResult.failed(sid, str(exc))

        order_id = order_resp.get("orderID")
        if not order_id:
            return OrderResult.failed(sid, f"No orderID in response: {order_resp}")

        # Poll for fill
        final = await self._clob.get_order_status(
            order_id, timeout_s=self._order_ttl
        )
        status = final.get("status", "")

        if status == "matched":
            filled_size = float(final.get("size_matched", size_usd))
            exec_price = float(final.get("price", price))
            slippage = round(
                (exec_price - entrada_signal) / entrada_signal, 6
            ) if entrada_signal > 0 else 0.0
            log.info(
                "order_filled",
                order_id=order_id,
                filled_usd=filled_size,
                slippage=slippage,
            )
            return OrderResult(
                signal_id=sid,
                order_id=order_id,
                status="filled",
                size_filled_usd=filled_size,
                precio_ejecutado=exec_price,
                slippage_real_pct=slippage,
                gas_usado_usd=gas_usd,
            )
        elif status == "timeout":
            # Cancel stale order
            await self._clob.cancel_order(order_id)
            return OrderResult.cancelled(
                sid, f"Order {order_id} not filled within {self._order_ttl}s"
            )
        else:
            return OrderResult(
                signal_id=sid,
                order_id=order_id,
                status="cancelled",
                error_msg=f"Order ended with status: {status}",
            )

    async def _get_price(self, market_id: str) -> float | None:
        """Get current price from CLOB or fall back to orderbook cache."""
        price = await self._clob.get_current_price(market_id)
        if price is not None:
            return price
        ob = self._ob_cache.get(market_id, {})
        mid = ob.get("mid_price")
        return float(mid) if mid is not None else None
