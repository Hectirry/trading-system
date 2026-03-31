"""
Copy-trading signal generator.

Monitors top wallets for new/increased positions and emits SignalIn.
Detects position changes by diffing snapshots stored in Redis.

Signal criteria:
  - Wallet in top-20 filtered list
  - New position > $50 in market with volume > $5,000
  - OR existing position increased > 20%
  - Score: 0.72 base + 0.05 per additional confirming wallet (max 0.90)
"""
from __future__ import annotations

import json
from datetime import datetime, timezone
from typing import Any

import structlog

from agents.agent2_signals.copy_trading.scorer import (
    WalletStats,
    calcular_score_wallet,
    filtrar_wallet,
)
from agents.agent3_risk.schemas.signals import SignalIn

logger = structlog.get_logger(__name__)

MIN_NEW_POSITION_USD = 50.0
MIN_MARKET_VOLUME_USD = 5_000.0
POSITION_INCREASE_PCT = 0.20
BASE_SCORE = 0.72

# Redis key prefix for position snapshots
_SNAPSHOT_PREFIX = "copy:snapshot:"


class CopyTradingSignalGen:
    """
    Detects when top wallets open or significantly increase positions.

    prev_snapshots: wallet_id → {market_id: size_usd}
    Signal dedup: market_id → last signal timestamp (30-min cooldown)
    """

    def __init__(self, min_position_usd: float = MIN_NEW_POSITION_USD) -> None:
        self._min_pos = min_position_usd
        self._prev_snapshots: dict[str, dict[str, float]] = {}
        self._last_signal: dict[str, datetime] = {}
        self._cooldown_s = 1800  # 30 minutes

    # ------------------------------------------------------------------
    # Public
    # ------------------------------------------------------------------

    def analizar(
        self,
        top_wallets: list[str],
        wallet_db: dict[str, WalletStats],
        orderbook_cache: dict[str, dict],
    ) -> list[SignalIn]:
        """
        Compare current positions against previous snapshots.
        Returns new signals when qualifying position changes are detected.
        """
        signals: list[SignalIn] = []

        # Aggregate new positions across top wallets per market
        # market_id → list of wallet_ids with new/increased positions
        market_new_positions: dict[str, list[tuple[str, float]]] = {}

        for wid in top_wallets:
            stats = wallet_db.get(wid)
            if stats is None:
                continue

            prev = self._prev_snapshots.get(wid, {})
            current = dict(stats["positions"])

            for market_id, current_size in current.items():
                prev_size = prev.get(market_id, 0.0)

                is_new = prev_size == 0.0 and current_size >= self._min_pos
                is_increased = (
                    prev_size > 0
                    and (current_size - prev_size) / prev_size >= POSITION_INCREASE_PCT
                    and (current_size - prev_size) >= self._min_pos
                )

                if is_new or is_increased:
                    market_new_positions.setdefault(market_id, []).append(
                        (wid, current_size)
                    )

            self._prev_snapshots[wid] = current

        # One signal per market when position detected
        for market_id, wallet_entries in market_new_positions.items():
            ob = orderbook_cache.get(market_id, {})
            volume = float(ob.get("yes_volume_24h", 0))
            if volume < MIN_MARKET_VOLUME_USD:
                continue

            if not self._can_signal(market_id):
                continue

            n_confirming = len(wallet_entries) - 1  # extra wallets beyond first
            score = calcular_score_wallet(BASE_SCORE, n_confirming)

            mid_price = float(ob.get("mid_price", 0.5))
            question = ob.get("question", f"Market {market_id[:16]}")

            wallet_ids = [e[0][:10] for e in wallet_entries]
            justificacion = (
                f"Copy trading: {len(wallet_entries)} top wallet(s) opened "
                f"position in '{question[:60]}'. "
                f"Wallets: {wallet_ids}"
            )

            self._last_signal[market_id] = datetime.now(timezone.utc)

            logger.info(
                "copy_trading_signal_generated",
                market_id=market_id[:16],
                n_wallets=len(wallet_entries),
                score=score,
            )

            signals.append(SignalIn(
                tipo="copy_trading",
                market_id=market_id,
                market_question=question,
                direccion="YES",
                score=score,
                precio_entrada=mid_price,
                precio_objetivo=min(mid_price * 1.3, 0.97),
                justificacion=justificacion,
                metadata={
                    "confirming_wallets": len(wallet_entries),
                    "wallet_ids": wallet_ids,
                    "total_volume_usd": volume,
                },
            ))

        return signals

    def _can_signal(self, market_id: str) -> bool:
        last = self._last_signal.get(market_id)
        if last is None:
            return True
        elapsed = (datetime.now(timezone.utc) - last).total_seconds()
        return elapsed >= self._cooldown_s
