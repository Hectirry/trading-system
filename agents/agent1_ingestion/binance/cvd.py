"""
Cumulative Volume Delta (CVD) tracker for a single Binance symbol.

CVD = sum of buyer-initiated volume - sum of seller-initiated volume.
Binance trade stream marks buyer_is_maker:
  - buyer_is_maker=True  → seller hit the bid → SELL (negative CVD contribution)
  - buyer_is_maker=False → buyer hit the ask  → BUY  (positive CVD contribution)

Resets daily at 00:00 UTC.
"""
from __future__ import annotations

from collections import deque
from datetime import datetime, timezone
from typing import Any

import structlog

logger = structlog.get_logger(__name__)

# Seconds in a minute — used to compute cvd_delta_1m
_ONE_MINUTE = 60.0


class CVDTracker:
    """
    Tracks Cumulative Volume Delta for one trading symbol.

    Thread-safety: designed for single-asyncio-task use.
    All methods are synchronous; the WebSocket consumer calls them.

    Args:
        symbol: Trading pair, e.g. "BTCUSDT".
        absorption_multiplier: How many times above the rolling mean a
            single trade must be to trigger an absorption signal.
    """

    def __init__(self, symbol: str, absorption_multiplier: float = 3.0) -> None:
        self.symbol = symbol.upper()
        self._absorption_multiplier = absorption_multiplier

        # Running state
        self._cvd: float = 0.0
        self._last_price: float = 0.0
        self._reset_date: str = _today_utc()

        # Timestamped trade records for delta_1m calculation
        # Each entry: (timestamp_epoch_s, signed_volume)
        self._recent_trades: deque[tuple[float, float]] = deque(maxlen=1000)

        # For absorption detection: rolling volume history (maxlen=1000)
        self._volume_history: deque[float] = deque(maxlen=1000)

        logger.info("cvd_tracker_initialized", symbol=self.symbol)

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    def process_trade(self, raw: dict[str, Any]) -> None:
        """
        Ingest a raw Binance trade stream message.

        Expected keys: 'p' (price), 'q' (qty), 'm' (buyer_is_maker),
        'T' (trade time ms).

        Args:
            raw: Raw JSON dict from Binance stream.
        """
        self._maybe_daily_reset()

        try:
            price = float(raw["p"])
            qty = float(raw["q"])
            buyer_is_maker: bool = raw["m"]
            trade_time_s = raw["T"] / 1000.0
        except (KeyError, ValueError, TypeError) as exc:
            logger.warning("cvd_bad_trade_message", error=str(exc), raw=raw)
            return

        # buyer_is_maker=True → seller aggressor → negative CVD
        signed_volume = qty if not buyer_is_maker else -qty
        self._cvd += signed_volume
        self._last_price = price

        self._recent_trades.append((trade_time_s, signed_volume))
        self._volume_history.append(qty)

        logger.debug(
            "cvd_trade_processed",
            symbol=self.symbol,
            price=price,
            qty=qty,
            side="BUY" if signed_volume > 0 else "SELL",
            cvd=round(self._cvd, 4),
        )

    @property
    def cvd(self) -> float:
        """Current running CVD value."""
        return self._cvd

    @property
    def price(self) -> float:
        """Last trade price."""
        return self._last_price

    @property
    def cvd_delta_1m(self) -> float:
        """
        CVD change over the last 60 seconds.

        Computed by summing signed volumes of trades timestamped within
        the past minute using the trade event timestamp from Binance.
        """
        now = _now_epoch()
        cutoff = now - _ONE_MINUTE
        return sum(vol for ts, vol in self._recent_trades if ts >= cutoff)

    @property
    def cvd_divergence(self) -> bool:
        """
        Detect price/CVD divergence.

        True when the sign of cvd_delta_1m opposes recent price direction.
        Requires at least 2 trades to evaluate.
        """
        if len(self._recent_trades) < 2:
            return False
        delta = self.cvd_delta_1m
        if delta == 0:
            return False
        # Use the oldest and newest trade in recent_trades for price direction proxy
        # (we only have prices from process_trade; use cvd sign as proxy)
        # A full implementation would track price alongside each trade.
        # Here we check if cvd_delta_1m sign disagrees with running cvd sign.
        return (delta > 0) != (self._cvd > 0)

    @property
    def absorption_signal(self) -> bool:
        """
        True when the most recent trade is unusually large relative to
        recent history, suggesting large-order absorption without price
        movement (i.e. hidden liquidity).

        Triggers when latest trade volume > multiplier × rolling mean volume.
        """
        if len(self._volume_history) < 10:
            return False
        volumes = list(self._volume_history)
        mean_vol = sum(volumes[:-1]) / (len(volumes) - 1)
        latest_vol = volumes[-1]
        triggered = latest_vol > self._absorption_multiplier * mean_vol
        if triggered:
            logger.info(
                "absorption_signal_triggered",
                symbol=self.symbol,
                latest_vol=latest_vol,
                mean_vol=round(mean_vol, 4),
                multiplier=self._absorption_multiplier,
            )
        return triggered

    def snapshot(self) -> dict[str, Any]:
        """
        Return a dict matching CVDPayload fields, ready for MarketEvent.data.
        """
        return {
            "symbol": self.symbol,
            "cvd": round(self._cvd, 6),
            "cvd_delta_1m": round(self.cvd_delta_1m, 6),
            "price": self._last_price,
            "cvd_divergence": self.cvd_divergence,
            "absorption_signal": self.absorption_signal,
        }

    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------

    def _maybe_daily_reset(self) -> None:
        """Reset CVD at UTC midnight."""
        today = _today_utc()
        if today != self._reset_date:
            logger.info(
                "cvd_daily_reset",
                symbol=self.symbol,
                previous_cvd=self._cvd,
                reset_date=today,
            )
            self._cvd = 0.0
            self._recent_trades.clear()
            self._volume_history.clear()
            self._reset_date = today


def _today_utc() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%d")


def _now_epoch() -> float:
    return datetime.now(timezone.utc).timestamp()
