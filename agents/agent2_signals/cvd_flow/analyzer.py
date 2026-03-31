"""
CVD flow analyzer — maps Binance CVD signals to Polymarket markets.

Consumes CVD events from Redis channel 'cvd_signals' (Agent 1 output).
Maps bullish/bearish crypto and gold signals to relevant Polymarket markets.

CVD payload fields (from CLAUDE.md):
  symbol, cvd, cvd_delta_1m, price, cvd_divergence, absorption_signal

absorption_signal values: "bullish_absorption" | "bearish_absorption" | "neutral"
"""
from __future__ import annotations

import math
from collections import deque
from datetime import datetime, timezone

import structlog

logger = structlog.get_logger(__name__)

# Keywords mapping CVD direction to Polymarket market questions
CVD_MARKET_KEYWORDS: dict[str, list[str]] = {
    "bullish_crypto": ["bitcoin", "btc", "crypto", "ethereum", "eth", "above", "exceed"],
    "bearish_crypto": ["bitcoin below", "btc below", "crypto crash", "below", "dump"],
    # Geopolitical tensions → gold safe-haven flows; same direction as risk-off CVD
    "gold_up": [
        "gold", "xau", "inflation", "fed rate cut", "geopolit", "safe haven",
        "ceasefire", "iran", "war", "nuclear", "ukraine", "russia", "sanction",
        "conflict", "nato", "taiwan",
    ],
    "gold_down": ["rate hike", "fed hike", "dollar strength", "tightening", "peace deal"],
}

# Rolling window for CVD delta normalization
_DELTA_WINDOW = 60  # last 60 observations
_MIN_VOLUME_USD = 10_000.0
_MIN_MID_PRICE = 0.08
_MAX_MID_PRICE = 0.92
_MAX_MARKETS_PER_EVENT = 3
_FALLBACK_MIN_VOLUME_USD = 5_000.0
_FALLBACK_MIN_MID_PRICE = 0.03
_FALLBACK_MAX_MID_PRICE = 0.97
# Reject markets with empty/stale CLOB books.
# spread/mid > 0.15 (15%) indicates no active limit orders (bid≈0.001, ask≈0.999).
_MAX_RELATIVE_SPREAD = 0.15


class CVDAnalyzer:
    """
    Stateful analyzer for CVD signals.

    Tracks per-symbol CVD delta history for z-score normalization.
    Prevents duplicate signals per market within 30-minute windows.
    """

    def __init__(
        self,
        min_delta_std: float = 2.0,
        cooldown_s: int = 1800,
    ) -> None:
        self._min_delta_std = min_delta_std
        self._cooldown_s = cooldown_s
        # symbol → deque of cvd_delta_1m values
        self._delta_history: dict[str, deque[float]] = {}
        # market_id → last signal timestamp
        self._last_signal: dict[str, datetime] = {}
        self._stats: dict[str, int] = {
            "events_total": 0,
            "neutral_without_divergence": 0,
            "delta_not_significant": 0,
            "direction_unmapped": 0,
            "no_matching_markets": 0,
            "cooldown_blocked": 0,
            "empty_clob_skipped": 0,
            "signals_generated": 0,
        }

    # ------------------------------------------------------------------
    # Public
    # ------------------------------------------------------------------

    def analizar(
        self,
        cvd_event: dict,
        orderbook_cache: dict[str, dict],
    ) -> list[dict]:
        """
        Analyze a single CVD event against active Polymarket orderbooks.

        Returns list of signal specs (dicts) — caller converts to SignalIn.
        Each spec: {market_id, question, direction, score, mid_price, justificacion}
        """
        self._stats["events_total"] += 1
        symbol = cvd_event.get("symbol", "")
        absorption_raw = cvd_event.get("absorption_signal", "neutral")
        cvd_delta = float(cvd_event.get("cvd_delta_1m", 0.0))
        divergence = bool(cvd_event.get("cvd_divergence", False))

        # Compatibility: Agent 1 currently emits absorption_signal as bool.
        # True means "there is absorption"; direction is inferred from delta sign.
        if isinstance(absorption_raw, bool):
            if not absorption_raw:
                return []
            absorption = "bullish_absorption" if cvd_delta >= 0 else "bearish_absorption"
        else:
            absorption = str(absorption_raw)

        # Update delta history for this symbol
        hist = self._delta_history.setdefault(symbol, deque(maxlen=_DELTA_WINDOW))
        hist.append(cvd_delta)

        # Fallback for neutral absorption: infer directional intent from delta sign.
        # Statistical significance is still enforced below.
        if absorption == "neutral":
            self._stats["neutral_without_divergence"] += 1
            absorption = "bullish_absorption" if cvd_delta >= 0 else "bearish_absorption"

        # Check delta significance (z-score relative to recent history)
        if not self._delta_is_significant(symbol, cvd_delta):
            self._stats["delta_not_significant"] += 1
            return []

        direction_key = self._map_absorption_to_direction(symbol, absorption)
        if direction_key is None:
            self._stats["direction_unmapped"] += 1
            return []

        keywords = CVD_MARKET_KEYWORDS.get(direction_key, [])
        matching_markets = self._find_matching_markets(keywords, orderbook_cache)

        if not matching_markets:
            self._stats["no_matching_markets"] += 1
            return []

        base_score = 0.71
        if divergence:
            base_score += 0.04

        # Bonus if same direction signal in multiple major symbols
        same_dir_symbols = self._count_same_direction_symbols(direction_key)
        if same_dir_symbols >= 3:
            base_score += 0.03

        base_score = round(min(base_score, 0.90), 4)

        results = []
        for market_id, ob in matching_markets.items():
            if not self._can_signal(market_id):
                self._stats["cooldown_blocked"] += 1
                continue

            mid_price = float(ob.get("mid_price", 0.5))
            question = ob.get("question", f"Market {market_id[:16]}")

            poly_direction = "YES" if direction_key in ("bullish_crypto", "gold_up") else "NO"

            justificacion = (
                f"CVD {absorption} on {symbol}: delta={cvd_delta:+.2f} "
                f"(>{self._min_delta_std}σ), divergence={divergence}. "
                f"Mapped to '{question[:60]}' → {poly_direction}"
            )

            self._last_signal[market_id] = datetime.now(timezone.utc)

            results.append({
                "market_id": market_id,
                "question": question,
                "direction": poly_direction,
                "score": base_score,
                "mid_price": mid_price,
                "justificacion": justificacion,
                "symbol": symbol,
                "absorption": absorption,
                "cvd_delta": cvd_delta,
                "divergence": divergence,
            })
            self._stats["signals_generated"] += 1

        return results

    def update_delta_history(self, symbol: str, delta: float) -> None:
        """Allow tests to pre-populate delta history."""
        hist = self._delta_history.setdefault(symbol, deque(maxlen=_DELTA_WINDOW))
        hist.append(delta)

    # ------------------------------------------------------------------
    # Private
    # ------------------------------------------------------------------

    def _delta_is_significant(self, symbol: str, current_delta: float) -> bool:
        if self._min_delta_std <= 0:
            return True
        hist = list(self._delta_history.get(symbol, []))
        n = len(hist)
        if n < 5:
            return False
        mean = sum(hist) / n
        std = math.sqrt(sum((v - mean) ** 2 for v in hist) / max(n - 1, 1))
        if std == 0:
            return False
        z = abs((current_delta - mean) / std)
        return z >= self._min_delta_std

    def _map_absorption_to_direction(
        self, symbol: str, absorption: str
    ) -> str | None:
        is_gold = "XAU" in symbol.upper() or "GOLD" in symbol.upper()
        if absorption == "bullish_absorption":
            return "gold_up" if is_gold else "bullish_crypto"
        if absorption == "bearish_absorption":
            return "gold_down" if is_gold else "bearish_crypto"
        return None

    def _find_matching_markets(
        self,
        keywords: list[str],
        cache: dict[str, dict],
    ) -> dict[str, dict]:
        strict_candidates: list[tuple[float, str, dict]] = []
        fallback_candidates: list[tuple[float, str, dict]] = []
        for market_id, ob in cache.items():
            question = ob.get("question", "").lower()
            volume = float(ob.get("yes_volume_24h", 0))
            mid = float(ob.get("mid_price", 0.5))
            spread = float(ob.get("spread", 0.0))
            if not any(kw in question for kw in keywords):
                continue

            # Skip markets with empty CLOB books (spread/mid > 15%).
            # These trade via Gamma AMM only and will fail check_spread in Agent 3.
            relative_spread = spread / max(mid, 0.01)
            if relative_spread > _MAX_RELATIVE_SPREAD:
                self._stats["empty_clob_skipped"] = self._stats.get("empty_clob_skipped", 0) + 1
                continue

            mid_penalty = abs(mid - 0.5)
            score = (volume / max(spread, 0.001)) - (mid_penalty * 10_000)

            if volume >= _MIN_VOLUME_USD and _MIN_MID_PRICE <= mid <= _MAX_MID_PRICE:
                strict_candidates.append((score, market_id, ob))
            elif (
                volume >= _FALLBACK_MIN_VOLUME_USD
                and _FALLBACK_MIN_MID_PRICE <= mid <= _FALLBACK_MAX_MID_PRICE
            ):
                fallback_candidates.append((score, market_id, ob))

        candidates = strict_candidates if strict_candidates else fallback_candidates
        candidates.sort(key=lambda x: x[0], reverse=True)
        matched: dict[str, dict] = {}
        for _, market_id, ob in candidates[:_MAX_MARKETS_PER_EVENT]:
            matched[market_id] = ob
        return matched

    def _can_signal(self, market_id: str) -> bool:
        last = self._last_signal.get(market_id)
        if last is None:
            return True
        elapsed = (datetime.now(timezone.utc) - last).total_seconds()
        return elapsed >= self._cooldown_s

    def _count_same_direction_symbols(self, direction_key: str) -> int:
        """Count how many symbols have significant deltas in same direction."""
        count = 0
        for symbol, hist in self._delta_history.items():
            vals = list(hist)
            if len(vals) < 2:
                continue
            last = vals[-1]
            mean = sum(vals) / len(vals)
            if direction_key in ("bullish_crypto", "gold_up") and last > mean:
                count += 1
            elif direction_key in ("bearish_crypto", "gold_down") and last < mean:
                count += 1
        return count

    @property
    def stats(self) -> dict[str, int]:
        return dict(self._stats)
