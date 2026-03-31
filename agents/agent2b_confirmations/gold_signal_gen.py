"""
GoldPriceSignalGenerator — Agent 2B module.

Consumes gold_prices Redis events (GoldPricePayload) and emits SignalIn
for Polymarket markets that are correlated with XAU/USD moves.

Strategy
--------
Gold UP  (move ≥ threshold):
  - "Fed rate cut" markets  → YES  (easy money → gold higher)
  - Direct gold price-target markets → YES (price heading to target)

Gold DOWN (move ≤ -threshold):
  - "Fed rate hike" or "rate increase" markets → YES (tightening → gold lower)
  - "No change" Fed markets → YES (stays tight)
  - Direct gold price-target markets → NO

Market classification uses keyword matching against market_question.
Cooldown prevents re-entering the same market within cooldown_s seconds.
"""
from __future__ import annotations

import time
from collections import deque
from typing import Any

from agents.agent3_risk.schemas.signals import SignalIn

# ---------------------------------------------------------------------------
# Keyword sets for market classification
# ---------------------------------------------------------------------------

_RATE_HIKE_KW = frozenset([
    "increase interest rate", "rate hike", "rate increase", "fed hike",
    "hikes rates", "raise rates", "hawkish", "tightening",
])
_RATE_CUT_KW = frozenset([
    "decrease interest rate", "rate cut", "rate decrease", "fed cut",
    "decrease rates", "lower rates", "dovish", "rate reduction",
    "cuts rates", "cut rates",
])
_NO_CHANGE_KW = frozenset([
    "no change", "unchanged", "hold rates", "pause",
])
_GOLD_PRICE_KW = frozenset(["gold", "xau", "xauusd"])

# Minimum score to trade Fed markets (noisy, need some conviction).
# Set equal to the base min_score; conviction is handled by the score system.
_FED_MARKET_SCORE_FLOOR = 0.72


def _classify_market(question: str) -> str:
    """
    Return one of: 'rate_cut' | 'rate_hike' | 'no_change' | 'gold_price' | 'unknown'.

    Rate hike is checked before rate cut to avoid false matches on shared terms
    like "bps" that can appear in both contexts.
    """
    q = question.lower()
    if any(kw in q for kw in _GOLD_PRICE_KW):
        return "gold_price"
    if any(kw in q for kw in _RATE_HIKE_KW):
        return "rate_hike"
    if any(kw in q for kw in _RATE_CUT_KW):
        return "rate_cut"
    if any(kw in q for kw in _NO_CHANGE_KW):
        return "no_change"
    return "unknown"


# ---------------------------------------------------------------------------
# Main generator
# ---------------------------------------------------------------------------

class GoldPriceSignalGen:
    """
    Stateful signal generator for XAU/USD price ticks.

    Parameters
    ----------
    move_threshold_pct : float
        Minimum absolute 24h change_pct to trigger a signal (default 0.3%).
    cooldown_s : int
        Seconds before re-entering the same market_id (default 900s = 15 min).
    min_score : float
        Base score floor; boosted by conviction factors.
    history_maxlen : int
        Number of recent ticks kept in rolling window.
    """

    def __init__(
        self,
        move_threshold_pct: float = 0.30,
        cooldown_s: int = 900,
        min_score: float = 0.72,
        history_maxlen: int = 30,
    ) -> None:
        self._threshold = move_threshold_pct
        self._cooldown = cooldown_s
        self._min_score = min_score
        self._history: deque[dict[str, Any]] = deque(maxlen=history_maxlen)
        self._last_signal_ts: dict[str, float] = {}  # market_id → epoch
        self._stats: dict[str, int] = {
            "ticks_processed": 0,
            "below_threshold": 0,
            "cooldown_blocked": 0,
            "no_matching_markets": 0,
            "signals_generated": 0,
        }

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    def process_tick(
        self,
        gold_event: dict[str, Any],
        orderbook_cache: dict[str, dict[str, Any]],
    ) -> list[SignalIn]:
        """
        Process a gold_prices event and return a (possibly empty) list of SignalIn.

        gold_event  — MarketEvent dict from Redis (gold source, price_tick type).
        orderbook_cache — {market_id: orderbook_data} shared with Agent 2B.
        """
        self._stats["ticks_processed"] += 1

        data = gold_event.get("data", {})
        if isinstance(data, str):
            import json
            try:
                data = json.loads(data)
            except Exception:
                return []

        price = float(data.get("xauusd", 0.0))
        change_pct = float(data.get("change_pct_24h", 0.0))

        if price <= 0:
            return []

        self._history.append({"price": price, "change_pct": change_pct, "ts": time.time()})

        # --- Direction decision -------------------------------------------
        abs_move = abs(change_pct)
        if abs_move < self._threshold:
            self._stats["below_threshold"] += 1
            return []

        direction_gold = "up" if change_pct > 0 else "down"

        # --- Conviction score (base + modifiers) --------------------------
        score = self._min_score
        if abs_move >= 1.0:
            score += 0.06   # strong move
        elif abs_move >= 0.6:
            score += 0.03   # moderate move

        # Momentum confirmation: last 3 ticks in same direction?
        if len(self._history) >= 3:
            last3 = list(self._history)[-3:]
            if all(t["change_pct"] > 0 for t in last3) or all(t["change_pct"] < 0 for t in last3):
                score += 0.04

        score = min(score, 0.97)

        # --- Find matching Polymarket markets ------------------------------
        signals = self._build_signals(
            direction_gold, score, price, change_pct, orderbook_cache
        )

        if not signals:
            self._stats["no_matching_markets"] += 1
        else:
            self._stats["signals_generated"] += len(signals)

        return signals

    @property
    def stats(self) -> dict[str, int]:
        return dict(self._stats)

    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------

    def _build_signals(
        self,
        direction_gold: str,
        score: float,
        price: float,
        change_pct: float,
        orderbook_cache: dict[str, dict[str, Any]],
    ) -> list[SignalIn]:
        signals: list[SignalIn] = []
        now = time.time()

        for market_id, ob in orderbook_cache.items():
            question = ob.get("question", "")
            if not question:
                continue

            category = _classify_market(question)
            if category == "unknown":
                continue

            # Decide trade direction for this market
            trade_dir, justificacion = self._map_to_trade(
                direction_gold, category, price, change_pct, question
            )
            if trade_dir is None:
                continue

            # Apply score floor for Fed markets (noisier)
            effective_score = score
            if category in ("rate_cut", "rate_hike", "no_change"):
                effective_score = max(score, _FED_MARKET_SCORE_FLOOR)
                if score < _FED_MARKET_SCORE_FLOOR:
                    continue  # not enough conviction for Fed markets

            # Cooldown check
            last_ts = self._last_signal_ts.get(market_id, 0.0)
            if (now - last_ts) < self._cooldown:
                self._stats["cooldown_blocked"] += 1
                continue

            # Derive entry price from orderbook
            if trade_dir == "YES":
                mid = float(ob.get("mid_price", ob.get("yes_best_ask", 0.5)))
                target = min(mid + 0.12, 0.95)
            else:
                yes_bid = float(ob.get("yes_best_bid", 0.5))
                mid = 1.0 - yes_bid  # approximate NO price
                target = min(mid + 0.12, 0.95)

            if mid <= 0.03 or mid >= 0.97:
                continue  # near-resolved market, skip

            self._last_signal_ts[market_id] = now

            sig = SignalIn(
                tipo="gold_flow",
                market_id=market_id,
                market_question=question[:200],
                direccion=trade_dir,
                score=round(effective_score, 4),
                precio_entrada=round(mid, 4),
                precio_objetivo=round(target, 4),
                justificacion=justificacion,
                metadata={
                    "xauusd": price,
                    "change_pct_24h": change_pct,
                    "gold_direction": direction_gold,
                    "market_category": category,
                },
            )
            signals.append(sig)

        return signals

    def _map_to_trade(
        self,
        direction_gold: str,
        category: str,
        price: float,
        change_pct: float,
        question: str,
    ) -> tuple[str | None, str]:
        """
        Return (trade_direction, justificacion) or (None, "") if no trade.

        Gold UP  → rate cuts favored (bullish) → YES on rate_cut, NO on rate_hike/no_change
        Gold DOWN → tightening expected → YES on rate_hike, NO on rate_cut
        """
        pct_str = f"{change_pct:+.2f}%"
        price_str = f"${price:,.0f}"

        if direction_gold == "up":
            if category == "rate_cut":
                return "YES", (
                    f"XAU/USD {pct_str} (24h, {price_str}): gold rally signals "
                    f"dovish expectations and/or geopolitical risk. "
                    f"Rate cut probability increases."
                )
            if category == "rate_hike":
                return "NO", (
                    f"XAU/USD {pct_str} (24h, {price_str}): gold strength contradicts "
                    f"rate hike narrative. Market likely overpricing hike."
                )
            if category == "no_change":
                return "NO", (
                    f"XAU/USD {pct_str} (24h, {price_str}): gold rising implies "
                    f"market anticipates cuts, not a hold."
                )
            if category == "gold_price":
                return "YES", (
                    f"XAU/USD {pct_str} momentum ({price_str}): "
                    f"directional continuation play on gold price target."
                )
        else:  # direction_gold == "down"
            if category == "rate_cut":
                return "NO", (
                    f"XAU/USD {pct_str} (24h, {price_str}): gold decline signals "
                    f"risk-on or tightening expectations. Rate cuts less likely."
                )
            if category == "rate_hike":
                return "YES", (
                    f"XAU/USD {pct_str} (24h, {price_str}): gold weakness consistent "
                    f"with hawkish Fed expectations."
                )
            if category == "no_change":
                return "YES", (
                    f"XAU/USD {pct_str} (24h, {price_str}): gold falling, no imminent "
                    f"cut likely — hold scenario gains probability."
                )
            if category == "gold_price":
                return "NO", (
                    f"XAU/USD {pct_str} momentum ({price_str}): "
                    f"gold declining, price target market likely NO."
                )

        return None, ""
