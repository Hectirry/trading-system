"""
Arbitrage detector for Polymarket — logical pair mispricing.

Consumes the shared orderbook cache (market_id → orderbook dict)
and produces SignalIn objects for pairs with significant z-score spreads.

Loop interval: 60 seconds.
Polling rate per pair: once per loop (not tick-by-tick).
"""
from __future__ import annotations

import structlog

from agents.agent2_signals.arbitrage.pairs import (
    PairState,
    PairType,
    calcular_spread,
    clasificar_mercado,
    formar_pares_candidatos,
    inferir_tipo_relacion,
)
from agents.agent2_signals.arbitrage.zscore import (
    calcular_halflife,
    calcular_score_from_zscore,
    calcular_zscore,
)
from agents.agent3_risk.schemas.signals import SignalIn

logger = structlog.get_logger(__name__)

# Tunable constants (overridable in tests)
MIN_ZSCORE = 2.0
MIN_SPREAD = 0.05
MAX_HALFLIFE_PERIODS = 10_080  # 7 days × 1440 min/day (observations at 1/min)
MIN_LIQUIDITY = 1_000.0        # USD volume for a market to be considered


class ArbitrageDetector:
    """
    Stateful detector that tracks pair spread histories and emits signals.

    State lives in memory; Redis is only used for publishing.
    """

    def __init__(
        self,
        min_zscore: float = MIN_ZSCORE,
        min_spread: float = MIN_SPREAD,
        max_halflife_periods: float = MAX_HALFLIFE_PERIODS,
        min_liquidity: float = MIN_LIQUIDITY,
    ) -> None:
        self._min_zscore = min_zscore
        self._min_spread = min_spread
        self._max_halflife = max_halflife_periods
        self._min_liquidity = min_liquidity
        self._pairs: dict[str, PairState] = {}

    # ------------------------------------------------------------------
    # Public
    # ------------------------------------------------------------------

    def analizar(self, orderbook_cache: dict[str, dict]) -> list[SignalIn]:
        """
        Analyze current orderbook snapshots and return new signals.

        orderbook_cache: market_id → orderbook dict with keys:
            question, mid_price, yes_volume_24h, spread, liquidity_score
        """
        if not orderbook_cache:
            return []

        markets = self._build_market_list(orderbook_cache)
        self._update_pairs(markets)

        signals: list[SignalIn] = []
        for pair in self._pairs.values():
            sig = self._evaluate_pair(pair, orderbook_cache)
            if sig is not None:
                signals.append(sig)

        return signals

    @property
    def active_pairs(self) -> int:
        return len(self._pairs)

    # ------------------------------------------------------------------
    # Internal
    # ------------------------------------------------------------------

    def _build_market_list(self, cache: dict[str, dict]) -> list[dict]:
        result = []
        for market_id, data in cache.items():
            vol = float(data.get("yes_volume_24h", 0))
            if vol < self._min_liquidity:
                continue
            result.append({
                "market_id": market_id,
                "question": data.get("question", ""),
                "mid_price": float(data.get("mid_price", 0.5)),
                "yes_volume_24h": vol,
                "spread": float(data.get("spread", 0)),
            })
        return result

    def _update_pairs(self, markets: list[dict]) -> None:
        """Form new candidate pairs; keep existing PairState objects."""
        candidates = formar_pares_candidatos(markets)
        seen: set[str] = set()

        for mkt_a, mkt_b, tipo in candidates:
            pid = PairState.make_id(mkt_a["market_id"], mkt_b["market_id"])
            seen.add(pid)
            if pid not in self._pairs:
                self._pairs[pid] = PairState(
                    pair_id=pid,
                    tipo=tipo,
                    market_a_id=mkt_a["market_id"],
                    market_b_id=mkt_b["market_id"],
                    question_a=mkt_a.get("question", ""),
                    question_b=mkt_b.get("question", ""),
                )

        # Remove stale pairs (markets disappeared from cache)
        stale = [pid for pid in self._pairs if pid not in seen]
        for pid in stale:
            del self._pairs[pid]

    def _evaluate_pair(
        self,
        pair: PairState,
        cache: dict[str, dict],
    ) -> SignalIn | None:
        data_a = cache.get(pair.market_a_id)
        data_b = cache.get(pair.market_b_id)
        if not data_a or not data_b:
            return None

        price_a = float(data_a.get("mid_price", 0.5))
        price_b = float(data_b.get("mid_price", 0.5))

        if price_a <= 0.03 or price_a >= 0.97:
            return None
        if price_b <= 0.03 or price_b >= 0.97:
            return None

        spread = calcular_spread(pair.tipo, price_a, price_b)

        # Only signal when spread exceeds min threshold
        if spread < self._min_spread:
            pair.spread_history.append(spread)
            return None

        z = calcular_zscore(pair.spread_history, spread)
        pair.spread_history.append(spread)

        if z < self._min_zscore:
            return None

        # Check half-life (mean-reversion speed).
        # Gate only applies once we have enough history (>= 20 obs).
        # Below that threshold, spread + z-score filters are sufficient.
        hl = calcular_halflife(pair.spread_history)
        if hl > self._max_halflife and len(pair.spread_history) >= 20:
            logger.debug(
                "arbitrage_halflife_too_long",
                pair_id=pair.pair_id,
                half_life=hl,
            )
            return None

        if not pair.can_signal():
            return None

        score = calcular_score_from_zscore(z)

        # Direction: always buy the underpriced side
        # implication:      B should be >= A → buy B (market_b) YES
        # mutual_exclusion: sum > 1 → buy NO of market_a (the more expensive)
        # correlation_macro: buy market_b (lower priced side)
        if pair.tipo == "mutual_exclusion":
            target_id = pair.market_a_id
            target_q = pair.question_a
            target_price = price_a
            direction = "NO"  # short the overpriced side via NO contract
            justificacion = (
                f"Mutual exclusion: {pair.question_a[:60]} + "
                f"{pair.question_b[:60]} sum {price_a + price_b:.3f} > 1.0 "
                f"(z={z:.2f}, spread={spread:.3f})"
            )
        else:
            # implication or correlation_macro: buy the cheaper side
            if price_b <= price_a:
                target_id = pair.market_b_id
                target_q = pair.question_b
                target_price = price_b
            else:
                target_id = pair.market_a_id
                target_q = pair.question_a
                target_price = price_a
            direction = "YES"
            justificacion = (
                f"{pair.tipo}: {pair.question_a[:50]} vs "
                f"{pair.question_b[:50]} spread={spread:.3f} z={z:.2f}"
            )

        pair.mark_signaled()

        logger.info(
            "arbitrage_signal_generated",
            pair_id=pair.pair_id,
            tipo=pair.tipo,
            z_score=z,
            spread=spread,
            score=score,
        )

        return SignalIn(
            tipo="arbitrage",
            market_id=target_id,
            market_question=target_q,
            direccion=direction,
            score=score,
            precio_entrada=target_price,
            precio_objetivo=min(target_price + spread * 0.8, 0.97),
            justificacion=justificacion,
            metadata={
                "pair_id": pair.pair_id,
                "pair_tipo": pair.tipo,
                "z_score": z,
                "spread": spread,
                "half_life_periods": hl if hl != float("inf") else -1,
                "market_a": pair.market_a_id,
                "market_b": pair.market_b_id,
            },
        )
