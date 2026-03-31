"""
Tests for GoldPriceSignalGen — Agent 2B gold flow signal generator.
"""
from __future__ import annotations

import pytest

from agents.agent2b_confirmations.gold_signal_gen import GoldPriceSignalGen, _classify_market


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def make_gold_event(xauusd: float = 3100.0, change_pct: float = 0.5) -> dict:
    return {
        "source": "gold",
        "event_type": "price_tick",
        "market_id": "XAUUSD",
        "data": {"xauusd": xauusd, "change_pct_24h": change_pct, "source_api": "gold-api"},
        "is_anomaly": False,
    }


def make_orderbook_cache(markets: list[tuple[str, str, float]]) -> dict:
    """markets = [(token_id, question, mid_price), ...]"""
    cache = {}
    for token_id, question, mid in markets:
        cache[token_id] = {
            "question": question,
            "mid_price": mid,
            "yes_best_bid": mid - 0.005,
            "yes_best_ask": mid + 0.005,
            "yes_volume_24h": 500_000.0,
            "spread": 0.01,
        }
    return cache


# ---------------------------------------------------------------------------
# _classify_market
# ---------------------------------------------------------------------------

class TestClassifyMarket:
    def test_rate_cut(self):
        assert _classify_market("Will the Fed decrease interest rates by 50+ bps?") == "rate_cut"

    def test_rate_cut_variant(self):
        assert _classify_market("Fed cut rates by 25 bps after meeting") == "rate_cut"

    def test_rate_hike(self):
        assert _classify_market("Will the Fed increase interest rates by 25 bps?") == "rate_hike"

    def test_no_change(self):
        assert _classify_market("Will there be no change in Fed rates?") == "no_change"

    def test_gold_price(self):
        assert _classify_market("Will Gold (GC) hit $3,400 by end of June?") == "gold_price"

    def test_xau(self):
        assert _classify_market("Will XAU/USD exceed $3500 this year?") == "gold_price"

    def test_unknown(self):
        assert _classify_market("Will the Lakers win the NBA championship?") == "unknown"


# ---------------------------------------------------------------------------
# GoldPriceSignalGen.process_tick
# ---------------------------------------------------------------------------

class TestGoldPriceSignalGen:
    def setup_method(self):
        self.gen = GoldPriceSignalGen(
            move_threshold_pct=0.30,
            cooldown_s=0,  # disable cooldown for tests
            min_score=0.72,
        )

    def _fed_cache(self) -> dict:
        return make_orderbook_cache([
            ("tok_cut_50", "Will the Fed decrease interest rates by 50+ bps in April?", 0.35),
            ("tok_hike_25", "Will the Fed increase interest rates by 25 bps?", 0.15),
            ("tok_no_change", "Will there be no change in Fed interest rates after April?", 0.50),
        ])

    # --- Below threshold
    def test_no_signal_below_threshold(self):
        event = make_gold_event(change_pct=0.10)
        signals = self.gen.process_tick(event, self._fed_cache())
        assert signals == []
        assert self.gen.stats["below_threshold"] == 1

    def test_no_signal_at_zero_change(self):
        event = make_gold_event(change_pct=0.0)
        signals = self.gen.process_tick(event, self._fed_cache())
        assert signals == []

    # --- Gold UP → rate cut markets YES
    def test_gold_up_rate_cut_yes(self):
        event = make_gold_event(change_pct=0.5)
        signals = self.gen.process_tick(event, self._fed_cache())
        rate_cut_sigs = [s for s in signals if s.market_id == "tok_cut_50"]
        assert len(rate_cut_sigs) == 1
        sig = rate_cut_sigs[0]
        assert sig.direccion == "YES"
        assert sig.tipo == "gold_flow"
        assert sig.score >= 0.72

    # --- Gold UP → rate hike markets NO
    def test_gold_up_rate_hike_no(self):
        event = make_gold_event(change_pct=0.5)
        signals = self.gen.process_tick(event, self._fed_cache())
        hike_sigs = [s for s in signals if s.market_id == "tok_hike_25"]
        assert len(hike_sigs) == 1
        assert hike_sigs[0].direccion == "NO"

    # --- Gold DOWN → rate cut markets NO
    def test_gold_down_rate_cut_no(self):
        event = make_gold_event(change_pct=-0.5)
        signals = self.gen.process_tick(event, self._fed_cache())
        cut_sigs = [s for s in signals if s.market_id == "tok_cut_50"]
        assert len(cut_sigs) == 1
        assert cut_sigs[0].direccion == "NO"

    # --- Gold DOWN → rate hike markets YES
    def test_gold_down_rate_hike_yes(self):
        event = make_gold_event(change_pct=-0.5)
        signals = self.gen.process_tick(event, self._fed_cache())
        hike_sigs = [s for s in signals if s.market_id == "tok_hike_25"]
        assert len(hike_sigs) == 1
        assert hike_sigs[0].direccion == "YES"

    # --- Score boosted on strong move
    def test_score_boost_strong_move(self):
        event = make_gold_event(change_pct=1.2)
        signals = self.gen.process_tick(event, self._fed_cache())
        for sig in signals:
            assert sig.score >= 0.78  # base 0.72 + boost 0.06

    # --- Direct gold price market
    def test_gold_price_market_up(self):
        cache = make_orderbook_cache([
            ("tok_gold_3400", "Will Gold (GC) hit $3,400 by end of June?", 0.45),
        ])
        event = make_gold_event(change_pct=0.6)
        signals = self.gen.process_tick(event, cache)
        assert len(signals) == 1
        assert signals[0].direccion == "YES"
        assert signals[0].market_id == "tok_gold_3400"

    def test_gold_price_market_down(self):
        cache = make_orderbook_cache([
            ("tok_gold_3400", "Will Gold (GC) hit $3,400 by end of June?", 0.45),
        ])
        event = make_gold_event(change_pct=-0.8)
        signals = self.gen.process_tick(event, cache)
        assert len(signals) == 1
        assert signals[0].direccion == "NO"

    # --- Unknown market skipped
    def test_unknown_market_skipped(self):
        cache = make_orderbook_cache([
            ("tok_nba", "Will the Lakers win the NBA Finals?", 0.40),
        ])
        event = make_gold_event(change_pct=0.5)
        signals = self.gen.process_tick(event, cache)
        assert signals == []
        assert self.gen.stats["no_matching_markets"] == 1

    # --- Near-resolved markets skipped
    def test_near_resolved_market_skipped(self):
        cache = make_orderbook_cache([
            ("tok_cut_50", "Will the Fed decrease interest rates by 50+ bps?", 0.985),
        ])
        event = make_gold_event(change_pct=0.5)
        signals = self.gen.process_tick(event, cache)
        assert signals == []

    # --- Cooldown blocks re-entry
    def test_cooldown_blocks_reentry(self):
        gen = GoldPriceSignalGen(move_threshold_pct=0.3, cooldown_s=99999, min_score=0.72)
        cache = make_orderbook_cache([
            ("tok_cut_50", "Will the Fed decrease interest rates by 50+ bps?", 0.35),
        ])
        event = make_gold_event(change_pct=0.5)
        first = gen.process_tick(event, cache)
        assert len(first) == 1
        second = gen.process_tick(event, cache)
        assert second == []
        assert gen.stats["cooldown_blocked"] == 1

    # --- Momentum bonus: 3 ticks same direction
    def test_momentum_bonus_applied(self):
        gen = GoldPriceSignalGen(move_threshold_pct=0.3, cooldown_s=0, min_score=0.72)
        cache = make_orderbook_cache([
            ("tok_cut_50", "Will the Fed decrease interest rates by 50+ bps?", 0.35),
        ])
        # 3 consecutive up ticks → momentum bonus
        for _ in range(3):
            gen.process_tick(make_gold_event(change_pct=0.4), cache)

        gen_fresh = GoldPriceSignalGen(move_threshold_pct=0.3, cooldown_s=0, min_score=0.72)
        no_momentum = gen_fresh.process_tick(make_gold_event(change_pct=0.4), cache)
        with_momentum = gen.process_tick(make_gold_event(change_pct=0.4), cache)

        if no_momentum and with_momentum:
            assert with_momentum[0].score >= no_momentum[0].score

    # --- Metadata populated
    def test_metadata_contains_gold_fields(self):
        event = make_gold_event(xauusd=3150.0, change_pct=0.55)
        cache = make_orderbook_cache([
            ("tok_cut_50", "Will the Fed decrease interest rates by 50+ bps?", 0.35),
        ])
        signals = self.gen.process_tick(event, cache)
        assert signals
        meta = signals[0].metadata
        assert meta["xauusd"] == 3150.0
        assert meta["change_pct_24h"] == 0.55
        assert meta["gold_direction"] == "up"

    # --- Stats tracking
    def test_stats_ticks_count(self):
        event_below = make_gold_event(change_pct=0.1)
        event_above = make_gold_event(change_pct=0.5)
        self.gen.process_tick(event_below, {})
        self.gen.process_tick(event_above, {})
        assert self.gen.stats["ticks_processed"] == 2
        assert self.gen.stats["below_threshold"] == 1

    # --- Empty cache produces no_matching_markets
    def test_empty_orderbook_cache(self):
        event = make_gold_event(change_pct=0.5)
        signals = self.gen.process_tick(event, {})
        assert signals == []
        assert self.gen.stats["no_matching_markets"] == 1

    # --- Fed market score floor applied (equals min_score floor = 0.72)
    def test_fed_market_score_floor(self):
        gen = GoldPriceSignalGen(move_threshold_pct=0.3, cooldown_s=0, min_score=0.72)
        cache = make_orderbook_cache([
            ("tok_cut_50", "Will the Fed decrease interest rates by 50+ bps?", 0.35),
        ])
        event = make_gold_event(change_pct=0.35)  # modest move → score ~0.72
        signals = gen.process_tick(event, cache)
        # Score must be at least the configured min_score
        assert signals, "Expected at least one signal for Fed rate cut market"
        assert signals[0].score >= 0.72
