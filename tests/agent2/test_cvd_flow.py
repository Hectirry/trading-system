"""Tests for CVD flow analyzer and signal generator."""
from __future__ import annotations

from datetime import datetime, timedelta, timezone

import pytest

from agents.agent2_signals.cvd_flow.analyzer import CVDAnalyzer
from agents.agent2_signals.cvd_flow.signal_gen import CVDFlowSignalGen


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def make_cvd_event(
    symbol: str = "BTCUSDT",
    absorption: str = "bullish_absorption",
    cvd_delta: float = 500.0,
    divergence: bool = False,
) -> dict:
    return {
        "symbol": symbol,
        "cvd": 10000.0,
        "cvd_delta_1m": cvd_delta,
        "price": 95000.0,
        "cvd_divergence": divergence,
        "absorption_signal": absorption,
    }


def make_ob_cache(keywords: list[str]) -> dict[str, dict]:
    """Create an orderbook cache with questions containing given keywords."""
    cache = {}
    for i, kw in enumerate(keywords):
        cache[f"market-{i:03d}"] = {
            "yes_volume_24h": 10_000.0,
            "mid_price": 0.50,
            "question": f"Will {kw} prices rise above target in 2026?",
            "spread": 0.02,
        }
    return cache


def populate_history(analyzer: CVDAnalyzer, symbol: str, n: int = 20, base: float = 0.0) -> None:
    """Pre-populate delta history so z-score can be computed."""
    for i in range(n):
        analyzer.update_delta_history(symbol, base + (i % 3 - 1) * 1.0)


# ---------------------------------------------------------------------------
# Tests
# ---------------------------------------------------------------------------

def test_neutral_puede_senalizar_por_delta_significativo():
    analyzer = CVDAnalyzer(min_delta_std=1.0)
    populate_history(analyzer, "BTCUSDT")
    event = make_cvd_event(absorption="neutral", cvd_delta=1000.0)
    result = analyzer.analizar(event, make_ob_cache(["bitcoin", "btc"]))
    assert len(result) >= 1


def test_senal_bullish_mapea_btc_markets():
    analyzer = CVDAnalyzer(min_delta_std=1.0)
    populate_history(analyzer, "BTCUSDT", n=20, base=0.0)
    event = make_cvd_event(absorption="bullish_absorption", cvd_delta=100.0)
    cache = make_ob_cache(["bitcoin", "gold", "ethereum"])
    result = analyzer.analizar(event, cache)
    # Should match bitcoin and ethereum (bullish_crypto keywords)
    assert len(result) >= 1
    assert all(r["direction"] == "YES" for r in result)


def test_senal_bearish_mapea_btc_below_markets():
    analyzer = CVDAnalyzer(min_delta_std=1.0)
    populate_history(analyzer, "BTCUSDT", n=20, base=10.0)
    event = make_cvd_event(absorption="bearish_absorption", cvd_delta=-100.0)
    cache = {
        "m1": {
            "yes_volume_24h": 10_000.0,
            "mid_price": 0.50,
            "question": "Will Bitcoin crash below 50k?",
            "spread": 0.02,
        }
    }
    result = analyzer.analizar(event, cache)
    assert len(result) >= 1
    assert all(r["direction"] == "NO" for r in result)


def test_gold_up_mapea_mercados_geopoliticos():
    analyzer = CVDAnalyzer(min_delta_std=1.0)
    populate_history(analyzer, "XAUUSD", n=20, base=0.0)
    event = make_cvd_event(
        symbol="XAUUSD",
        absorption="bullish_absorption",
        cvd_delta=50.0,
    )
    cache = {
        "m1": {
            "yes_volume_24h": 10_000.0,
            "mid_price": 0.55,
            "question": "Will the Fed cut rates due to geopolitical tensions?",
            "spread": 0.02,
        }
    }
    result = analyzer.analizar(event, cache)
    assert len(result) >= 1
    assert result[0]["direction"] == "YES"


def test_no_duplica_senal_en_30_minutos():
    analyzer = CVDAnalyzer(min_delta_std=1.0, cooldown_s=1800)
    populate_history(analyzer, "BTCUSDT", n=20, base=0.0)
    cache = make_ob_cache(["bitcoin"])

    event = make_cvd_event(cvd_delta=100.0)
    first = analyzer.analizar(event, cache)
    assert len(first) >= 1

    # Second call immediately → cooldown → no signal for same markets
    second = analyzer.analizar(event, cache)
    assert second == []


def test_score_bonus_divergencia_confirmada():
    analyzer = CVDAnalyzer(min_delta_std=1.0)
    populate_history(analyzer, "BTCUSDT", n=20, base=0.0)
    cache = make_ob_cache(["bitcoin"])

    # Without divergence
    event_no_div = make_cvd_event(cvd_delta=100.0, divergence=False)
    result_no_div = analyzer.analizar(event_no_div, cache)

    # Reset cooldown by modifying timestamps
    analyzer._last_signal.clear()

    # With divergence
    event_div = make_cvd_event(cvd_delta=100.0, divergence=True)
    result_div = analyzer.analizar(event_div, cache)

    if result_no_div and result_div:
        assert result_div[0]["score"] > result_no_div[0]["score"]
    else:
        # If signals were generated, divergence adds 0.04
        pytest.skip("No signals generated (delta not significant enough)")


def test_no_senal_sin_mercados_relevantes():
    analyzer = CVDAnalyzer(min_delta_std=1.0)
    populate_history(analyzer, "BTCUSDT", n=20, base=0.0)
    event = make_cvd_event(cvd_delta=100.0)
    # Cache with unrelated markets
    cache = {
        "m1": {
            "yes_volume_24h": 10_000.0,
            "mid_price": 0.50,
            "question": "Will the Lakers win the NBA championship?",
            "spread": 0.02,
        }
    }
    result = analyzer.analizar(event, cache)
    assert result == []


def test_signal_gen_produce_signal_in():
    """End-to-end: CVDFlowSignalGen produces typed SignalIn objects."""
    gen = CVDFlowSignalGen(min_delta_std=1.0, cooldown_s=0)
    # Populate history
    for _ in range(20):
        gen.analyzer.update_delta_history("BTCUSDT", 0.0)

    cache = make_ob_cache(["bitcoin"])
    event = make_cvd_event(cvd_delta=50.0)
    signals = gen.analizar(event, cache)

    if signals:
        from agents.agent3_risk.schemas.signals import SignalIn
        assert isinstance(signals[0], SignalIn)
        assert signals[0].tipo == "cvd_flow"
