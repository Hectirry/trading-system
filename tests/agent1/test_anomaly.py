"""
Tests for the AnomalyDetector.

No live Anthropic API calls — Haiku responses are mocked.
"""
from __future__ import annotations

import json
import time
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from agents.agent1_ingestion.anomaly.detector import AnomalyDetector
from agents.agent1_ingestion.schemas.events import (
    EventSource,
    EventType,
    MarketEvent,
)


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------

def make_polymarket_event(spread: float = 0.02, liquidity: float = 0.8) -> MarketEvent:
    return MarketEvent(
        source=EventSource.POLYMARKET,
        event_type=EventType.ORDERBOOK_UPDATE,
        market_id="0xabc",
        data={"spread": spread, "liquidity_score": liquidity},
    )


def make_binance_event(cvd_div: bool = False, absorption: bool = False) -> MarketEvent:
    return MarketEvent(
        source=EventSource.BINANCE,
        event_type=EventType.CVD_UPDATE,
        market_id="BTCUSDT",
        data={
            "cvd_divergence": cvd_div,
            "absorption_signal": absorption,
            "cvd": 100.0,
            "cvd_delta_1m": 5.0,
            "price": 67000.0,
        },
    )


def make_gold_event(change_pct: float = 0.2) -> MarketEvent:
    return MarketEvent(
        source=EventSource.GOLD,
        event_type=EventType.PRICE_TICK,
        market_id="XAU/USD",
        data={"xauusd": 2900.0, "change_pct_24h": change_pct, "source_api": "test"},
    )


def mock_haiku_response(is_anomaly: bool, label: str | None, confidence: float = 0.9) -> MagicMock:
    """Build a mock Anthropic messages response."""
    body = json.dumps({
        "is_anomaly": is_anomaly,
        "label": label,
        "confidence": confidence,
        "reasoning": "test reasoning",
    })
    content_block = MagicMock()
    content_block.text = body
    response = MagicMock()
    response.content = [content_block]
    return response


# ---------------------------------------------------------------------------
# Heuristic pre-filter
# ---------------------------------------------------------------------------

class TestHeuristicPrefilter:
    def setup_method(self):
        self.detector = AnomalyDetector()

    def test_wide_spread_triggers(self):
        ev = make_polymarket_event(spread=0.06)
        assert self.detector._heuristic_prefilter(ev) is True

    def test_normal_spread_no_trigger(self):
        ev = make_polymarket_event(spread=0.02)
        assert self.detector._heuristic_prefilter(ev) is False

    def test_low_liquidity_triggers(self):
        ev = make_polymarket_event(liquidity=0.15)
        assert self.detector._heuristic_prefilter(ev) is True

    def test_cvd_divergence_triggers(self):
        ev = make_binance_event(cvd_div=True)
        assert self.detector._heuristic_prefilter(ev) is True

    def test_absorption_triggers(self):
        ev = make_binance_event(absorption=True)
        assert self.detector._heuristic_prefilter(ev) is True

    def test_normal_binance_no_trigger(self):
        ev = make_binance_event(cvd_div=False, absorption=False)
        assert self.detector._heuristic_prefilter(ev) is False

    def test_gold_large_move_triggers(self):
        ev = make_gold_event(change_pct=1.5)
        assert self.detector._heuristic_prefilter(ev) is True

    def test_gold_small_move_no_trigger(self):
        ev = make_gold_event(change_pct=0.3)
        assert self.detector._heuristic_prefilter(ev) is False


# ---------------------------------------------------------------------------
# Rate limiter
# ---------------------------------------------------------------------------

class TestRateLimiter:
    def setup_method(self):
        self.detector = AnomalyDetector()

    def test_allows_up_to_max(self):
        for _ in range(20):
            assert self.detector._check_rate_limit() is True

    def test_blocks_beyond_max(self):
        for _ in range(20):
            self.detector._check_rate_limit()
        assert self.detector._check_rate_limit() is False

    def test_calls_this_hour_count(self):
        for _ in range(5):
            self.detector._check_rate_limit()
        assert self.detector.calls_this_hour == 5

    def test_old_calls_not_counted(self):
        """Calls older than 3600s should not count in the window."""
        detector = AnomalyDetector()
        old_ts = time.monotonic() - 3601
        detector._call_timestamps.extend([old_ts] * 15)
        # Now 5 more fresh calls should still be allowed (15 old → excluded)
        for _ in range(5):
            assert detector._check_rate_limit() is True
        assert detector.calls_this_hour == 5


# ---------------------------------------------------------------------------
# Full check() flow — mocked Haiku
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
class TestAnomalyDetectorCheck:
    async def test_passes_non_triggering_event_unchanged(self):
        detector = AnomalyDetector()
        ev = make_polymarket_event(spread=0.02, liquidity=0.8)
        result = await detector.check(ev)
        assert result is ev
        assert result.is_anomaly is False

    async def test_haiku_detects_anomaly(self):
        detector = AnomalyDetector()
        ev = make_polymarket_event(spread=0.08)  # triggers heuristic

        mock_resp = mock_haiku_response(is_anomaly=True, label="spread_spike")
        detector._client = MagicMock()
        detector._client.messages = MagicMock()
        detector._client.messages.create = AsyncMock(return_value=mock_resp)

        result = await detector.check(ev)
        assert result.is_anomaly is True
        assert result.anomaly_label == "spread_spike"
        assert result.event_type == EventType.ANOMALY

    async def test_haiku_returns_non_anomaly(self):
        detector = AnomalyDetector()
        ev = make_polymarket_event(spread=0.06)  # triggers heuristic

        mock_resp = mock_haiku_response(is_anomaly=False, label=None, confidence=0.1)
        detector._client = MagicMock()
        detector._client.messages = MagicMock()
        detector._client.messages.create = AsyncMock(return_value=mock_resp)

        result = await detector.check(ev)
        assert result.is_anomaly is False
        assert result is ev  # original event returned unchanged

    async def test_haiku_bad_json_returns_original(self):
        """If Haiku returns invalid JSON, event is returned unchanged."""
        detector = AnomalyDetector()
        ev = make_polymarket_event(spread=0.08)

        bad_content = MagicMock()
        bad_content.text = "not valid json {{{"
        bad_resp = MagicMock()
        bad_resp.content = [bad_content]

        detector._client = MagicMock()
        detector._client.messages = MagicMock()
        detector._client.messages.create = AsyncMock(return_value=bad_resp)

        result = await detector.check(ev)
        assert result is ev
        assert result.is_anomaly is False

    async def test_haiku_api_error_returns_original(self):
        """API errors must not propagate — event returned unchanged."""
        import anthropic

        detector = AnomalyDetector()
        ev = make_polymarket_event(spread=0.08)

        detector._client = MagicMock()
        detector._client.messages = MagicMock()
        detector._client.messages.create = AsyncMock(
            side_effect=anthropic.APIConnectionError(request=MagicMock())
        )

        result = await detector.check(ev)
        assert result is ev
        assert result.is_anomaly is False

    async def test_rate_limit_skips_haiku(self):
        """When rate limited, Haiku is never called even if heuristic fires."""
        detector = AnomalyDetector()
        ev = make_polymarket_event(spread=0.08)

        # Exhaust the rate limit
        for _ in range(20):
            detector._check_rate_limit()

        mock_create = AsyncMock()
        detector._client = MagicMock()
        detector._client.messages = MagicMock()
        detector._client.messages.create = mock_create

        result = await detector.check(ev)
        mock_create.assert_not_called()
        assert result is ev

    async def test_anomaly_event_preserves_original_id(self):
        """The anomaly event must keep the original event_id."""
        detector = AnomalyDetector()
        ev = make_polymarket_event(spread=0.08)

        mock_resp = mock_haiku_response(is_anomaly=True, label="spread_spike")
        detector._client = MagicMock()
        detector._client.messages = MagicMock()
        detector._client.messages.create = AsyncMock(return_value=mock_resp)

        result = await detector.check(ev)
        assert result.event_id == ev.event_id
        assert result.market_id == ev.market_id
