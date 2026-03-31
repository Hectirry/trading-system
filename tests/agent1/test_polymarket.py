"""
Tests for Polymarket CLOB client and WebSocket parser.

No live network calls — all HTTP and WS interactions are mocked.
"""
from __future__ import annotations

import json
import pytest
from unittest.mock import AsyncMock, MagicMock, patch

from agents.agent1_ingestion.polymarket.clob_client import (
    CLOBClient,
    _compute_liquidity_score,
)
from agents.agent1_ingestion.polymarket.websocket import PolymarketWebSocket
from agents.agent1_ingestion.schemas.events import EventType, EventSource


# ---------------------------------------------------------------------------
# _compute_liquidity_score
# ---------------------------------------------------------------------------

class TestLiquidityScore:
    def test_high_volume_tight_spread(self):
        score = _compute_liquidity_score(
            yes_volume=8000, no_volume=6000, spread=0.01, min_liquidity=5000
        )
        assert 0.7 <= score <= 1.0

    def test_zero_volume(self):
        score = _compute_liquidity_score(
            yes_volume=0, no_volume=0, spread=0.05, min_liquidity=5000
        )
        assert score == 0.0

    def test_wide_spread_penalty(self):
        score_tight = _compute_liquidity_score(8000, 6000, 0.01, 5000)
        score_wide  = _compute_liquidity_score(8000, 6000, 0.09, 5000)
        assert score_tight > score_wide

    def test_output_range(self):
        for spread in [0.0, 0.05, 0.10, 0.50]:
            score = _compute_liquidity_score(10000, 10000, spread, 5000)
            assert 0.0 <= score <= 1.0


# ---------------------------------------------------------------------------
# CLOBClient._parse_book
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
class TestCLOBClientParseBook:
    async def test_valid_book(self):
        async with CLOBClient() as client:
            log = MagicMock()
            data = {
                "bids": [{"price": "0.62", "size": "1000"}],
                "asks": [{"price": "0.64", "size": "2000"}],
                "volume": "8000",
            }
            ev = client._parse_book("0xtest", data, log)
            assert ev is not None
            assert ev.event_type == EventType.ORDERBOOK_UPDATE
            assert ev.source == EventSource.POLYMARKET
            assert ev.data["yes_best_bid"] == 0.62
            assert ev.data["yes_best_ask"] == 0.64
            assert ev.data["no_best_bid"] == pytest.approx(1 - 0.64, abs=1e-6)
            assert ev.data["no_best_ask"] == pytest.approx(1 - 0.62, abs=1e-6)
            assert ev.data["spread"] == pytest.approx(0.02, abs=1e-6)
            assert ev.data["mid_price"] == pytest.approx(0.63, abs=1e-6)

    async def test_empty_bids(self):
        async with CLOBClient() as client:
            log = MagicMock()
            data = {"bids": [], "asks": [{"price": "0.64", "size": "100"}], "volume": "0"}
            ev = client._parse_book("0xtest", data, log)
            assert ev is None

    async def test_empty_asks(self):
        async with CLOBClient() as client:
            log = MagicMock()
            data = {"bids": [{"price": "0.62", "size": "100"}], "asks": [], "volume": "0"}
            ev = client._parse_book("0xtest", data, log)
            assert ev is None

    async def test_malformed_price(self):
        async with CLOBClient() as client:
            log = MagicMock()
            data = {
                "bids": [{"price": "not_a_float", "size": "100"}],
                "asks": [{"price": "0.64", "size": "100"}],
                "volume": "0",
            }
            ev = client._parse_book("0xtest", data, log)
            assert ev is None


@pytest.mark.asyncio
class TestCLOBClientFetchOrderbook:
    async def test_http_success(self):
        """Mock httpx response and verify full fetch_orderbook path."""
        mock_response = MagicMock()
        mock_response.status_code = 200
        mock_response.raise_for_status = MagicMock()
        mock_response.json.return_value = {
            "bids": [{"price": "0.55", "size": "500"}],
            "asks": [{"price": "0.57", "size": "600"}],
            "volume": "12000",
        }

        async with CLOBClient() as client:
            client._http = AsyncMock()
            client._http.get = AsyncMock(return_value=mock_response)
            ev = await client.fetch_orderbook("0xmarket1")

        assert ev is not None
        assert ev.market_id == "0xmarket1"
        assert ev.data["mid_price"] == pytest.approx(0.56, abs=1e-6)

    async def test_http_error_returns_none(self):
        """Network error should return None, not raise."""
        import httpx

        async with CLOBClient() as client:
            client._http = AsyncMock()
            client._http.get = AsyncMock(side_effect=httpx.ConnectError("timeout"))
            ev = await client.fetch_orderbook("0xmarket1")

        assert ev is None


# ---------------------------------------------------------------------------
# PolymarketWebSocket._parse_message
# ---------------------------------------------------------------------------

class TestPolymarketWebSocketParser:
    def setup_method(self):
        self.ws = PolymarketWebSocket()

    def _book_msg(self, market_id: str = "0xabc", spread_width: float = 0.02) -> dict:
        bid = round(0.60, 6)
        ask = round(0.60 + spread_width, 6)
        return {
            "event_type": "book",
            "asset_id": market_id,
            "bids": [{"price": str(bid), "size": "1000"}],
            "asks": [{"price": str(ask), "size": "1000"}],
            "volume": "10000",
        }

    def test_book_event_parsed(self):
        ev = self.ws._parse_message(self._book_msg())
        assert ev is not None
        assert ev.event_type == EventType.ORDERBOOK_UPDATE
        assert ev.market_id == "0xabc"

    def test_price_change_parsed(self):
        msg = self._book_msg()
        msg["event_type"] = "price_change"
        ev = self.ws._parse_message(msg)
        assert ev is not None

    def test_price_change_batch_without_root_market_id_parsed(self):
        msg = {
            "event_type": "price_change",
            "market": "0xmarket-parent",
            "price_changes": [
                {
                    "asset_id": "0xasset-1",
                    "best_bid": "0.48",
                    "best_ask": "0.50",
                    "size": "3962",
                },
                {
                    "asset_id": "0xasset-2",
                    "best_bid": "0.50",
                    "best_ask": "0.52",
                    "size": "3962",
                },
            ],
        }
        ev = self.ws._parse_message(msg)
        assert ev is not None
        assert ev.market_id == "0xasset-1"
        assert ev.event_type == EventType.ORDERBOOK_UPDATE

    def test_heartbeat_returns_none(self):
        ev = self.ws._parse_message({"event_type": "heartbeat"})
        assert ev is None

    def test_missing_market_id_returns_none(self):
        msg = self._book_msg()
        del msg["asset_id"]
        ev = self.ws._parse_message(msg)
        assert ev is None

    def test_empty_book_returns_none(self):
        msg = self._book_msg()
        msg["bids"] = []
        ev = self.ws._parse_message(msg)
        assert ev is None

    def test_correct_no_prices(self):
        msg = self._book_msg(spread_width=0.02)
        ev = self.ws._parse_message(msg)
        assert ev is not None
        yes_bid = ev.data["yes_best_bid"]
        yes_ask = ev.data["yes_best_ask"]
        assert ev.data["no_best_bid"] == pytest.approx(1 - yes_ask, abs=1e-6)
        assert ev.data["no_best_ask"] == pytest.approx(1 - yes_bid, abs=1e-6)

    def test_liquidity_score_in_range(self):
        ev = self.ws._parse_message(self._book_msg())
        assert ev is not None
        assert 0.0 <= ev.data["liquidity_score"] <= 1.0
