"""
Tests for Binance CVD tracker.

No live WebSocket connections — tests are fully synchronous
against CVDTracker's state machine.
"""
from __future__ import annotations

import time
from collections import deque
from unittest.mock import patch

import pytest

from agents.agent1_ingestion.binance.cvd import CVDTracker, _today_utc, _now_epoch
from agents.agent1_ingestion.binance.websocket import BinanceWebSocket
from agents.agent1_ingestion.schemas.events import EventSource, EventType


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def make_trade(
    price: float = 67000.0,
    qty: float = 1.0,
    buyer_is_maker: bool = False,
    ts_offset_s: float = 0.0,
) -> dict:
    """Build a minimal Binance trade stream message."""
    return {
        "p": str(price),
        "q": str(qty),
        "m": buyer_is_maker,
        "T": int((time.time() + ts_offset_s) * 1000),
    }


# ---------------------------------------------------------------------------
# CVDTracker — basic accumulation
# ---------------------------------------------------------------------------

class TestCVDAccumulation:
    def setup_method(self):
        self.tracker = CVDTracker("BTCUSDT", absorption_multiplier=3.0)

    def test_initial_state(self):
        assert self.tracker.cvd == 0.0
        assert self.tracker.price == 0.0
        assert self.tracker.cvd_delta_1m == 0.0

    def test_buy_trade_increments_cvd(self):
        """buyer_is_maker=False → buyer aggressor → positive CVD."""
        self.tracker.process_trade(make_trade(qty=2.0, buyer_is_maker=False))
        assert self.tracker.cvd == 2.0

    def test_sell_trade_decrements_cvd(self):
        """buyer_is_maker=True → seller aggressor → negative CVD."""
        self.tracker.process_trade(make_trade(qty=1.5, buyer_is_maker=True))
        assert self.tracker.cvd == -1.5

    def test_mixed_trades_net_cvd(self):
        self.tracker.process_trade(make_trade(qty=3.0, buyer_is_maker=False))
        self.tracker.process_trade(make_trade(qty=1.0, buyer_is_maker=True))
        assert self.tracker.cvd == pytest.approx(2.0, abs=1e-9)

    def test_price_updated(self):
        self.tracker.process_trade(make_trade(price=68000.0, qty=1.0, buyer_is_maker=False))
        assert self.tracker.price == 68000.0

    def test_bad_message_ignored(self):
        """Malformed messages must not raise and must not mutate state."""
        self.tracker.process_trade({"bad": "data"})
        assert self.tracker.cvd == 0.0

    def test_missing_key_ignored(self):
        self.tracker.process_trade({"p": "67000", "q": "1.0"})  # missing 'm' and 'T'
        assert self.tracker.cvd == 0.0


# ---------------------------------------------------------------------------
# CVDTracker — cvd_delta_1m
# ---------------------------------------------------------------------------

class TestCVDDelta1m:
    def setup_method(self):
        self.tracker = CVDTracker("BTCUSDT")

    def test_delta_includes_recent_trades(self):
        self.tracker.process_trade(make_trade(qty=2.0, buyer_is_maker=False, ts_offset_s=0))
        self.tracker.process_trade(make_trade(qty=1.0, buyer_is_maker=True, ts_offset_s=-10))
        delta = self.tracker.cvd_delta_1m
        assert delta == pytest.approx(1.0, abs=1e-9)

    def test_delta_excludes_old_trades(self):
        """Trades older than 60s should not count in delta_1m."""
        self.tracker.process_trade(
            make_trade(qty=5.0, buyer_is_maker=False, ts_offset_s=-120)  # 2 min ago
        )
        self.tracker.process_trade(
            make_trade(qty=1.0, buyer_is_maker=False, ts_offset_s=-10)   # 10s ago
        )
        delta = self.tracker.cvd_delta_1m
        assert delta == pytest.approx(1.0, abs=1e-9)


# ---------------------------------------------------------------------------
# CVDTracker — absorption signal
# ---------------------------------------------------------------------------

class TestAbsorptionSignal:
    def setup_method(self):
        self.tracker = CVDTracker("BTCUSDT", absorption_multiplier=3.0)

    def test_no_signal_below_threshold(self):
        for _ in range(20):
            self.tracker.process_trade(make_trade(qty=1.0, buyer_is_maker=False))
        assert self.tracker.absorption_signal is False

    def test_signal_on_large_trade(self):
        """After filling history with small trades, a 4× trade triggers absorption."""
        for _ in range(20):
            self.tracker.process_trade(make_trade(qty=1.0, buyer_is_maker=False))
        # Large trade: 4× mean = 4.0 (multiplier is 3.0, so 4.0 > 3 × 1.0)
        self.tracker.process_trade(make_trade(qty=4.0, buyer_is_maker=False))
        assert self.tracker.absorption_signal is True

    def test_no_signal_with_fewer_than_10_trades(self):
        for _ in range(9):
            self.tracker.process_trade(make_trade(qty=100.0, buyer_is_maker=False))
        # Even with huge volume, need 10 trades minimum
        assert self.tracker.absorption_signal is False


# ---------------------------------------------------------------------------
# CVDTracker — daily reset
# ---------------------------------------------------------------------------

class TestDailyReset:
    def test_reset_on_date_change(self):
        tracker = CVDTracker("BTCUSDT")
        tracker.process_trade(make_trade(qty=5.0, buyer_is_maker=False))
        assert tracker.cvd == 5.0

        # Simulate date change
        with patch(
            "agents.agent1_ingestion.binance.cvd._today_utc",
            return_value="2099-01-02",  # future date
        ):
            tracker.process_trade(make_trade(qty=1.0, buyer_is_maker=False))

        # CVD should have reset; only the trade after reset counts
        assert tracker.cvd == pytest.approx(1.0, abs=1e-9)


# ---------------------------------------------------------------------------
# CVDTracker — snapshot
# ---------------------------------------------------------------------------

class TestSnapshot:
    def test_snapshot_keys(self):
        tracker = CVDTracker("ETHUSDT")
        tracker.process_trade(make_trade(qty=1.0, buyer_is_maker=False))
        snap = tracker.snapshot()
        assert set(snap.keys()) == {
            "symbol", "cvd", "cvd_delta_1m", "price",
            "cvd_divergence", "absorption_signal",
        }
        assert snap["symbol"] == "ETHUSDT"


# ---------------------------------------------------------------------------
# BinanceWebSocket — initialization
# ---------------------------------------------------------------------------

class TestBinanceWebSocketInit:
    def test_trackers_created_per_symbol(self):
        with patch.dict(
            "os.environ",
            {"BINANCE_SYMBOLS": "BTCUSDT,ETHUSDT,SOLUSDT"},
        ):
            from config.settings import get_settings
            get_settings.cache_clear()
            ws = BinanceWebSocket()
            assert set(ws._trackers.keys()) == {"BTCUSDT", "ETHUSDT", "SOLUSDT"}
            get_settings.cache_clear()

    def test_history_deque_maxlen(self):
        ws = BinanceWebSocket()
        assert ws._history.maxlen == 1000

    def test_get_tracker(self):
        ws = BinanceWebSocket()
        t = ws.get_tracker("BTCUSDT")
        assert t is not None
        assert t.symbol == "BTCUSDT"

    def test_get_tracker_unknown(self):
        ws = BinanceWebSocket()
        assert ws.get_tracker("UNKNOWN") is None
