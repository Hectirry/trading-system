"""
Anomaly detector powered by Claude Haiku 4.5.

Rate-limited to ANOMALY_MAX_CALLS_PER_HOUR (default 20) to control cost.
Calls are only made for events that pass a heuristic pre-filter, keeping
the LLM as a second-pass validator, not a real-time classifier.

Haiku call contract:
  - Input:  JSON snapshot of the event + recent context window
  - Output: JSON with keys: is_anomaly (bool), label (str|null), confidence (float)

The response is parsed strictly; any parse failure is logged and treated
as non-anomaly (fail-safe).
"""
from __future__ import annotations

import asyncio
import json
import time
from collections import deque
from typing import Any

import anthropic
import structlog

from agents.agent1_ingestion.schemas.events import (
    EventSource,
    EventType,
    MarketEvent,
)
from config.settings import get_settings

logger = structlog.get_logger(__name__)

_SYSTEM_PROMPT = """\
You are a quantitative trading anomaly detector specializing in prediction markets.

You will receive a JSON snapshot of a market event and recent context.
Your task is to classify whether this event is anomalous.

Anomaly categories to detect:
- "spread_spike": abnormal bid-ask spread widening (>5% on a binary market)
- "volume_surge": sudden volume 3x+ above recent baseline
- "cvd_divergence": price and cumulative volume delta moving in opposite directions
- "absorption": large orders absorbed without price movement
- "price_dislocation": mid-price deviating sharply from fair value
- "liquidity_collapse": orderbook depth drops >50% suddenly
- "gold_geopolitical": XAU/USD moves >1% in 60s (geopolitical signal)

Respond with ONLY valid JSON, no markdown, no explanation:
{
  "is_anomaly": true or false,
  "label": "category_name or null",
  "confidence": 0.0 to 1.0,
  "reasoning": "one sentence"
}
"""

_USER_TEMPLATE = """\
Current event:
{event_json}

Recent context (last {n_context} events, same market):
{context_json}

Classify this event.
"""


class AnomalyDetector:
    """
    Wraps Claude Haiku to classify market events as anomalous or normal.

    Rate limiting:
        Maintains a sliding window deque of call timestamps.
        If max_calls_per_hour would be exceeded, skips the LLM call
        and returns the event unchanged.

    Heuristic pre-filter:
        Calls the LLM only if at least one heuristic signal fires,
        to avoid burning quota on routine events.

    Usage:
        detector = AnomalyDetector()
        enriched = await detector.check(event, context=recent_events)
    """

    def __init__(self) -> None:
        self._settings = get_settings()
        self._client = anthropic.AsyncAnthropic(
            api_key=self._settings.anthropic_api_key or None,
        )
        self._call_timestamps: deque[float] = deque(maxlen=1000)
        self._max_per_hour = self._settings.anomaly_max_calls_per_hour
        self._model = self._settings.anomaly_model

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    async def check(
        self,
        event: MarketEvent,
        context: list[MarketEvent] | None = None,
    ) -> MarketEvent:
        """
        Check an event for anomalies using Claude Haiku.

        Returns the original event unchanged if:
        - No heuristic signals fire
        - Rate limit would be exceeded
        - Haiku call fails
        - Response cannot be parsed

        Args:
            event: The market event to evaluate.
            context: Optional list of recent events for the same market.

        Returns:
            The event, possibly with is_anomaly=True and anomaly_label set.
        """
        if not self._heuristic_prefilter(event):
            return event

        if not self._check_rate_limit():
            logger.warning(
                "anomaly_rate_limit_exceeded",
                max_per_hour=self._max_per_hour,
                market_id=event.market_id,
            )
            return event

        return await self._call_haiku(event, context or [])

    # ------------------------------------------------------------------
    # Heuristic pre-filter
    # ------------------------------------------------------------------

    def _heuristic_prefilter(self, event: MarketEvent) -> bool:
        """
        Fast in-process check before spending an LLM call.

        Returns True if at least one signal warrants deeper inspection.
        """
        data = event.data
        source = event.source

        if source == EventSource.POLYMARKET or source == "polymarket":
            spread = data.get("spread", 0)
            liquidity = data.get("liquidity_score", 1)
            if spread > 0.05:        # spread > 5%
                return True
            if liquidity < 0.20:     # very illiquid
                return True

        if source == EventSource.BINANCE or source == "binance":
            if data.get("cvd_divergence"):
                return True
            if data.get("absorption_signal"):
                return True

        if source == EventSource.GOLD or source == "gold":
            change_pct = abs(data.get("change_pct_24h", 0))
            if change_pct > 1.0:     # >1% move as geopolitical signal
                return True

        return False

    # ------------------------------------------------------------------
    # Rate limiter
    # ------------------------------------------------------------------

    def _check_rate_limit(self) -> bool:
        """
        Return True if a Haiku call is allowed under the hourly cap.

        Uses a sliding window: counts timestamps in the last 3600 seconds.
        Records the new call timestamp if allowed.
        """
        now = time.monotonic()
        window_start = now - 3600.0

        # Prune old entries
        while self._call_timestamps and self._call_timestamps[0] < window_start:
            self._call_timestamps.popleft()

        if len(self._call_timestamps) >= self._max_per_hour:
            return False

        self._call_timestamps.append(now)
        return True

    @property
    def calls_this_hour(self) -> int:
        """Number of Haiku calls made in the current 1-hour sliding window."""
        now = time.monotonic()
        window_start = now - 3600.0
        return sum(1 for ts in self._call_timestamps if ts >= window_start)

    # ------------------------------------------------------------------
    # LLM call
    # ------------------------------------------------------------------

    async def _call_haiku(
        self,
        event: MarketEvent,
        context: list[MarketEvent],
    ) -> MarketEvent:
        """
        Call Claude Haiku and parse the JSON response.

        On any failure (network, parse error, unexpected schema),
        returns the original event unchanged.
        """
        event_json = json.dumps(event.to_redis_dict(), indent=2)
        context_json = json.dumps(
            [e.to_redis_dict() for e in context[-5:]],  # last 5 context events
            indent=2,
        )
        user_msg = _USER_TEMPLATE.format(
            event_json=event_json,
            n_context=min(len(context), 5),
            context_json=context_json,
        )

        log = logger.bind(
            event_id=event.event_id,
            market_id=event.market_id,
            model=self._model,
        )
        log.info("anomaly_haiku_call")

        try:
            response = await self._client.messages.create(
                model=self._model,
                max_tokens=256,
                system=_SYSTEM_PROMPT,
                messages=[{"role": "user", "content": user_msg}],
            )
            raw_text: str = response.content[0].text.strip()
            result: dict[str, Any] = json.loads(raw_text)
        except json.JSONDecodeError as exc:
            log.error("anomaly_haiku_bad_json", error=str(exc))
            return event
        except anthropic.APIError as exc:
            log.error("anomaly_haiku_api_error", error=str(exc))
            return event
        except Exception as exc:
            log.error("anomaly_haiku_unexpected_error", error=str(exc))
            return event

        is_anomaly: bool = bool(result.get("is_anomaly", False))
        label: str | None = result.get("label") or None
        confidence: float = float(result.get("confidence", 0.0))
        reasoning: str = result.get("reasoning", "")

        log.info(
            "anomaly_haiku_result",
            is_anomaly=is_anomaly,
            label=label,
            confidence=confidence,
            reasoning=reasoning,
        )

        if not is_anomaly:
            return event

        # Build annotated copy
        return MarketEvent(
            event_id=event.event_id,
            timestamp=event.timestamp,
            source=event.source,
            event_type=EventType.ANOMALY,
            market_id=event.market_id,
            data=event.data,
            is_anomaly=True,
            anomaly_label=label,
        )
