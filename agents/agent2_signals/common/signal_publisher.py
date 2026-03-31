"""
Signal publisher for Agent 2.

Serializes SignalIn objects to JSON and publishes them to Redis
channel 'pending_signals' for Agent 3 consumption.
"""
from __future__ import annotations

import redis.asyncio as aioredis
import structlog

from agents.agent3_risk.schemas.signals import SignalIn

logger = structlog.get_logger(__name__)


class SignalPublisher:
    """Publishes SignalIn instances to the pending_signals Redis channel."""

    CHANNEL = "pending_signals"

    def __init__(self, redis: aioredis.Redis) -> None:
        self._redis = redis
        self._published = 0

    async def publish(self, signal: SignalIn) -> None:
        """Serialize and publish one signal. Logs on error but does not raise."""
        try:
            await self._redis.publish(self.CHANNEL, signal.to_json())
            self._published += 1
            logger.info(
                "signal_published",
                signal_id=signal.signal_id,
                tipo=signal.tipo,
                market_id=signal.market_id[:16],
                score=round(signal.score, 3),
                direccion=signal.direccion,
            )
        except Exception as exc:
            logger.error(
                "signal_publish_error",
                signal_id=signal.signal_id,
                error=str(exc),
            )

    @property
    def published_count(self) -> int:
        return self._published
