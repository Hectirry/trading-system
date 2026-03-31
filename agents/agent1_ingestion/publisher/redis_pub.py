"""
Async Redis publisher for MarketEvent messages.

Publishes to pub/sub channels and stores a JSON hash with TTL
so late-joining consumers can inspect recent events.
"""
from __future__ import annotations

import json
from typing import TYPE_CHECKING

import redis.asyncio as aioredis
import structlog

from agents.agent1_ingestion.schemas.events import EventType, MarketEvent
from config.settings import Settings, get_settings

if TYPE_CHECKING:
    pass

logger = structlog.get_logger(__name__)

# Mapping from event type to the primary channel it should be published to.
_CHANNEL_BY_EVENT_TYPE: dict[str, str] = {
    EventType.ORDERBOOK_UPDATE: "redis_channel_orderbook",
    EventType.CVD_UPDATE: "redis_channel_cvd",
    EventType.PRICE_TICK: "redis_channel_gold",
    EventType.ANOMALY: "redis_channel_anomalies",
    EventType.TRADE: "redis_channel_market_events",
}


class RedisPublisher:
    """
    Async wrapper around redis.asyncio for publishing MarketEvent objects.

    Usage:
        pub = await RedisPublisher.create()
        await pub.publish(event)
        await pub.close()

    All events are also published to the canonical `market_events` channel
    so any agent can subscribe to a single firehose.
    """

    def __init__(self, client: aioredis.Redis, settings: Settings) -> None:
        self._redis = client
        self._settings = settings

    # ------------------------------------------------------------------
    # Factory
    # ------------------------------------------------------------------

    @classmethod
    async def create(cls, settings: Settings | None = None) -> "RedisPublisher":
        """
        Create and return a connected RedisPublisher.

        Args:
            settings: Optional Settings override; defaults to get_settings().
        """
        cfg = settings or get_settings()
        client = aioredis.Redis(
            host=cfg.redis_host,
            port=cfg.redis_port,
            db=cfg.redis_db,
            password=cfg.redis_password or None,
            decode_responses=True,
        )
        # Verify connectivity at startup
        await client.ping()
        logger.info(
            "redis_publisher_connected",
            host=cfg.redis_host,
            port=cfg.redis_port,
        )
        return cls(client, cfg)

    # ------------------------------------------------------------------
    # Publishing
    # ------------------------------------------------------------------

    async def publish(self, event: MarketEvent) -> None:
        """
        Publish a MarketEvent to Redis.

        Steps:
        1. Serialize to JSON.
        2. Publish to the type-specific channel.
        3. Publish to the `market_events` firehose channel.
        4. Store as a Redis hash with TTL for late-joining consumers.

        Args:
            event: The MarketEvent to publish.
        """
        payload = json.dumps(event.to_redis_dict())
        cfg = self._settings

        # Determine type-specific channel
        type_specific_attr = _CHANNEL_BY_EVENT_TYPE.get(
            event.event_type, "redis_channel_market_events"
        )
        type_channel: str = getattr(cfg, type_specific_attr)
        firehose_channel: str = cfg.redis_channel_market_events

        pipe = self._redis.pipeline()

        # Pub/sub publishes
        pipe.publish(type_channel, payload)
        if type_channel != firehose_channel:
            pipe.publish(firehose_channel, payload)

        # Hash storage for inspection / late consumers
        hash_key = f"event:{event.event_id}"
        pipe.hset(hash_key, mapping=event.to_redis_dict())  # type: ignore[arg-type]
        pipe.expire(hash_key, cfg.redis_ttl_seconds)

        await pipe.execute()

        log = logger.bind(
            event_id=event.event_id,
            source=event.source,
            event_type=event.event_type,
            market_id=event.market_id,
            channel=type_channel,
            is_anomaly=event.is_anomaly,
        )
        if event.is_anomaly:
            log.warning("anomaly_published", anomaly_label=event.anomaly_label)
        else:
            log.debug("event_published")

    # ------------------------------------------------------------------
    # Lifecycle
    # ------------------------------------------------------------------

    async def close(self) -> None:
        """Close the underlying Redis connection."""
        await self._redis.aclose()
        logger.info("redis_publisher_closed")

    async def __aenter__(self) -> "RedisPublisher":
        return self

    async def __aexit__(self, *_: object) -> None:
        await self.close()
