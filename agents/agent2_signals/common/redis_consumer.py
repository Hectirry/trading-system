"""
Redis pub/sub consumer helpers for Agent 2.

Provides async generators that yield parsed dicts from each channel.
On Redis unavailability: logs critical, waits with exponential backoff,
never crashes the caller.
"""
from __future__ import annotations

import asyncio
import json
from typing import AsyncIterator

import redis.asyncio as aioredis
import structlog

logger = structlog.get_logger(__name__)

_MAX_BACKOFF = 60  # seconds


async def _subscribe_channel(
    redis: aioredis.Redis,
    channel: str,
    stop_event: asyncio.Event,
) -> AsyncIterator[dict]:
    """
    Yield parsed message dicts from a Redis pub/sub channel.
    Reconnects automatically on error with exponential backoff.
    """
    backoff = 1
    while not stop_event.is_set():
        pubsub = redis.pubsub()
        try:
            await pubsub.subscribe(channel)
            logger.debug("redis_subscribed", channel=channel)
            backoff = 1  # reset on successful connect

            async for message in pubsub.listen():
                if stop_event.is_set():
                    return
                if message["type"] != "message":
                    continue
                try:
                    yield json.loads(message["data"])
                except json.JSONDecodeError as exc:
                    logger.warning(
                        "redis_message_parse_error",
                        channel=channel,
                        error=str(exc),
                    )
        except Exception as exc:
            logger.critical(
                "redis_consumer_error",
                channel=channel,
                error=str(exc),
                retry_in=backoff,
            )
        finally:
            try:
                await pubsub.unsubscribe(channel)
                await pubsub.aclose()
            except Exception as exc:
                logger.debug("pubsub_cleanup_error", channel=channel, error=str(exc))

        if not stop_event.is_set():
            await asyncio.sleep(min(backoff, _MAX_BACKOFF))
            backoff = min(backoff * 2, _MAX_BACKOFF)


async def consume_orderbook(
    redis: aioredis.Redis,
    stop_event: asyncio.Event,
    channel: str = "polymarket_orderbook",
) -> AsyncIterator[dict]:
    """Yield orderbook update events from the orderbook channel."""
    async for msg in _subscribe_channel(redis, channel, stop_event):
        yield msg


async def consume_cvd_signals(
    redis: aioredis.Redis,
    stop_event: asyncio.Event,
    channel: str = "cvd_signals",
) -> AsyncIterator[dict]:
    """Yield CVD update events from the CVD channel."""
    async for msg in _subscribe_channel(redis, channel, stop_event):
        yield msg
