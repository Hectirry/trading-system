from __future__ import annotations

import asyncio
import json
import os
from datetime import datetime, timezone

import redis.asyncio as aioredis
import structlog

logger = structlog.get_logger(__name__)


DEFAULT_CHANNELS = [
    "polymarket_orderbook",
    "pending_signals",
    "approved_signals",
    "rejected_signals",
    "execution_results",
]


async def record_channels(
    redis_client: aioredis.Redis,
    output_path: str,
    channels: list[str] | None,
    duration_seconds: int,
) -> dict:
    selected = channels or DEFAULT_CHANNELS
    os.makedirs(os.path.dirname(output_path) or ".", exist_ok=True)
    written = 0

    pubsub = redis_client.pubsub()
    await pubsub.subscribe(*selected)
    logger.info("agent7_recording_started", output_path=output_path, channels=selected)

    deadline = asyncio.get_running_loop().time() + float(duration_seconds)

    try:
        with open(output_path, "a", encoding="utf-8") as f:
            while asyncio.get_running_loop().time() < deadline:
                msg = await pubsub.get_message(ignore_subscribe_messages=True, timeout=1.0)
                if not msg:
                    await asyncio.sleep(0.01)
                    continue

                channel = msg["channel"]
                raw = msg["data"]
                channel_s = (
                    channel.decode("utf-8", errors="ignore")
                    if isinstance(channel, bytes) else str(channel)
                )
                raw_s = raw.decode("utf-8", errors="ignore") if isinstance(raw, bytes) else str(raw)

                try:
                    payload = json.loads(raw_s)
                except Exception:
                    payload = {"_raw": raw_s}

                envelope = {
                    "recorded_at": datetime.now(timezone.utc).isoformat(),
                    "channel": channel_s,
                    "payload": payload,
                }
                f.write(json.dumps(envelope, ensure_ascii=True) + "\n")
                written += 1
    finally:
        await pubsub.unsubscribe(*selected)
        await pubsub.aclose()

    logger.info("agent7_recording_done", output_path=output_path, messages=written)
    return {"output_path": output_path, "messages": written, "channels": selected}

