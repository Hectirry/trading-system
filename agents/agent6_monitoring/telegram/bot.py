"""
Telegram bot sender for Agent 6.

Sends messages via Telegram Bot API using aiohttp (no external telegram lib
dependency needed — just HTTP POST to the Bot API endpoint).

If TELEGRAM_BOT_TOKEN or TELEGRAM_CHAT_ID are missing/empty:
  - Logs the message at INFO level instead (silent degradation)
  - Never crashes

Rate limiting: Telegram allows ~30 messages/second; we self-limit to avoid
flooding by queuing messages through a small async queue.
"""
from __future__ import annotations

import asyncio
from datetime import datetime, timezone
from typing import Any

import structlog

logger = structlog.get_logger(__name__)

TELEGRAM_API_BASE = "https://api.telegram.org/bot{token}/sendMessage"
_SEND_TIMEOUT_S = 10
_MAX_MESSAGE_LEN = 4096  # Telegram hard limit


class TelegramBot:
    """
    Async Telegram message sender.

    Uses a simple fire-and-forget approach: messages are placed in an
    internal queue and sent sequentially to respect rate limits.
    """

    def __init__(
        self,
        token: str,
        chat_id: str,
        http_session: Any = None,   # aiohttp.ClientSession, injected
        enabled: bool = True,
    ) -> None:
        self._token = token
        self._chat_id = chat_id
        self._session = http_session
        self._enabled = enabled and bool(token) and bool(chat_id)
        self._queue: asyncio.Queue[str] = asyncio.Queue(maxsize=100)
        self._sent_count = 0
        self._failed_count = 0

        if not self._enabled:
            logger.warning(
                "telegram_disabled",
                reason="missing token or chat_id — messages will be logged only",
            )

    # ------------------------------------------------------------------
    # Public
    # ------------------------------------------------------------------

    async def send(self, text: str) -> None:
        """
        Enqueue a message for sending.
        Truncates to Telegram max length.
        Falls back to logging if Telegram is disabled or queue is full.
        """
        text = text[:_MAX_MESSAGE_LEN]
        if not self._enabled:
            logger.info("telegram_message_logged", message=text[:120])
            return
        try:
            self._queue.put_nowait(text)
        except asyncio.QueueFull:
            logger.warning("telegram_queue_full", message=text[:80])
            logger.info("telegram_message_logged", message=text[:120])

    async def run_sender(self, stop_event: asyncio.Event) -> None:
        """
        Background loop that drains the message queue.
        Run this with asyncio.create_task().
        """
        while not stop_event.is_set() or not self._queue.empty():
            try:
                text = await asyncio.wait_for(self._queue.get(), timeout=1.0)
            except asyncio.TimeoutError:
                continue
            await self._send_now(text)
            self._queue.task_done()

    async def send_now(self, text: str) -> bool:
        """
        Send immediately (bypasses queue). Used for startup/shutdown messages.
        Returns True on success.
        """
        text = text[:_MAX_MESSAGE_LEN]
        if not self._enabled:
            logger.info("telegram_message_logged", message=text[:120])
            return True
        return await self._send_now(text)

    @property
    def stats(self) -> dict:
        return {"sent": self._sent_count, "failed": self._failed_count}

    # ------------------------------------------------------------------
    # Internal
    # ------------------------------------------------------------------

    async def _send_now(self, text: str) -> bool:
        if self._session is None:
            logger.warning("telegram_no_session", message=text[:80])
            return False

        url = TELEGRAM_API_BASE.format(token=self._token)
        payload = {
            "chat_id": self._chat_id,
            "text": text,
            "parse_mode": "HTML",
        }
        try:
            async with self._session.post(
                url, json=payload, timeout=_SEND_TIMEOUT_S
            ) as resp:
                if resp.status == 200:
                    self._sent_count += 1
                    logger.debug("telegram_sent", chars=len(text))
                    return True
                body = await resp.text()
                logger.error(
                    "telegram_send_failed",
                    status=resp.status,
                    body=body[:200],
                )
                self._failed_count += 1
                return False
        except Exception as exc:
            logger.error("telegram_send_error", error=str(exc))
            self._failed_count += 1
            return False
