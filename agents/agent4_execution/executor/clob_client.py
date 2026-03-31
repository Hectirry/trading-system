"""
Polymarket CLOB client wrapper for Agent 4.

Wraps py-clob-client (synchronous) behind asyncio.to_thread so the event
loop never blocks. All network calls have a 3-attempt exponential-backoff
retry. Raises ExecutionError after exhausting retries.

Auth levels (Polymarket):
  Level 1: API key/secret/passphrase — required for reading private endpoints
  Level 2: + private key — required for placing and cancelling orders

In DRY_RUN mode, no ClobClient is created and all mutating methods are no-ops.
"""
from __future__ import annotations

import asyncio
import time
from typing import Any

import structlog

logger = structlog.get_logger(__name__)

_RETRY_DELAYS = (1.0, 2.0, 4.0)


class ExecutionError(Exception):
    """Raised when an order operation fails after all retries."""


class PolymarketCLOBClient:
    """
    Async wrapper around py-clob-client's synchronous ClobClient.

    In dry_run=True mode:
      - No ClobClient is instantiated (no credentials needed)
      - place_limit_order returns a fake order_id
      - cancel_order returns True immediately
      - get_current_price returns the last known price from orderbook cache
    """

    def __init__(
        self,
        host: str,
        chain_id: int,
        private_key: str,
        api_key: str,
        api_secret: str,
        api_passphrase: str,
        dry_run: bool = True,
    ) -> None:
        self._host = host
        self._chain_id = chain_id
        self._private_key = private_key
        self._api_key = api_key
        self._api_secret = api_secret
        self._api_passphrase = api_passphrase
        self._dry_run = dry_run
        self._client: Any = None  # lazy init on first live call

    # ------------------------------------------------------------------
    # Lifecycle
    # ------------------------------------------------------------------

    def _get_client(self) -> Any:
        """Lazy-initialize the synchronous ClobClient (only for live mode)."""
        if self._client is not None:
            return self._client
        from py_clob_client.client import ClobClient
        from py_clob_client.clob_types import ApiCreds
        creds = ApiCreds(
            api_key=self._api_key,
            api_secret=self._api_secret,
            api_passphrase=self._api_passphrase,
        )
        self._client = ClobClient(
            host=self._host,
            chain_id=self._chain_id,
            key=self._private_key,
            creds=creds,
            signature_type=0,
        )
        return self._client

    # ------------------------------------------------------------------
    # Helpers
    # ------------------------------------------------------------------

    async def _run_sync(self, fn, *args, **kwargs) -> Any:
        """Run a sync callable in a thread pool."""
        return await asyncio.to_thread(fn, *args, **kwargs)

    async def _with_retry(self, fn, *args, **kwargs) -> Any:
        """Retry up to 3 times with exponential backoff."""
        last_exc: Exception | None = None
        for attempt, delay in enumerate(_RETRY_DELAYS, start=1):
            try:
                return await self._run_sync(fn, *args, **kwargs)
            except Exception as exc:
                last_exc = exc
                logger.warning(
                    "clob_retry",
                    attempt=attempt,
                    delay=delay,
                    error=str(exc),
                )
                if attempt < len(_RETRY_DELAYS):
                    await asyncio.sleep(delay)
        raise ExecutionError(
            f"CLOB call failed after {len(_RETRY_DELAYS)} retries: {last_exc}"
        ) from last_exc

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    async def place_limit_order(
        self,
        token_id: str,
        side: str,          # "BUY" or "SELL"
        price: float,       # 0.0–1.0
        size: float,        # USDC amount
        ttl_seconds: int = 300,
    ) -> dict:
        """
        Place a GTC limit order on Polymarket CLOB.

        Returns dict with at least {"orderID": str, "status": str}.
        In dry_run mode returns {"orderID": "dry-<token>", "status": "dry_run"}.
        """
        if self._dry_run:
            fake_id = f"dry-{token_id[:8]}-{int(time.time())}"
            logger.info(
                "dry_run_order_placed",
                token_id=token_id[:16],
                side=side,
                price=price,
                size=size,
            )
            return {"orderID": fake_id, "status": "dry_run"}

        from py_clob_client.clob_types import OrderArgs, OrderType

        order_args = OrderArgs(
            token_id=token_id,
            price=price,
            size=size,
            side=side,
        )

        def _place():
            client = self._get_client()
            return client.create_and_post_order(order_args)

        result = await self._with_retry(_place)
        logger.info(
            "live_order_placed",
            token_id=token_id[:16],
            side=side,
            price=price,
            size=size,
            order_id=result.get("orderID", "?"),
        )
        return result

    async def cancel_order(self, order_id: str) -> bool:
        """Cancel a pending order. Returns True on success."""
        if self._dry_run or order_id.startswith("dry-"):
            logger.info("dry_run_order_cancelled", order_id=order_id)
            return True

        def _cancel():
            return self._get_client().cancel(order_id)

        try:
            await self._with_retry(_cancel)
            logger.info("live_order_cancelled", order_id=order_id)
            return True
        except ExecutionError as exc:
            logger.error("cancel_order_failed", order_id=order_id, error=str(exc))
            return False

    async def get_order_status(
        self,
        order_id: str,
        timeout_s: float = 300.0,
        poll_interval_s: float = 5.0,
    ) -> dict:
        """
        Poll order status until filled, cancelled, or timeout.

        Returns final order dict. Status field values from Polymarket:
        "live", "matched", "delayed", "unmatched", "cancelled"
        """
        if self._dry_run or order_id.startswith("dry-"):
            return {"orderID": order_id, "status": "matched", "size_matched": "1"}

        deadline = time.monotonic() + timeout_s
        while time.monotonic() < deadline:
            def _get():
                return self._get_client().get_order(order_id)

            try:
                order = await self._with_retry(_get)
                status = order.get("status", "")
                if status in ("matched", "cancelled", "unmatched"):
                    return order
                await asyncio.sleep(poll_interval_s)
            except ExecutionError as exc:
                logger.error(
                    "get_order_status_error",
                    order_id=order_id,
                    error=str(exc),
                )
                return {"orderID": order_id, "status": "failed", "error": str(exc)}

        logger.warning("get_order_status_timeout", order_id=order_id)
        return {"orderID": order_id, "status": "timeout"}

    async def get_current_price(self, token_id: str) -> float | None:
        """
        Get current mid-price for a token.
        Returns None if unavailable.
        """
        if self._dry_run:
            return None  # caller will use orderbook cache

        def _mid():
            return self._get_client().get_midpoint(token_id)

        try:
            result = await self._with_retry(_mid)
            if result and "mid" in result:
                return float(result["mid"])
            return None
        except ExecutionError as exc:
            logger.warning("get_price_failed", token_id=token_id[:16], error=str(exc))
            return None
