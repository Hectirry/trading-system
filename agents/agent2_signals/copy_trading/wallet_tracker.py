"""
On-chain wallet tracker for Polymarket.

Primary source: Polymarket subgraph via TheGraph (GraphQL).
Fallback:       Polymarket activity REST API (data-api.polymarket.com/activity).

Updates every 4 hours. Stores top-20 wallets in Redis under "copy:top_wallets".
"""
from __future__ import annotations

import json
from datetime import datetime, timezone
from typing import Any

import structlog

from agents.agent2_signals.copy_trading.scorer import WalletStats, filtrar_wallet

logger = structlog.get_logger(__name__)

# Redis key for persisting top wallets
REDIS_KEY_TOP_WALLETS = "copy:top_wallets"
TOP_N = 20

_ACTIVITY_URL = "https://data-api.polymarket.com/activity"

_POSITIONS_QUERY = """
query TopPositions($since: Int!, $first: Int!) {
  positionBalances(
    where: { updatedAtBlock_gt: $since }
    orderBy: amount
    orderDirection: desc
    first: $first
  ) {
    user { id }
    market { id question conditionId }
    amount
    outcomeIndex
  }
}
"""


class WalletTracker:
    """
    Tracks top wallets on Polymarket.

    Primary: subgraph GraphQL (TheGraph).
    Fallback: Polymarket activity REST API when subgraph is unreachable.

    wallet_db: wallet_id → WalletStats (in-memory, refreshed every 4h)
    """

    def __init__(
        self,
        subgraph_url: str,
        refresh_hours: float = 4.0,
    ) -> None:
        self._url = subgraph_url
        self._base_refresh_interval_s = refresh_hours * 3600
        self._refresh_interval_s = int(self._base_refresh_interval_s)
        self._last_refresh: datetime | None = None
        self.wallet_db: dict[str, WalletStats] = {}
        self.top_wallets: list[str] = []  # wallet_ids passing filters

    # ------------------------------------------------------------------
    # Lifecycle
    # ------------------------------------------------------------------

    def needs_refresh(self) -> bool:
        if self._last_refresh is None:
            return True
        elapsed = (datetime.now(timezone.utc) - self._last_refresh).total_seconds()
        return elapsed >= self._refresh_interval_s

    async def refresh(self, http_session: Any) -> None:
        """
        Fetch fresh position data.

        Tries the subgraph first; on failure falls back to REST activity API.
        http_session: aiohttp.ClientSession
        """
        raw: list[dict] = []
        source = "subgraph"

        try:
            raw = await self._fetch_positions(http_session)
        except Exception as exc:
            logger.warning("wallet_tracker_subgraph_failed", error=str(exc))
            source = "rest_fallback"
            try:
                raw = await self._fetch_positions_fallback(http_session)
            except Exception as exc2:
                logger.warning(
                    "wallet_tracker_all_sources_failed",
                    error=str(exc2),
                    next_retry_hours=1,
                )
                # Back off 1 hour on full failure to avoid 30-second log spam
                self._last_refresh = datetime.now(timezone.utc)
                self._refresh_interval_s = 3600
                return

        self._rebuild_wallet_db(raw)
        # Reset to normal interval on success
        self._refresh_interval_s = int(self._base_refresh_interval_s)
        self._last_refresh = datetime.now(timezone.utc)
        logger.info(
            "wallet_tracker_refreshed",
            source=source,
            total_wallets=len(self.wallet_db),
            top_wallets=len(self.top_wallets),
        )

    async def persist(self, redis: Any) -> None:
        """Save top wallet list to Redis for cross-process visibility."""
        try:
            await redis.set(REDIS_KEY_TOP_WALLETS, json.dumps(self.top_wallets))
        except Exception as exc:
            logger.error("wallet_tracker_persist_error", error=str(exc))

    # ------------------------------------------------------------------
    # Private — primary (subgraph)
    # ------------------------------------------------------------------

    async def _fetch_positions(self, session: Any) -> list[dict]:
        """Query the subgraph for recent position updates."""
        since_block = 0
        payload = {
            "query": _POSITIONS_QUERY,
            "variables": {"since": since_block, "first": 1000},
        }
        async with session.post(self._url, json=payload, timeout=15) as resp:
            resp.raise_for_status()
            data = await resp.json()
        errors = data.get("errors")
        if errors:
            raise RuntimeError(f"Subgraph errors: {errors}")
        return data.get("data", {}).get("positionBalances", [])

    # ------------------------------------------------------------------
    # Private — fallback (REST activity API)
    # ------------------------------------------------------------------

    async def _fetch_positions_fallback(self, session: Any) -> list[dict]:
        """
        Fallback: fetch recent trader activity from Polymarket REST API.

        GET https://data-api.polymarket.com/activity?limit=500

        Converts activity records to the same pseudo-position format used
        by _rebuild_wallet_db so no downstream changes are needed.
        """
        params = {"limit": 500}
        async with session.get(_ACTIVITY_URL, params=params, timeout=15) as resp:
            resp.raise_for_status()
            activities = await resp.json()

        if not isinstance(activities, list):
            # Some responses wrap in {"data": [...]}
            activities = activities.get("data", []) if isinstance(activities, dict) else []

        positions: list[dict] = []
        for act in activities:
            # proxyWallet is the wallet address in Polymarket activity records
            wallet = (
                act.get("proxyWallet")
                or act.get("maker")
                or act.get("user")
                or ""
            )
            if not wallet or not isinstance(wallet, str):
                continue

            market_info = act.get("market") or {}
            if isinstance(market_info, str):
                market_id = market_info
            else:
                market_id = market_info.get("id") or market_info.get("conditionId") or ""

            size = float(act.get("size") or act.get("amount") or 0)
            # cashPnl or usdcSize as profit proxy when available
            pnl = float(act.get("cashPnl") or act.get("usdcSize") or size)

            positions.append({
                "user": {"id": wallet},
                "market": {"id": market_id, "question": "", "conditionId": ""},
                "amount": pnl,
                "outcomeIndex": 0,
            })

        logger.info("wallet_tracker_fallback_fetched", records=len(positions))
        return positions

    # ------------------------------------------------------------------
    # Private — rebuild
    # ------------------------------------------------------------------

    def _rebuild_wallet_db(self, positions: list[dict]) -> None:
        """Aggregate raw position rows into WalletStats per wallet."""
        db: dict[str, dict] = {}
        for pos in positions:
            wid = pos.get("user", {}).get("id", "")
            if not wid:
                continue
            market_id = pos.get("market", {}).get("id", "")
            amount = float(pos.get("amount", 0))

            if wid not in db:
                db[wid] = {
                    "wallet_id": wid,
                    "trades": 0,
                    "wins": 0,
                    "total_pnl_usd": 0.0,
                    "volume_usd": 0.0,
                    "pnl_history": [],
                    "positions": {},
                }
            db[wid]["trades"] += 1
            db[wid]["volume_usd"] += abs(amount)
            if amount > 0:
                db[wid]["wins"] += 1
                db[wid]["pnl_history"].append(amount)
                db[wid]["total_pnl_usd"] += amount
            else:
                db[wid]["pnl_history"].append(amount)
            db[wid]["positions"][market_id] = (
                db[wid]["positions"].get(market_id, 0.0) + abs(amount)
            )

        self.wallet_db = {wid: WalletStats(**stats) for wid, stats in db.items()}  # type: ignore[misc]

        # Filter and rank
        qualified = []
        for wid, stats in self.wallet_db.items():
            passes, _ = filtrar_wallet(stats)
            if passes:
                qualified.append(wid)

        # Sort by Sharpe descending
        from agents.agent2_signals.copy_trading.scorer import calcular_sharpe
        qualified.sort(
            key=lambda w: calcular_sharpe(self.wallet_db[w]["pnl_history"]),
            reverse=True,
        )
        self.top_wallets = qualified[:TOP_N]
