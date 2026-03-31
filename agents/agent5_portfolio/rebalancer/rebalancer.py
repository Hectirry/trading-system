"""
Portfolio Rebalancer — Agent 5.

Runs every Monday at 09:00 UTC. Calls Sonnet 4.6 with 2-week performance
stats and receives a JSON allocation recommendation.

Auto-applies changes only if every strategy change is < MAX_AUTO_REBALANCE_PCT.
Larger changes are logged and require manual confirmation.

Publishes:
    Redis key  "portfolio:allocation"        — current allocation dict
    Redis pub  "portfolio:rebalance_report"  — full report for Agent 6
"""
from __future__ import annotations

import asyncio
import json
from datetime import datetime, timedelta, timezone
from typing import Any

import structlog

logger = structlog.get_logger(__name__)

_MODEL = "claude-sonnet-4-6"
_DEFAULT_ALLOCATION = {
    "arbitrage": 200.0,
    "copy_trading": 400.0,
    "cvd_flow": 200.0,
}
_CAPITAL_TOTAL = 1000.0
_MIN_PER_STRATEGY = 50.0
_REBALANCE_DAY_UTC = 0    # Monday
_REBALANCE_HOUR_UTC = 9

REBALANCE_SYSTEM = (
    "Eres el gestor de cartera de un sistema de trading en Polymarket. "
    "Respondes SOLO con JSON válido, sin explicaciones adicionales."
)

REBALANCE_PROMPT = """
Analiza el performance de este sistema de trading en Polymarket.
Recomienda ajustes de capital por estrategia.

Performance últimas 2 semanas:
{stats_por_estrategia}

Capital actual:
{capital_por_estrategia}

Reglas:
- Si Sharpe > 1.5 dos semanas seguidas → aumentar 10%
- Si drawdown > 15% → reducir 50%
- Total capital no puede superar $1,000
- Mínimo $50 por estrategia activa

Responde SOLO con JSON:
{{"arbitrage": float, "copy_trading": float, "cvd_flow": float, "razon": "string corto"}}
"""


class Rebalancer:
    """
    Weekly portfolio rebalancer using Sonnet 4.6 for analysis.

    Maintains the current allocation in Redis.
    Falls back to unchanged allocation on any LLM or parse error.
    """

    def __init__(
        self,
        redis=None,
        api_key: str = "",
        max_auto_rebalance_pct: float = 0.20,
        rebalance_day_utc: int = _REBALANCE_DAY_UTC,
        rebalance_hour_utc: int = _REBALANCE_HOUR_UTC,
    ) -> None:
        self._redis = redis
        self._api_key = api_key
        self._max_change = max_auto_rebalance_pct
        self._day = rebalance_day_utc
        self._hour = rebalance_hour_utc
        self._allocation: dict[str, float] = dict(_DEFAULT_ALLOCATION)
        self._client: Any = None
        self._rebalances_done = 0

    # ------------------------------------------------------------------
    # Public
    # ------------------------------------------------------------------

    async def run(self, stop_event: asyncio.Event) -> None:
        await self._load_allocation()
        logger.info(
            "rebalancer_started",
            day=self._day,
            hour=self._hour,
            allocation=self._allocation,
        )
        while not stop_event.is_set():
            secs = self._seconds_until_next_rebalance()
            logger.debug("rebalancer_next", seconds=round(secs))
            try:
                await asyncio.wait_for(stop_event.wait(), timeout=secs)
                break
            except asyncio.TimeoutError:
                pass
            await self.run_rebalance()

    async def run_rebalance(self, stats: dict | None = None) -> dict:
        """
        Execute one rebalance cycle.
        stats: pre-built strategy stats (used in tests). If None, fetched from Redis.
        Returns the new allocation dict.
        """
        if stats is None:
            stats = await self._collect_stats()

        recommendation = await asyncio.to_thread(
            self._call_llm, stats, self._allocation
        )
        if recommendation is None:
            logger.warning("rebalancer_llm_failed_using_current")
            return self._allocation

        new_alloc = {k: recommendation[k] for k in ("arbitrage", "copy_trading", "cvd_flow")}
        razon = recommendation.get("razon", "sin razón")

        # Validate constraints
        validated = self._validate(new_alloc)
        if validated is None:
            logger.warning("rebalancer_invalid_recommendation", raw=new_alloc)
            return self._allocation

        # Check max auto-apply threshold
        requires_manual = self._requires_manual_confirm(self._allocation, validated)

        if requires_manual:
            logger.warning(
                "rebalancer_change_too_large_skipped",
                current=self._allocation,
                proposed=validated,
                razon=razon,
            )
            report = {
                "timestamp": datetime.now(timezone.utc).isoformat(),
                "aplicado": False,
                "motivo": "cambio > 20% — requiere confirmación manual",
                "allocation_actual": self._allocation,
                "allocation_propuesta": validated,
                "razon_llm": razon,
            }
        else:
            self._allocation = validated
            await self._save_allocation()
            self._rebalances_done += 1
            logger.info(
                "rebalancer_applied",
                allocation=validated,
                razon=razon,
            )
            report = {
                "timestamp": datetime.now(timezone.utc).isoformat(),
                "aplicado": True,
                "allocation_nueva": validated,
                "razon_llm": razon,
            }

        if self._redis:
            try:
                await self._redis.publish(
                    "portfolio:rebalance_report", json.dumps(report)
                )
            except Exception as exc:
                logger.error("rebalancer_publish_error", error=str(exc))

        return self._allocation

    @property
    def allocation(self) -> dict[str, float]:
        return dict(self._allocation)

    # ------------------------------------------------------------------
    # LLM call (sync, run in thread)
    # ------------------------------------------------------------------

    def _call_llm(self, stats: dict, current_alloc: dict) -> dict | None:
        if not self._api_key:
            logger.warning("rebalancer_no_api_key")
            return None

        import anthropic
        if self._client is None:
            self._client = anthropic.Anthropic(api_key=self._api_key)

        prompt = REBALANCE_PROMPT.format(
            stats_por_estrategia=json.dumps(stats, indent=2, ensure_ascii=False),
            capital_por_estrategia=json.dumps(current_alloc, indent=2),
        )
        try:
            response = self._client.messages.create(
                model=_MODEL,
                max_tokens=256,
                system=REBALANCE_SYSTEM,
                messages=[{"role": "user", "content": prompt}],
            )
            raw = response.content[0].text.strip()
            # Extract JSON even if wrapped in markdown code block
            if "```" in raw:
                raw = raw.split("```")[1]
                if raw.startswith("json"):
                    raw = raw[4:]
            return json.loads(raw)
        except json.JSONDecodeError as exc:
            logger.error("rebalancer_json_parse_error", error=str(exc))
        except Exception as exc:
            logger.error("rebalancer_llm_error", error=str(exc))
        return None

    # ------------------------------------------------------------------
    # Validation
    # ------------------------------------------------------------------

    def _validate(self, alloc: dict) -> dict | None:
        """Returns validated allocation or None if constraints violated."""
        strategies = ("arbitrage", "copy_trading", "cvd_flow")
        try:
            values = {k: float(alloc[k]) for k in strategies}
        except (KeyError, ValueError, TypeError):
            return None

        # Enforce minimums
        for k in strategies:
            if values[k] < _MIN_PER_STRATEGY:
                values[k] = _MIN_PER_STRATEGY

        # Cap total at CAPITAL_TOTAL
        total = sum(values.values())
        if total > _CAPITAL_TOTAL:
            factor = _CAPITAL_TOTAL / total
            values = {k: round(v * factor, 2) for k, v in values.items()}

        return values

    def _requires_manual_confirm(self, old: dict, new: dict) -> bool:
        for k in old:
            if k not in new:
                continue
            if old[k] == 0:
                continue
            change_pct = abs(new[k] - old[k]) / old[k]
            if change_pct > self._max_change:
                return True
        return False

    # ------------------------------------------------------------------
    # Scheduler
    # ------------------------------------------------------------------

    def _seconds_until_next_rebalance(self) -> float:
        now = datetime.now(timezone.utc)
        days_ahead = (self._day - now.weekday()) % 7
        if days_ahead == 0 and now.hour >= self._hour:
            days_ahead = 7
        target = now.replace(
            hour=self._hour, minute=0, second=0, microsecond=0
        ) + timedelta(days=days_ahead)
        return max((target - now).total_seconds(), 1.0)

    # ------------------------------------------------------------------
    # Redis persistence
    # ------------------------------------------------------------------

    async def _load_allocation(self) -> None:
        if self._redis is None:
            return
        try:
            raw = await self._redis.get("portfolio:allocation")
            if raw:
                self._allocation = json.loads(raw)
                logger.info("rebalancer_allocation_loaded", allocation=self._allocation)
        except Exception as exc:
            logger.error("rebalancer_load_error", error=str(exc))

    async def _save_allocation(self) -> None:
        if self._redis is None:
            return
        try:
            await self._redis.set("portfolio:allocation", json.dumps(self._allocation))
        except Exception as exc:
            logger.error("rebalancer_save_error", error=str(exc))

    async def _collect_stats(self) -> dict:
        """Collect 2-week strategy performance from Redis."""
        stats: dict = {}
        if self._redis is None:
            return stats
        try:
            raw = await self._redis.get("portfolio:trades")
            if not raw:
                return stats
            trades = json.loads(raw)
            for t in trades:
                strategy = t.get("tipo_estrategia", "unknown")
                pnl = t.get("pnl_usd") or 0.0
                stats.setdefault(strategy, {"trades": 0, "pnl_usd": 0.0, "wins": 0})
                stats[strategy]["trades"] += 1
                stats[strategy]["pnl_usd"] = round(
                    stats[strategy]["pnl_usd"] + pnl, 4
                )
                if pnl > 0:
                    stats[strategy]["wins"] += 1
        except Exception as exc:
            logger.error("rebalancer_stats_error", error=str(exc))
        return stats
