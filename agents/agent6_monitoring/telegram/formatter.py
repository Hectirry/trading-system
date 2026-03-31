"""
Alert message formatter using Haiku 4.5.

Haiku formats alert data into concise Spanish messages (≤ 3 lines).
Rate-limited to 30 calls/hour. Falls back to template strings when limit hit
or API unavailable.

Prompt caching applied to the system prompt (ephemeral cache).
"""
from __future__ import annotations

import json
import time
from collections import deque
from typing import Any

import structlog

logger = structlog.get_logger(__name__)

FORMATTER_SYSTEM = """Eres el asistente de monitoreo de un sistema de trading en Polymarket.
Redacta alertas concisas en español. Máximo 3 líneas.
Siempre incluye los números relevantes.
Tono: profesional y directo. Sin markdown, sin asteriscos."""

_GREY_ZONE_MAX = 30  # calls/hour
_MODEL = "claude-haiku-4-5-20251001"

# ---------------------------------------------------------------------------
# Template fallbacks (used when LLM unavailable or rate-limited)
# ---------------------------------------------------------------------------

_TEMPLATES: dict[str, str] = {
    "trade_dry_run":    "{emoji} Trade simulado: {mercado:.50} | {direccion} ${size:.2f} @ {precio:.3f}",
    "trade_live":       "{emoji} Trade REAL: {mercado:.50} | {direccion} ${size:.2f} @ {precio:.3f} | Gas ${gas:.3f}",
    "trade_cancelado":  "{emoji} Trade cancelado: {motivo}",
    "drawdown_medio":   "{emoji} Drawdown {dd_pct:.1f}% — capital ${capital:.0f}",
    "drawdown_critico": "{emoji} ALERTA CRÍTICA: Drawdown {dd_pct:.1f}% — sistema pausado. Capital ${capital:.0f}",
    "agente_caido":     "{emoji} Agente {agente} no responde (puerto {puerto})",
    "agente_recuperado":"{emoji} Agente {agente} recuperado",
    "degradacion_silenciosa": "{emoji} Degradación silenciosa en {agente}/{stream}: stale {stale_s:.0f}s (> {threshold_s:.0f}s)",
    "degradacion_resuelta": "{emoji} Flujo recuperado en {agente}/{stream}",
    "gold_api_fallo":   "{emoji} Gold API sin datos hace {minutos:.0f} min",
    "senal_arbitrage":  "{emoji} Arbitrage: {mercado:.60} | Score {score:.2f}",
    "senal_copy":       "{emoji} Copy trading: {mercado:.60} | {n_wallets} wallets | Score {score:.2f}",
    "arranque":         "🚀 Sistema de trading activo\nAgentes: {estado_agentes}",
    "parada":           "🔴 Sistema detenido\nUptime: {uptime}",
    "reporte_diario":   "📈 Reporte {fecha}\nPnL ${pnl:+.2f} ({pnl_pct:+.2f}%) | Cap ${capital:.0f} | DD {dd_pct:.1f}%\nSignals G/A/E/R: {generadas}/{aprobadas}/{ejecutadas}/{rechazadas} ({approval_rate:.0%}→{execution_rate:.0%})\nTrades {trades} | Win {wr:.0%} | PF {pf:.2f} | Live/Dry {executed_live}/{executed_dry_run}",
    "default":          "{emoji} {tipo}: {detalle}",
}


class AlertFormatter:
    """
    Formats alert dicts into Telegram-ready Spanish text.

    Uses Haiku 4.5 when within rate limit; falls back to templates otherwise.
    """

    def __init__(
        self,
        api_key: str,
        max_calls_per_hour: int = _GREY_ZONE_MAX,
    ) -> None:
        self._api_key = api_key
        self._max_calls = max_calls_per_hour
        self._call_timestamps: deque[float] = deque()
        self._client: Any = None
        self._llm_calls = 0
        self._template_calls = 0

    # ------------------------------------------------------------------
    # Public
    # ------------------------------------------------------------------

    def format_alert(self, alert_type: str, data: dict) -> str:
        """
        Return a formatted alert string.

        Tries LLM first; falls back to template on rate limit or error.
        """
        emoji = data.get("emoji", "ℹ️")

        if self._within_rate_limit():
            try:
                result = self._format_with_llm(alert_type, data)
                if result:
                    self._llm_calls += 1
                    return result
            except Exception as exc:
                logger.warning("formatter_llm_error", error=str(exc))

        self._template_calls += 1
        return self._format_with_template(alert_type, data)

    @property
    def stats(self) -> dict:
        return {
            "llm_calls": self._llm_calls,
            "template_calls": self._template_calls,
            "calls_this_hour": self._calls_this_hour(),
        }

    # ------------------------------------------------------------------
    # Rate limiting
    # ------------------------------------------------------------------

    def _within_rate_limit(self) -> bool:
        now = time.time()
        while self._call_timestamps and (now - self._call_timestamps[0]) > 3600:
            self._call_timestamps.popleft()
        return len(self._call_timestamps) < self._max_calls

    def _record_call(self) -> None:
        self._call_timestamps.append(time.time())

    def _calls_this_hour(self) -> int:
        now = time.time()
        while self._call_timestamps and (now - self._call_timestamps[0]) > 3600:
            self._call_timestamps.popleft()
        return len(self._call_timestamps)

    # ------------------------------------------------------------------
    # LLM formatting
    # ------------------------------------------------------------------

    def _format_with_llm(self, alert_type: str, data: dict) -> str | None:
        if not self._api_key:
            return None

        import anthropic
        if self._client is None:
            self._client = anthropic.Anthropic(api_key=self._api_key)

        # Build a compact user prompt (≤150 tokens input)
        summary = {k: v for k, v in data.items() if k not in ("emoji",)}
        prompt = (
            f"Tipo de alerta: {alert_type}\n"
            f"Emoji: {data.get('emoji', 'ℹ️')}\n"
            f"Datos: {json.dumps(summary, ensure_ascii=False, default=str)[:400]}"
        )

        response = self._client.messages.create(
            model=_MODEL,
            max_tokens=100,
            system=[
                {
                    "type": "text",
                    "text": FORMATTER_SYSTEM,
                    "cache_control": {"type": "ephemeral"},
                }
            ],
            messages=[{"role": "user", "content": prompt}],
        )
        self._record_call()
        text = response.content[0].text.strip()
        return text if text else None

    # ------------------------------------------------------------------
    # Template formatting
    # ------------------------------------------------------------------

    def _format_with_template(self, alert_type: str, data: dict) -> str:
        template = _TEMPLATES.get(alert_type, _TEMPLATES["default"])
        safe_data = dict(data)
        safe_data.setdefault("tipo", alert_type)
        safe_data.setdefault("detalle", str(data))
        try:
            return template.format_map(_SafeFormatMap(safe_data))
        except Exception as exc:
            logger.warning("template_format_error", error=str(exc))
            emoji = data.get("emoji", "ℹ️")
            return f"{emoji} {alert_type}"


class _SafeFormatMap(dict):
    """Returns empty string for missing keys instead of raising KeyError."""
    def __missing__(self, key: str) -> str:
        return ""
