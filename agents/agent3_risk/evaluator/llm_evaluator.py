"""
LLM-based risk evaluation using Claude Sonnet 4.6.

Called ONLY when:
  - Signal passed ALL hard rules
  - Score is in the grey zone [0.70, 0.80]  OR
  - justificacion contains geopolitical/macro keywords

Rate-limited to max 10 calls/hour (configurable).
Fallback on any error: approve at 50% size, log llm_timeout_fallback.

Uses Anthropic prompt caching on the system prompt to reduce costs.
"""
from __future__ import annotations

import json
import time
from collections import deque
from typing import Any

import structlog

logger = structlog.get_logger(__name__)

# Keywords that trigger LLM evaluation regardless of score
_COMPLEX_KEYWORDS = frozenset({
    "iran", "israel", "nuclear", "war", "attack", "invasion",
    "sanction", "coup", "election", "resign", "impeach",
    "default", "recession", "fed", "powell", "treasury",
    "bitcoin", "etf", "sec", "regulation", "ban",
    "guerra", "elección", "renuncia", "sanción",
})

_GREY_ZONE_MIN = 0.70
_GREY_ZONE_MAX = 0.80

SYSTEM_PROMPT = """Eres el risk manager de un sistema de trading cuantitativo en Polymarket.
Tu rol es evaluar señales que ya pasaron todas las reglas automáticas de riesgo.
Solo ves señales en zona gris (score 0.70-0.80) o con contexto complejo.
Responde siempre con JSON válido y sin texto adicional."""

RISK_EVAL_PROMPT = """\
Capital total: {capital_total} USD
Capital disponible: {capital_disponible} USD
Posiciones abiertas: {n_posiciones}
Drawdown actual: {drawdown_pct}%

Señal:
- Mercado: {market_question}
- Dirección: {direccion} a {precio_entrada:.3f}
- Score: {score:.3f}
- Justificación: {justificacion}
- Tamaño propuesto: {size_usd} USD

Mercados correlacionados abiertos: {correlacionados}

Responde SOLO con JSON (sin markdown):
{{"aprobada": bool, "motivo": "string conciso", "ajuste_size_pct": float}}
ajuste_size_pct: 1.0 = mantener, 0.5 = reducir a mitad, 0.0 = rechazar\
"""


class LLMEvaluator:
    """
    Wraps Anthropic Sonnet 4.6 for contextual risk evaluation.

    Thread-safe via asyncio (single-threaded event loop).
    """

    def __init__(
        self,
        api_key: str,
        model: str = "claude-sonnet-4-6",
        max_calls_per_hour: int = 10,
    ) -> None:
        self._model = model
        self._max_calls_per_hour = max_calls_per_hour
        self._call_timestamps: deque[float] = deque()
        self._client: Any = None
        self._api_key = api_key

    def _get_client(self) -> Any:
        """Lazy-initialize Anthropic client."""
        if self._client is None:
            import anthropic
            self._client = anthropic.Anthropic(api_key=self._api_key)
        return self._client

    # ------------------------------------------------------------------
    # Rate limiting
    # ------------------------------------------------------------------

    def _within_rate_limit(self) -> bool:
        now = time.time()
        # Prune timestamps older than 1 hour
        while self._call_timestamps and (now - self._call_timestamps[0]) > 3600:
            self._call_timestamps.popleft()
        return len(self._call_timestamps) < self._max_calls_per_hour

    def _record_call(self) -> None:
        self._call_timestamps.append(time.time())

    def calls_this_hour(self) -> int:
        now = time.time()
        while self._call_timestamps and (now - self._call_timestamps[0]) > 3600:
            self._call_timestamps.popleft()
        return len(self._call_timestamps)

    # ------------------------------------------------------------------
    # Trigger logic
    # ------------------------------------------------------------------

    @staticmethod
    def debe_evaluar(
        score: float,
        justificacion: str,
    ) -> bool:
        """
        Returns True if LLM evaluation should be triggered.

        Triggers on:
        - Score in grey zone [0.70, 0.80]
        - Justificacion contains geopolitical/macro complexity keywords
        """
        if _GREY_ZONE_MIN <= score <= _GREY_ZONE_MAX:
            return True
        lower = justificacion.lower()
        return any(kw in lower for kw in _COMPLEX_KEYWORDS)

    # ------------------------------------------------------------------
    # Evaluation
    # ------------------------------------------------------------------

    def evaluar(
        self,
        signal_id: str,
        market_question: str,
        direccion: str,
        precio_entrada: float,
        score: float,
        justificacion: str,
        size_usd: float,
        portfolio_state: dict,
        correlacionados: list[tuple[str, float]],
    ) -> tuple[bool, str, float]:
        """
        Call Sonnet to evaluate the signal.

        Returns:
            (aprobada, motivo, ajuste_size_pct)
            ajuste_size_pct: 1.0=keep, 0.5=half, 0.0=reject

        Falls back to (True, "llm_timeout_fallback", 0.5) on any error.
        """
        if not self._within_rate_limit():
            logger.warning(
                "llm_rate_limit_reached",
                calls_this_hour=self.calls_this_hour(),
                signal_id=signal_id,
            )
            return True, "llm_rate_limit_fallback", 0.5

        correlacionados_str = (
            ", ".join(f"'{q[:40]}' ({s:.2f})" for q, s in correlacionados)
            or "ninguno"
        )

        prompt = RISK_EVAL_PROMPT.format(
            capital_total=round(portfolio_state.get("capital_total", 0), 2),
            capital_disponible=round(portfolio_state.get("capital_disponible", 0), 2),
            n_posiciones=len(portfolio_state.get("posiciones_abiertas", [])),
            drawdown_pct=round(portfolio_state.get("drawdown_actual", 0.0) * 100, 1),
            market_question=market_question[:120],
            direccion=direccion,
            precio_entrada=precio_entrada,
            score=score,
            justificacion=justificacion[:300],
            size_usd=round(size_usd, 2),
            correlacionados=correlacionados_str,
        )

        try:
            client = self._get_client()
            response = client.messages.create(
                model=self._model,
                max_tokens=150,
                system=[
                    {
                        "type": "text",
                        "text": SYSTEM_PROMPT,
                        "cache_control": {"type": "ephemeral"},
                    }
                ],
                messages=[{"role": "user", "content": prompt}],
            )
            self._record_call()

            raw_text = response.content[0].text.strip()
            result = json.loads(raw_text)

            aprobada       = bool(result.get("aprobada", True))
            motivo         = str(result.get("motivo", ""))
            ajuste_size    = float(result.get("ajuste_size_pct", 1.0))
            ajuste_size    = max(0.0, min(1.0, ajuste_size))

            logger.info(
                "llm_evaluation_complete",
                signal_id=signal_id,
                aprobada=aprobada,
                ajuste_size=ajuste_size,
                calls_this_hour=self.calls_this_hour(),
            )
            return aprobada, motivo, ajuste_size

        except json.JSONDecodeError as exc:
            logger.error(
                "llm_json_parse_error",
                signal_id=signal_id,
                error=str(exc),
            )
            return True, "llm_parse_error_fallback", 0.5

        except Exception as exc:
            logger.error(
                "llm_evaluation_error",
                signal_id=signal_id,
                error=str(exc),
            )
            return True, "llm_timeout_fallback", 0.5
