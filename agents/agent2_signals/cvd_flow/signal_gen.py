"""
CVD flow signal generator — thin adapter between CVDAnalyzer and SignalIn.

Converts analyzer output dicts to typed SignalIn objects.
"""
from __future__ import annotations

import structlog

from agents.agent2_signals.cvd_flow.analyzer import CVDAnalyzer
from agents.agent3_risk.schemas.signals import SignalIn

logger = structlog.get_logger(__name__)


class CVDFlowSignalGen:
    """Wraps CVDAnalyzer and produces SignalIn objects."""

    def __init__(
        self,
        min_delta_std: float = 2.0,
        cooldown_s: int = 1800,
    ) -> None:
        self._analyzer = CVDAnalyzer(
            min_delta_std=min_delta_std,
            cooldown_s=cooldown_s,
        )

    def analizar(
        self,
        cvd_event: dict,
        orderbook_cache: dict[str, dict],
    ) -> list[SignalIn]:
        specs = self._analyzer.analizar(cvd_event, orderbook_cache)
        signals = []
        for spec in specs:
            mid = spec["mid_price"]
            direction = spec["direction"]
            target = min(mid * 1.25, 0.97) if direction == "YES" else max(mid * 0.75, 0.03)

            signals.append(SignalIn(
                tipo="cvd_flow",
                market_id=spec["market_id"],
                market_question=spec["question"],
                direccion=direction,
                score=spec["score"],
                precio_entrada=mid,
                precio_objetivo=target,
                justificacion=spec["justificacion"],
                metadata={
                    "symbol": spec["symbol"],
                    "absorption": spec["absorption"],
                    "cvd_delta_1m": spec["cvd_delta"],
                    "divergence": spec["divergence"],
                },
            ))

            logger.info(
                "cvd_signal_generated",
                market_id=spec["market_id"][:16],
                symbol=spec["symbol"],
                score=spec["score"],
                direction=direction,
            )

        return signals

    @property
    def analyzer(self) -> CVDAnalyzer:
        return self._analyzer
