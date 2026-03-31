from __future__ import annotations

from agents.agent2b_confirmations.enricher import ConfirmationEnricher
from agents.agent3_risk.schemas.signals import SignalIn


def _sig(direction: str = "YES", score: float = 0.7) -> SignalIn:
    return SignalIn(
        tipo="cvd_flow",
        market_id="m1",
        market_question="Will Bitcoin go above 100k this year?",
        direccion=direction,
        score=score,
        precio_entrada=0.5,
        precio_objetivo=0.6,
        justificacion="base",
        metadata={},
    )


def test_enricher_adds_confirmation_metadata_and_adjusts_score() -> None:
    enr = ConfirmationEnricher()
    enr.update_cvd({"symbol": "BTCUSDT", "cvd_delta_1m": 100, "cvd_divergence": True})
    sig = _sig(direction="YES", score=0.7)
    ob_cache = {"m1": {"yes_volume_24h": 25000, "mid_price": 0.5, "spread": 0.01}}

    out = enr.enrich(sig, ob_cache)
    assert out.score > sig.score
    assert "research" in out.metadata
    assert "confirmation_reasons" in out.metadata["research"]


def test_enricher_penalizes_mismatch() -> None:
    enr = ConfirmationEnricher()
    enr.update_cvd({"symbol": "BTCUSDT", "cvd_delta_1m": -100, "cvd_divergence": False})
    sig = _sig(direction="YES", score=0.8)
    ob_cache = {"m1": {"yes_volume_24h": 3000, "mid_price": 0.5, "spread": 0.05}}

    out = enr.enrich(sig, ob_cache)
    assert out.score < sig.score

