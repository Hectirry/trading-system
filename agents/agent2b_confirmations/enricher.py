from __future__ import annotations

from datetime import datetime, timezone
from typing import Any

from agents.agent3_risk.schemas.signals import SignalIn


def _clamp(x: float, lo: float, hi: float) -> float:
    return max(lo, min(hi, x))


class ConfirmationEnricher:
    def __init__(self) -> None:
        self._last_cvd: dict[str, dict[str, Any]] = {}

    def update_cvd(self, event: dict) -> None:
        symbol = str(event.get("symbol") or "").upper()
        if not symbol:
            return
        self._last_cvd[symbol] = {
            "ts": datetime.now(timezone.utc),
            "delta": float(event.get("cvd_delta_1m", 0.0) or 0.0),
            "divergence": bool(event.get("cvd_divergence", False)),
        }

    def enrich(self, signal: SignalIn, orderbook_cache: dict[str, dict]) -> SignalIn:
        s = signal.model_copy(deep=True)
        ob = orderbook_cache.get(s.market_id, {})
        reasons: list[str] = []
        score = float(s.score)

        q = s.market_question.lower()
        is_crypto = any(k in q for k in ("bitcoin", "btc", "ethereum", "eth", "crypto", "sol"))

        if is_crypto:
            cvd = self._pick_latest_cvd()
            if cvd is not None:
                aligns = (cvd["delta"] >= 0 and s.direccion == "YES") or (cvd["delta"] < 0 and s.direccion == "NO")
                if aligns:
                    score += 0.05
                    reasons.append("CVD alignment +0.05")
                else:
                    score -= 0.05
                    reasons.append("CVD mismatch -0.05")
                if cvd["divergence"]:
                    score += 0.02
                    reasons.append("CVD divergence +0.02")

        vol = float(ob.get("yes_volume_24h", 0.0) or 0.0)
        mid = float(ob.get("mid_price", s.precio_entrada) or s.precio_entrada)
        spread = float(ob.get("spread", 0.0) or 0.0)

        if vol >= 20_000:
            score += 0.02
            reasons.append("High liquidity +0.02")
        elif vol < 5_000:
            score -= 0.05
            reasons.append("Low liquidity -0.05")

        if mid > 0:
            spread_pct = spread / mid
            if spread_pct > 0.03:
                score -= 0.03
                reasons.append("Wide spread -0.03")

        score = _clamp(score, 0.0, 1.0)
        s.score = round(score, 4)
        s.justificacion = (
            f"{signal.justificacion} | Confirmations: "
            f"{'; '.join(reasons) if reasons else 'neutral'}"
        )
        s.metadata = {
            **signal.metadata,
            "research": {
                "bull_case": "Momentum/flow supports continuation in selected direction.",
                "bear_case": "Crowded move or mean-reversion risk can invalidate entry.",
                "risk_flags": [
                    "liquidity",
                    "spread",
                    "cvd_alignment",
                ],
                "confirmation_reasons": reasons,
            },
        }
        return s

    def _pick_latest_cvd(self) -> dict[str, Any] | None:
        if not self._last_cvd:
            return None
        return sorted(self._last_cvd.values(), key=lambda x: x["ts"], reverse=True)[0]

