"""
Hard blocking rules — pure Python, no LLM, no I/O.

Each function returns (passed: bool, reason: str).
  passed=True  → rule satisfied, continue evaluation
  passed=False → signal must be rejected; reason describes why

All thresholds are parameterised so tests can override them without
touching environment variables.
"""
from __future__ import annotations

from datetime import datetime, timezone
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from agents.agent3_risk.schemas.signals import SignalIn

# ---------------------------------------------------------------------------
# 1. Score mínimo
# ---------------------------------------------------------------------------

def check_score_minimo(
    signal: "SignalIn",
    min_score: float = 0.70,
) -> tuple[bool, str]:
    """Score del modelo por debajo del umbral mínimo."""
    if signal.score < min_score:
        return False, (
            f"Score {signal.score:.3f} por debajo del mínimo {min_score}"
        )
    return True, ""


# ---------------------------------------------------------------------------
# 2. Liquidez del book
# ---------------------------------------------------------------------------

def check_liquidez(
    market_data: dict,
    min_liquidez_usd: float = 5_000.0,
) -> tuple[bool, str]:
    """
    Volumen 24h del side YES insuficiente.

    market_data should contain yes_volume_24h from OrderbookPayload.
    Returns True (pass) if market_data is empty — checked separately.
    """
    if not market_data:
        return True, ""   # no data available; let LLM decide

    vol = float(market_data.get("yes_volume_24h", 0.0))
    if vol < min_liquidez_usd:
        return False, (
            f"Volumen 24h ${vol:,.0f} < mínimo ${min_liquidez_usd:,.0f}"
        )
    return True, ""


# ---------------------------------------------------------------------------
# 3. Spread alto (slippage)
# ---------------------------------------------------------------------------

def check_spread(
    market_data: dict,
    max_spread_pct: float = 0.05,
) -> tuple[bool, str]:
    """
    Spread relativo > 5% del mid_price indica slippage excesivo.
    """
    if not market_data:
        return True, ""

    spread   = float(market_data.get("spread", 0.0))
    mid      = float(market_data.get("mid_price", 0.5))
    if mid <= 0:
        return True, ""

    spread_pct = spread / mid
    if spread_pct > max_spread_pct:
        return False, (
            f"Spread relativo {spread_pct:.1%} > máximo {max_spread_pct:.1%}"
        )
    return True, ""


# ---------------------------------------------------------------------------
# 4. Posición máxima por mercado
# ---------------------------------------------------------------------------

def check_posicion_maxima(
    signal: "SignalIn",
    capital_total: float,
    portfolio_state: dict,
    max_posicion_pct: float = 0.10,
    min_posicion_usd: float = 5.0,
) -> tuple[bool, str]:
    """
    Rechaza si:
    - Ya hay una posición abierta en el mismo market_id (no doblar)
    - Capital disponible insuficiente para la posición mínima
    """
    disponible = float(portfolio_state.get("capital_disponible", 0.0))

    # Already in this market?
    for pos in portfolio_state.get("posiciones_abiertas", []):
        if pos.get("market_id") == signal.market_id:
            return False, (
                f"Posición ya abierta en mercado {signal.market_id[:16]}…"
            )

    if disponible < min_posicion_usd:
        return False, (
            f"Capital disponible ${disponible:.2f} < mínimo ${min_posicion_usd:.2f}"
        )

    return True, ""


# ---------------------------------------------------------------------------
# 5. Exposición máxima por estrategia
# ---------------------------------------------------------------------------

def check_exposicion_estrategia(
    signal: "SignalIn",
    portfolio_state: dict,
    capital_total: float,
    max_estrategia_pct: float = 0.20,
) -> tuple[bool, str]:
    """
    Exposición acumulada por tipo de estrategia > 20% del capital total.
    """
    exposicion: dict[str, float] = {}
    for pos in portfolio_state.get("posiciones_abiertas", []):
        tipo = pos.get("tipo", "unknown")
        exposicion[tipo] = exposicion.get(tipo, 0.0) + float(pos.get("size_usd", 0.0))

    actual = exposicion.get(signal.tipo, 0.0)
    limite = capital_total * max_estrategia_pct

    if actual >= limite:
        return False, (
            f"Exposición en '{signal.tipo}' ${actual:.2f} "
            f"≥ límite ${limite:.2f} ({max_estrategia_pct:.0%} capital)"
        )
    return True, ""


# ---------------------------------------------------------------------------
# 6. Correlación entre posiciones
# ---------------------------------------------------------------------------

def check_correlacion(
    signal: "SignalIn",
    posiciones_abiertas: list[dict],
    umbral: float = 0.7,
) -> tuple[bool, str]:
    """
    Rechaza si hay una posición abierta en un mercado temáticamente
    correlacionado (Jaccard similarity sobre keywords > umbral).
    """
    from agents.agent3_risk.evaluator.correlation import (
        calcular_similitud_tematica,
    )

    for pos in posiciones_abiertas:
        pregunta_pos = pos.get("market_question", "")
        sim = calcular_similitud_tematica(
            signal.market_question, pregunta_pos
        )
        if sim >= umbral:
            return False, (
                f"Correlación temática {sim:.2f} con posición abierta: "
                f"'{pregunta_pos[:50]}'"
            )
    return True, ""


# ---------------------------------------------------------------------------
# 7. Gas en Polygon
# ---------------------------------------------------------------------------

def check_gas_poligon(
    position_size_usd: float,
    gas_estimado_gwei: float = 50.0,
    matic_price_usd: float = 0.50,
    gas_units: int = 100_000,
    max_gas_pct: float = 0.005,
) -> tuple[bool, str]:
    """
    Gas como porcentaje del tamaño de posición > 0.5% → rechazar.

    gas_cost_usd = (gas_units * gwei / 1e9) * matic_price
    """
    if position_size_usd <= 0:
        return False, "Tamaño de posición cero o negativo"

    gas_matic = gas_units * gas_estimado_gwei / 1e9
    gas_usd   = gas_matic * matic_price_usd
    gas_pct   = gas_usd / position_size_usd

    if gas_pct > max_gas_pct:
        return False, (
            f"Gas estimado ${gas_usd:.4f} ({gas_pct:.2%}) "
            f"> máximo {max_gas_pct:.2%} del tamaño"
        )
    return True, ""


# ---------------------------------------------------------------------------
# 8. Mercado próximo a resolución
# ---------------------------------------------------------------------------

def check_mercado_cercano_resolucion(
    market_data: dict,
    min_horas: float = 1.0,
) -> tuple[bool, str]:
    """
    Rechaza si el mercado resuelve en menos de min_horas.

    Requiere market_data["end_date"] en formato ISO. Si no está presente,
    el check se omite (pass) — el campo es optativo.
    """
    end_date_str: str | None = market_data.get("end_date")
    if not end_date_str:
        return True, ""

    try:
        end_date = datetime.fromisoformat(
            end_date_str.replace("Z", "+00:00")
        )
    except ValueError:
        return True, ""   # can't parse → skip check

    now = datetime.now(timezone.utc)
    horas_restantes = (end_date - now).total_seconds() / 3600

    if horas_restantes < min_horas:
        return False, (
            f"Mercado resuelve en {horas_restantes:.1f}h "
            f"(mínimo {min_horas}h requerido)"
        )
    return True, ""


# ---------------------------------------------------------------------------
# 9. Precio extremo
# ---------------------------------------------------------------------------

def check_precio_extremo(
    signal: "SignalIn",
    min_precio: float = 0.03,
    max_precio: float = 0.97,
) -> tuple[bool, str]:
    """
    Precio de entrada fuera del rango [0.03, 0.97].

    Mercados casi resueltos tienen spread enorme y son poco líquidos.
    """
    p = signal.precio_entrada
    if p < min_precio:
        return False, (
            f"Precio {p:.3f} por debajo del mínimo {min_precio} "
            "(mercado casi resuelto NO)"
        )
    if p > max_precio:
        return False, (
            f"Precio {p:.3f} por encima del máximo {max_precio} "
            "(mercado casi resuelto YES)"
        )
    return True, ""


# ---------------------------------------------------------------------------
# 10. Drawdown del sistema
# ---------------------------------------------------------------------------

def check_drawdown_sistema(
    portfolio_state: dict,
    max_drawdown_pct: float = 0.15,
) -> tuple[bool, str]:
    """
    Drawdown actual ≥ 15% → modo conservador, rechazar todas las señales.
    """
    if portfolio_state.get("modo_conservador", False):
        dd = float(portfolio_state.get("drawdown_actual", 0.0))
        return False, (
            f"Modo conservador activo — drawdown {dd:.1%} "
            f"≥ {max_drawdown_pct:.0%}"
        )

    dd = float(portfolio_state.get("drawdown_actual", 0.0))
    if dd >= max_drawdown_pct:
        return False, (
            f"Drawdown {dd:.1%} ≥ límite {max_drawdown_pct:.0%} "
            "— sistema en pausa"
        )
    return True, ""
