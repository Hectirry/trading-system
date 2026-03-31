from __future__ import annotations

import json
from bisect import bisect_left
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from typing import Any

from agents.agent7_backtesting.models import BacktestSummary, ReplayTrade, utc_now


def _parse_ts(value: str | None) -> datetime:
    if not value:
        return datetime.now(timezone.utc)
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def _safe_float(value: Any, default: float = 0.0) -> float:
    try:
        return float(value)
    except Exception:
        return default


def _safe_int(value: Any, default: int = 0) -> int:
    try:
        return int(value)
    except Exception:
        return default


def _build_price_index(records: list[dict[str, Any]]) -> dict[str, tuple[list[datetime], list[float]]]:
    by_market: dict[str, list[tuple[datetime, float]]] = defaultdict(list)
    for rec in records:
        if rec.get("channel") != "polymarket_orderbook":
            continue
        payload = rec.get("payload", {})
        market_id = str(payload.get("market_id") or "")
        data = payload.get("data") or {}
        mid = _safe_float(data.get("mid_price"), -1.0)
        if not market_id or mid <= 0:
            continue
        ts = _parse_ts(payload.get("timestamp") or rec.get("recorded_at"))
        by_market[market_id].append((ts, mid))

    indexed: dict[str, tuple[list[datetime], list[float]]] = {}
    for market_id, points in by_market.items():
        points.sort(key=lambda x: x[0])
        indexed[market_id] = ([p[0] for p in points], [p[1] for p in points])
    return indexed


def _find_price_at_or_after(index: tuple[list[datetime], list[float]], ts: datetime) -> float | None:
    tss, prices = index
    i = bisect_left(tss, ts)
    if i >= len(prices):
        return None
    return prices[i]


def _extract_signals(records: list[dict[str, Any]]) -> dict[str, dict[str, Any]]:
    signals: dict[str, dict[str, Any]] = {}
    for rec in records:
        if rec.get("channel") != "pending_signals":
            continue
        p = rec.get("payload", {})
        sid = str(p.get("signal_id") or "")
        if not sid:
            continue
        signals[sid] = {
            "signal_id": sid,
            "tipo": str(p.get("tipo") or "unknown"),
            "market_id": str(p.get("market_id") or ""),
            "direccion": str(p.get("direccion") or "YES"),
            "entry_price": _safe_float(p.get("precio_entrada"), 0.5),
            "timestamp": _parse_ts(p.get("timestamp") or rec.get("recorded_at")),
        }
    return signals


def _extract_approved(records: list[dict[str, Any]]) -> set[str]:
    approved: set[str] = set()
    for rec in records:
        if rec.get("channel") != "approved_signals":
            continue
        p = rec.get("payload", {})
        sid = str(p.get("signal_id") or "")
        is_ok = bool(p.get("aprobada", True))
        if sid and is_ok:
            approved.add(sid)
    return approved


def _extract_execution(records: list[dict[str, Any]]) -> dict[str, dict[str, Any]]:
    out: dict[str, dict[str, Any]] = {}
    for rec in records:
        if rec.get("channel") != "execution_results":
            continue
        p = rec.get("payload", {})
        sid = str(p.get("signal_id") or "")
        if not sid:
            continue
        orders = p.get("orders") or []
        if not isinstance(orders, list):
            orders = []
        filled = [o for o in orders if str(o.get("status")) in ("filled", "dry_run")]
        if not filled:
            out[sid] = {"executed": False}
            continue
        first = filled[0]
        out[sid] = {
            "executed": True,
            "entry_price": _safe_float(first.get("precio_ejecutado"), 0.0),
            "size_usd": _safe_float(sum(_safe_float(o.get("size_filled_usd")) for o in filled), 0.0),
        }
    return out


def load_record_file(path: str) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    with open(path, "r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            try:
                rows.append(json.loads(line))
            except json.JSONDecodeError:
                continue
    return rows


def replay_backtest(
    input_path: str,
    horizon_minutes: int = 60,
    capital_inicial: float = 1000.0,
    default_size_usd: float = 100.0,
) -> tuple[BacktestSummary, list[ReplayTrade]]:
    records = load_record_file(input_path)
    price_index = _build_price_index(records)
    signals = _extract_signals(records)
    approved = _extract_approved(records)
    execution = _extract_execution(records)

    trades: list[ReplayTrade] = []
    skipped_no_exit = 0
    approved_count = 0
    executed_count = 0

    for sid, sig in sorted(signals.items(), key=lambda kv: kv[1]["timestamp"]):
        if sid not in approved:
            continue
        approved_count += 1

        market_id = sig["market_id"]
        index = price_index.get(market_id)
        if not index:
            skipped_no_exit += 1
            continue

        ts_entry = sig["timestamp"]
        ts_exit_target = ts_entry + timedelta(minutes=horizon_minutes)
        exit_price = _find_price_at_or_after(index, ts_exit_target)
        if exit_price is None:
            skipped_no_exit += 1
            continue

        exe = execution.get(sid, {})
        executed = bool(exe.get("executed", False))
        if executed:
            executed_count += 1

        entry_price = _safe_float(exe.get("entry_price"), sig["entry_price"])
        if entry_price <= 0:
            entry_price = sig["entry_price"] if sig["entry_price"] > 0 else 0.5
        size_usd = _safe_float(exe.get("size_usd"), default_size_usd)
        if size_usd <= 0:
            size_usd = default_size_usd

        direction = sig["direccion"].upper()
        if direction == "NO":
            pnl_pct = (entry_price - exit_price) / max(entry_price, 1e-9)
        else:
            pnl_pct = (exit_price - entry_price) / max(entry_price, 1e-9)
        pnl_usd = size_usd * pnl_pct

        trades.append(
            ReplayTrade(
                signal_id=sid,
                tipo=sig["tipo"],
                market_id=market_id,
                direction=direction,
                ts_entry=ts_entry,
                ts_exit=ts_exit_target,
                entry_price=round(entry_price, 6),
                exit_price=round(exit_price, 6),
                size_usd=round(size_usd, 4),
                pnl_usd=round(pnl_usd, 4),
                pnl_pct=round(pnl_pct, 6),
            )
        )

    pnl_total = sum(t.pnl_usd for t in trades)
    wins = [t.pnl_usd for t in trades if t.pnl_usd > 0]
    losses = [t.pnl_usd for t in trades if t.pnl_usd < 0]
    win_rate = (len(wins) / len(trades)) if trades else 0.0
    gross_profit = sum(wins)
    gross_loss_abs = abs(sum(losses))
    profit_factor = (gross_profit / gross_loss_abs) if gross_loss_abs > 0 else (999.0 if gross_profit > 0 else 0.0)

    equity = capital_inicial
    peak = capital_inicial
    max_dd = 0.0
    for t in trades:
        equity += t.pnl_usd
        peak = max(peak, equity)
        if peak > 0:
            dd = (peak - equity) / peak
            max_dd = max(max_dd, dd)

    by_strategy: dict[str, dict[str, float]] = defaultdict(lambda: {"trades": 0.0, "pnl_usd": 0.0, "win_rate": 0.0})
    strat_wins: dict[str, int] = defaultdict(int)
    for t in trades:
        d = by_strategy[t.tipo]
        d["trades"] += 1
        d["pnl_usd"] += t.pnl_usd
        if t.pnl_usd > 0:
            strat_wins[t.tipo] += 1
    for strat, d in by_strategy.items():
        tr = _safe_int(d["trades"])
        d["win_rate"] = round((strat_wins[strat] / tr), 4) if tr > 0 else 0.0
        d["trades"] = float(tr)
        d["pnl_usd"] = round(float(d["pnl_usd"]), 4)

    summary = BacktestSummary(
        created_at=utc_now().isoformat(),
        input_file=input_path,
        capital_inicial=round(capital_inicial, 2),
        horizon_minutes=int(horizon_minutes),
        signals_total=len(signals),
        signals_aprobadas=approved_count,
        signals_ejecutadas=executed_count,
        trades_backtested=len(trades),
        skipped_no_exit_price=skipped_no_exit,
        approval_rate=round((approved_count / len(signals)), 4) if signals else 0.0,
        execution_rate=round((executed_count / approved_count), 4) if approved_count else 0.0,
        win_rate=round(win_rate, 4),
        pnl_total_usd=round(pnl_total, 4),
        pnl_total_pct=round((pnl_total / capital_inicial), 4) if capital_inicial > 0 else 0.0,
        avg_pnl_usd=round((pnl_total / len(trades)), 4) if trades else 0.0,
        profit_factor=round(profit_factor, 4),
        max_drawdown_pct=round(max_dd, 4),
        by_strategy={k: v for k, v in by_strategy.items()},
    )

    return summary, trades

