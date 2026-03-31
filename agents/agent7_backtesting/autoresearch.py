from __future__ import annotations

import json
import math
import random
from bisect import bisect_left, bisect_right
from collections import defaultdict, deque
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any


def _parse_ts(value: str | None) -> datetime:
    if not value:
        return datetime.now(timezone.utc)
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def _f(value: Any, default: float = 0.0) -> float:
    try:
        return float(value)
    except Exception:
        return default


def _channel_payload(rec: dict[str, Any]) -> tuple[str, dict[str, Any]]:
    return str(rec.get("channel", "")), rec.get("payload") or {}


def _normalize_orderbook_payload(payload: dict[str, Any]) -> tuple[str, datetime, dict[str, Any]] | None:
    market_id = str(payload.get("market_id") or "")
    if not market_id:
        return None
    ts = _parse_ts(payload.get("timestamp"))
    data = payload.get("data") or {}
    if isinstance(data, str):
        try:
            data = json.loads(data)
        except Exception:
            data = {}
    return market_id, ts, data


def _normalize_signal_payload(payload: dict[str, Any]) -> dict[str, Any] | None:
    sid = str(payload.get("signal_id") or "")
    if not sid:
        return None
    ts = _parse_ts(payload.get("timestamp"))
    return {
        "signal_id": sid,
        "timestamp": ts,
        "market_id": str(payload.get("market_id") or ""),
        "direccion": str(payload.get("direccion") or "YES").upper(),
        "score": _f(payload.get("score"), 0.0),
        "precio_entrada": _f(payload.get("precio_entrada"), 0.5),
        "precio_objetivo": _f(payload.get("precio_objetivo"), 0.5),
        "tipo": str(payload.get("tipo") or "unknown"),
    }


def _load_records(path: str) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    with open(path, "r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            try:
                out.append(json.loads(line))
            except json.JSONDecodeError:
                continue
    return out


@dataclass
class AutoResearchParams:
    min_score: float = 0.70
    min_liquidity_usd: float = 5_000.0
    min_price: float = 0.03
    max_price: float = 0.97
    horizon_minutes: int = 60
    position_size_usd: float = 100.0
    fee_bps: float = 7.0  # entry+exit charged separately
    max_trades_per_day: int = 24
    min_expected_edge_pct: float = 0.003
    kill_after_losses_n: int = 6
    kill_max_loss_streak_usd: float = -40.0

    def to_dict(self) -> dict[str, Any]:
        return {
            "min_score": round(self.min_score, 4),
            "min_liquidity_usd": round(self.min_liquidity_usd, 2),
            "min_price": round(self.min_price, 4),
            "max_price": round(self.max_price, 4),
            "horizon_minutes": int(self.horizon_minutes),
            "position_size_usd": round(self.position_size_usd, 2),
            "fee_bps": round(self.fee_bps, 3),
            "max_trades_per_day": int(self.max_trades_per_day),
            "min_expected_edge_pct": round(self.min_expected_edge_pct, 6),
            "kill_after_losses_n": int(self.kill_after_losses_n),
            "kill_max_loss_streak_usd": round(self.kill_max_loss_streak_usd, 2),
        }

    @classmethod
    def from_dict(cls, d: dict[str, Any]) -> "AutoResearchParams":
        return cls(
            min_score=_f(d.get("min_score"), 0.70),
            min_liquidity_usd=_f(d.get("min_liquidity_usd"), 5_000.0),
            min_price=_f(d.get("min_price"), 0.03),
            max_price=_f(d.get("max_price"), 0.97),
            horizon_minutes=int(_f(d.get("horizon_minutes"), 60)),
            position_size_usd=_f(d.get("position_size_usd"), 100.0),
            fee_bps=_f(d.get("fee_bps"), 7.0),
            max_trades_per_day=int(_f(d.get("max_trades_per_day"), 24)),
            min_expected_edge_pct=_f(d.get("min_expected_edge_pct"), 0.003),
            kill_after_losses_n=int(_f(d.get("kill_after_losses_n"), 6)),
            kill_max_loss_streak_usd=_f(d.get("kill_max_loss_streak_usd"), -40.0),
        )


def _mutate(p: AutoResearchParams, rng: random.Random) -> AutoResearchParams:
    c = AutoResearchParams.from_dict(p.to_dict())
    c.min_score = min(max(c.min_score + rng.uniform(-0.06, 0.06), 0.55), 0.90)
    c.min_liquidity_usd = min(max(c.min_liquidity_usd + rng.uniform(-2000, 3000), 1500), 20_000)
    c.min_price = min(max(c.min_price + rng.uniform(-0.02, 0.02), 0.01), 0.20)
    c.max_price = min(max(c.max_price + rng.uniform(-0.02, 0.02), 0.80), 0.99)
    if c.max_price - c.min_price < 0.2:
        c.max_price = min(0.99, c.min_price + 0.2)
    c.horizon_minutes = int(min(max(c.horizon_minutes + rng.randint(-20, 20), 10), 240))
    c.position_size_usd = min(max(c.position_size_usd + rng.uniform(-25, 25), 20), 200)
    c.fee_bps = min(max(c.fee_bps + rng.uniform(-1.0, 1.0), 1.0), 20.0)
    c.max_trades_per_day = int(min(max(c.max_trades_per_day + rng.randint(-6, 6), 2), 100))
    c.min_expected_edge_pct = min(max(c.min_expected_edge_pct + rng.uniform(-0.002, 0.003), 0.0), 0.05)
    c.kill_after_losses_n = int(min(max(c.kill_after_losses_n + rng.randint(-2, 2), 2), 20))
    c.kill_max_loss_streak_usd = min(max(c.kill_max_loss_streak_usd + rng.uniform(-20, 20), -300), -5)
    return c


def _build_indexes(records: list[dict[str, Any]]) -> tuple[list[dict[str, Any]], dict[str, tuple[list[datetime], list[float], list[float]]]]:
    signals: list[dict[str, Any]] = []
    ob_by_market: dict[str, list[tuple[datetime, float, float]]] = defaultdict(list)

    for rec in records:
        ch, payload = _channel_payload(rec)
        if ch == "pending_signals":
            s = _normalize_signal_payload(payload)
            if s:
                signals.append(s)
        elif ch == "polymarket_orderbook":
            normalized = _normalize_orderbook_payload(payload)
            if not normalized:
                continue
            market_id, ts, data = normalized
            mid = _f(data.get("mid_price"), -1.0)
            liq = _f(data.get("yes_volume_24h"), 0.0)
            if mid <= 0:
                continue
            ob_by_market[market_id].append((ts, mid, liq))

    signals.sort(key=lambda x: x["timestamp"])
    ob_idx: dict[str, tuple[list[datetime], list[float], list[float]]] = {}
    for market_id, arr in ob_by_market.items():
        arr.sort(key=lambda x: x[0])
        ob_idx[market_id] = ([a[0] for a in arr], [a[1] for a in arr], [a[2] for a in arr])
    return signals, ob_idx


def _nearest_at_or_before(tss: list[datetime], vals: list[float], ts: datetime) -> float | None:
    i = bisect_right(tss, ts) - 1
    if i < 0:
        return None
    return vals[i]


def _nearest_at_or_after(tss: list[datetime], vals: list[float], ts: datetime) -> float | None:
    i = bisect_left(tss, ts)
    if i >= len(vals):
        return None
    return vals[i]


def _simulate(signals: list[dict[str, Any]], ob_idx: dict[str, tuple[list[datetime], list[float], list[float]]], params: AutoResearchParams, capital: float) -> dict[str, Any]:
    equity = capital
    peak = capital
    max_dd = 0.0
    gross_pnl = 0.0
    net_pnl = 0.0
    fees = 0.0
    wins = 0
    losses = 0
    trades = 0
    skipped = defaultdict(int)
    trades_by_day: dict[str, int] = defaultdict(int)
    recent_net = deque(maxlen=max(2, params.kill_after_losses_n))
    kill_triggered = False

    for s in signals:
        if kill_triggered:
            skipped["killed"] += 1
            continue

        sid = s["signal_id"]
        _ = sid
        ts = s["timestamp"]
        market_id = s["market_id"]
        score = _f(s["score"])
        entry = _f(s["precio_entrada"], 0.5)
        target = _f(s["precio_objetivo"], entry)
        direction = s["direccion"]
        day = ts.strftime("%Y-%m-%d")

        if score < params.min_score:
            skipped["score"] += 1
            continue
        if not (params.min_price <= entry <= params.max_price):
            skipped["price"] += 1
            continue
        if trades_by_day[day] >= params.max_trades_per_day:
            skipped["trade_cap"] += 1
            continue

        expected_edge = abs(target - entry) / max(entry, 1e-9)
        if expected_edge < params.min_expected_edge_pct:
            skipped["edge"] += 1
            continue

        idx = ob_idx.get(market_id)
        if not idx:
            skipped["missing_market"] += 1
            continue
        tss, mids, liqs = idx
        liq_now = _nearest_at_or_before(tss, liqs, ts)
        if liq_now is None or liq_now < params.min_liquidity_usd:
            skipped["liquidity"] += 1
            continue

        exit_ts = ts + timedelta(minutes=params.horizon_minutes)
        exit_mid = _nearest_at_or_after(tss, mids, exit_ts)
        if exit_mid is None:
            skipped["no_exit"] += 1
            continue

        pnl_pct = (exit_mid - entry) / max(entry, 1e-9) if direction == "YES" else (entry - exit_mid) / max(entry, 1e-9)
        gross = params.position_size_usd * pnl_pct
        fee = params.position_size_usd * (params.fee_bps / 10_000.0) * 2.0
        net = gross - fee

        trades += 1
        trades_by_day[day] += 1
        fees += fee
        gross_pnl += gross
        net_pnl += net
        if net >= 0:
            wins += 1
        else:
            losses += 1
        recent_net.append(net)

        equity += net
        peak = max(peak, equity)
        if peak > 0:
            max_dd = max(max_dd, (peak - equity) / peak)

        if len(recent_net) >= params.kill_after_losses_n and sum(recent_net) <= params.kill_max_loss_streak_usd:
            kill_triggered = True

    win_rate = (wins / trades) if trades else 0.0
    avg = (net_pnl / trades) if trades else 0.0
    fee_ratio = (fees / abs(gross_pnl)) if abs(gross_pnl) > 1e-9 else 999.0
    returns = []
    # proxy for sharpe by per-trade return on size
    if trades > 0:
        mean_r = net_pnl / (trades * max(params.position_size_usd, 1e-9))
        # rough spread from win/loss balance
        variance_proxy = 0.0
        for _ in range(wins):
            variance_proxy += (0.01 - mean_r) ** 2
        for _ in range(losses):
            variance_proxy += (-0.01 - mean_r) ** 2
        std_r = math.sqrt(variance_proxy / max(trades - 1, 1))
        sharpe = mean_r / std_r if std_r > 1e-9 else 0.0
    else:
        sharpe = 0.0

    objective = (net_pnl / max(capital, 1e-9)) + (0.25 * sharpe) - (1.2 * max_dd) - (0.15 * min(fee_ratio, 10.0))
    return {
        "trades": trades,
        "wins": wins,
        "losses": losses,
        "win_rate": round(win_rate, 4),
        "gross_pnl_usd": round(gross_pnl, 4),
        "fees_usd": round(fees, 4),
        "net_pnl_usd": round(net_pnl, 4),
        "net_pnl_pct": round(net_pnl / max(capital, 1e-9), 4),
        "avg_trade_usd": round(avg, 4),
        "max_drawdown_pct": round(max_dd, 4),
        "fee_to_gross_ratio": round(fee_ratio, 4),
        "sharpe_proxy": round(sharpe, 4),
        "objective": round(objective, 6),
        "kill_triggered": kill_triggered,
        "skipped": dict(skipped),
    }


def _suspicious(metrics: dict[str, Any]) -> tuple[bool, str]:
    # crude anti-lookahead sanity checks
    if metrics["trades"] >= 40 and metrics["win_rate"] >= 0.92 and metrics["sharpe_proxy"] >= 4.0:
        return True, "suspiciously_perfect_results"
    if metrics["net_pnl_pct"] > 3.0 and metrics["max_drawdown_pct"] < 0.01:
        return True, "too_good_low_dd"
    return False, ""


def _split_signals(signals: list[dict[str, Any]], train_ratio: float) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    if not signals:
        return [], []
    n = len(signals)
    cut = int(max(1, min(n - 1, round(n * train_ratio))))
    return signals[:cut], signals[cut:]


def run_autoresearch(
    input_path: str,
    generations: int = 80,
    train_ratio: float = 0.7,
    seed: int = 42,
    capital: float = 1000.0,
    base_params: AutoResearchParams | None = None,
) -> dict[str, Any]:
    records = _load_records(input_path)
    signals, ob_idx = _build_indexes(records)
    train_s, val_s = _split_signals(signals, train_ratio=train_ratio)

    rng = random.Random(seed)
    best = base_params or AutoResearchParams()
    best_train = _simulate(train_s, ob_idx, best, capital)
    best_val = _simulate(val_s, ob_idx, best, capital)
    best_obj = best_val["objective"]

    history: list[dict[str, Any]] = []
    history.append(
        {
            "generation": 0,
            "accepted": True,
            "reason": "baseline",
            "params": best.to_dict(),
            "train": best_train,
            "validation": best_val,
        }
    )

    for g in range(1, max(1, generations) + 1):
        candidate = _mutate(best, rng)
        m_train = _simulate(train_s, ob_idx, candidate, capital)
        m_val = _simulate(val_s, ob_idx, candidate, capital)
        suspicious, reason = _suspicious(m_val)
        accepted = False
        why = "worse_than_best"
        if suspicious:
            why = reason
        elif m_val["objective"] > best_obj:
            accepted = True
            why = "improved_validation_objective"
            best = candidate
            best_obj = m_val["objective"]
            best_train = m_train
            best_val = m_val

        history.append(
            {
                "generation": g,
                "accepted": accepted,
                "reason": why,
                "params": candidate.to_dict(),
                "train": m_train,
                "validation": m_val,
            }
        )

    return {
        "created_at": datetime.now(timezone.utc).isoformat(),
        "input_file": input_path,
        "capital": capital,
        "generations": generations,
        "signals_total": len(signals),
        "signals_train": len(train_s),
        "signals_validation": len(val_s),
        "best_params": best.to_dict(),
        "best_train": best_train,
        "best_validation": best_val,
        "history": history,
    }

