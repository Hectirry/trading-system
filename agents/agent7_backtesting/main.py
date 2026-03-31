"""
Agent 7 - Backtesting / Replay utility.

Usage:
  python -m agents.agent7_backtesting.main record --minutes 60 --output data/backtests/session.ndjson
  python -m agents.agent7_backtesting.main run --input data/backtests/session.ndjson --horizon-minutes 60
"""
from __future__ import annotations

import argparse
import asyncio
import json
import os
from datetime import datetime, timezone

import redis.asyncio as aioredis
import structlog

from agents.agent7_backtesting.engine import replay_backtest
from agents.agent7_backtesting.autoresearch import run_autoresearch
from agents.agent7_backtesting.recorder import record_channels
from config.settings import get_settings

logger = structlog.get_logger(__name__)


def _parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description="Agent 7 backtesting toolkit")
    sub = p.add_subparsers(dest="cmd", required=True)

    p_record = sub.add_parser("record", help="Record Redis streams to NDJSON")
    p_record.add_argument("--minutes", type=int, default=30)
    p_record.add_argument("--output", type=str, default="")
    p_record.add_argument("--channels", type=str, default="")

    p_run = sub.add_parser("run", help="Run replay backtest from NDJSON")
    p_run.add_argument("--input", type=str, required=True)
    p_run.add_argument("--horizon-minutes", type=int, default=60)
    p_run.add_argument("--capital", type=float, default=1000.0)
    p_run.add_argument("--default-size-usd", type=float, default=100.0)
    p_run.add_argument("--output", type=str, default="")

    p_auto = sub.add_parser("autoresearch", help="Auto-iterate parameter search on NDJSON")
    p_auto.add_argument("--input", type=str, required=True)
    p_auto.add_argument("--generations", type=int, default=80)
    p_auto.add_argument("--train-ratio", type=float, default=0.7)
    p_auto.add_argument("--capital", type=float, default=1000.0)
    p_auto.add_argument("--seed", type=int, default=42)
    p_auto.add_argument("--output", type=str, default="")
    return p


async def _run_record(args: argparse.Namespace) -> int:
    settings = get_settings()
    redis_client = aioredis.Redis(
        host=settings.redis_host,
        port=settings.redis_port,
        db=settings.redis_db,
        password=settings.redis_password or None,
        decode_responses=True,
    )
    await redis_client.ping()

    output = args.output
    if not output:
        stamp = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
        output = f"data/backtests/session_{stamp}.ndjson"

    channels = [c.strip() for c in args.channels.split(",") if c.strip()] if args.channels else None
    result = await record_channels(
        redis_client=redis_client,
        output_path=output,
        channels=channels,
        duration_seconds=max(1, int(args.minutes)) * 60,
    )
    await redis_client.aclose()
    print(json.dumps(result, ensure_ascii=True))
    return 0


def _run_backtest(args: argparse.Namespace) -> int:
    summary, trades = replay_backtest(
        input_path=args.input,
        horizon_minutes=max(1, int(args.horizon_minutes)),
        capital_inicial=float(args.capital),
        default_size_usd=float(args.default_size_usd),
    )
    out_payload = {
        "summary": summary.to_dict(),
        "trades": [
            {
                "signal_id": t.signal_id,
                "tipo": t.tipo,
                "market_id": t.market_id,
                "direction": t.direction,
                "ts_entry": t.ts_entry.isoformat(),
                "ts_exit": t.ts_exit.isoformat(),
                "entry_price": t.entry_price,
                "exit_price": t.exit_price,
                "size_usd": t.size_usd,
                "pnl_usd": t.pnl_usd,
                "pnl_pct": t.pnl_pct,
            }
            for t in trades
        ],
    }

    output = args.output
    if not output:
        base = os.path.splitext(args.input)[0]
        output = f"{base}.report.json"
    os.makedirs(os.path.dirname(output) or ".", exist_ok=True)
    with open(output, "w", encoding="utf-8") as f:
        json.dump(out_payload, f, ensure_ascii=True, indent=2)

    print(json.dumps(summary.to_dict(), ensure_ascii=True))
    print(f"report_written={output}")
    return 0


def _run_autoresearch(args: argparse.Namespace) -> int:
    report = run_autoresearch(
        input_path=args.input,
        generations=max(1, int(args.generations)),
        train_ratio=float(args.train_ratio),
        seed=int(args.seed),
        capital=float(args.capital),
    )
    output = args.output
    if not output:
        base = os.path.splitext(args.input)[0]
        output = f"{base}.autoresearch.json"
    os.makedirs(os.path.dirname(output) or ".", exist_ok=True)
    with open(output, "w", encoding="utf-8") as f:
        json.dump(report, f, ensure_ascii=True, indent=2)

    summary = {
        "created_at": report["created_at"],
        "input_file": report["input_file"],
        "generations": report["generations"],
        "signals_total": report["signals_total"],
        "best_params": report["best_params"],
        "best_validation": report["best_validation"],
    }
    print(json.dumps(summary, ensure_ascii=True))
    print(f"report_written={output}")
    return 0


def main() -> int:
    args = _parser().parse_args()
    if args.cmd == "record":
        return asyncio.run(_run_record(args))
    if args.cmd == "run":
        return _run_backtest(args)
    if args.cmd == "autoresearch":
        return _run_autoresearch(args)
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
