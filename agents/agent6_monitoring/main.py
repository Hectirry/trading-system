"""
Agent 6 — Monitoring & Alerts main entry point.

Runs four monitors in parallel:
  - HealthMonitor:         polls core agents every 60s
  - SignalMonitor:         real-time Redis subscription
  - DrawdownMonitor:       polls Agent 3 every 30s
  - DailyReportScheduler: fires at 23:00 UTC

Sends all alerts via Telegram (falls back to logging when credentials missing).
Uses Haiku 4.5 to format alert messages (rate-limited to 30 calls/hour).

Run:
    python -m agents.agent6_monitoring.main
"""
from __future__ import annotations

import asyncio
import json
import os
import signal
import sys
from collections import defaultdict
from datetime import datetime, timezone

import aiohttp
import redis.asyncio as aioredis
import structlog
from aiohttp import web

from agents.agent6_monitoring.monitors.daily_report import DailyReportScheduler
from agents.agent6_monitoring.monitors.drawdown_monitor import DrawdownMonitor
from agents.agent6_monitoring.monitors.health_monitor import HealthMonitor
from agents.agent6_monitoring.monitors.signal_monitor import SignalMonitor
from agents.agent6_monitoring.telegram.bot import TelegramBot
from agents.agent6_monitoring.telegram.formatter import AlertFormatter
from config.settings import get_settings

# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------
os.makedirs("logs", exist_ok=True)
_log_file = open("logs/agent6.jsonl", "a", buffering=1)
structlog.configure(
    processors=[
        structlog.processors.TimeStamper(fmt="iso"),
        structlog.stdlib.add_log_level,
        structlog.processors.StackInfoRenderer(),
        structlog.processors.format_exc_info,
        structlog.processors.JSONRenderer(),
    ],
    wrapper_class=structlog.BoundLogger,
    context_class=dict,
    logger_factory=structlog.WriteLoggerFactory(file=_log_file),
)
logger = structlog.get_logger(__name__)

# ---------------------------------------------------------------------------
# Shared state
# ---------------------------------------------------------------------------
_start_time = datetime.now(timezone.utc)
_signal_counts: dict[str, int] = defaultdict(int)


# ---------------------------------------------------------------------------
# Alert pipeline
# ---------------------------------------------------------------------------

def _build_alert_callback(bot: TelegramBot, formatter: AlertFormatter):
    async def send_alert(alert_type: str, data: dict) -> None:
        try:
            text = formatter.format_alert(alert_type, data)
            await bot.send(text)
            logger.info("alert_sent", alert_type=alert_type)
        except Exception as exc:
            logger.error("alert_pipeline_error", alert_type=alert_type, error=str(exc))

    return send_alert


# ---------------------------------------------------------------------------
# Health check server
# ---------------------------------------------------------------------------

async def health_handler(request: web.Request) -> web.Response:
    health_mon: HealthMonitor = request.app["health_monitor"]
    dd_mon: DrawdownMonitor = request.app["drawdown_monitor"]
    formatter: AlertFormatter = request.app["formatter"]
    bot: TelegramBot = request.app["bot"]

    body = {
        "status": "ok",
        "agent": "agent6_monitoring",
        "uptime_seconds": round(
            (datetime.now(timezone.utc) - _start_time).total_seconds(), 1
        ),
        "agents_status": health_mon.get_status(),
        "agents_poll_latency_ms": health_mon.get_poll_latency_ms(),
        "degradacion_silenciosa": health_mon.get_degradation_status(),
        "drawdown_pct": dd_mon.current_drawdown_pct,
        "signal_counts": dict(_signal_counts),
        "formatter_stats": formatter.stats,
        "telegram_stats": bot.stats,
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }
    return web.Response(text=json.dumps(body), content_type="application/json")


async def kpi_daily_handler(request: web.Request) -> web.Response:
    daily_report: DailyReportScheduler = request.app["daily_report"]
    redis_client = request.app["redis_client"]
    latest = daily_report.last_report

    if latest is None:
        try:
            raw = await redis_client.get("monitoring:kpi:daily:latest")
            if raw:
                latest = json.loads(raw)
        except Exception:
            latest = None

    body = {
        "status": "ok",
        "agent": "agent6_monitoring",
        "kpi_daily_latest": latest,
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }
    return web.Response(text=json.dumps(body), content_type="application/json")


async def kpi_dashboard_handler(request: web.Request) -> web.Response:
    html = """
    <!doctype html>
    <html lang="es">
    <head>
      <meta charset="utf-8" />
      <meta name="viewport" content="width=device-width,initial-scale=1" />
      <title>Trading Agents Dashboard</title>
      <style>
        :root{
          --bg:#f5f7fb;--card:#ffffff;--line:#dde3ee;--text:#101828;--muted:#475467;
          --ok:#067647;--bad:#b42318;--warn:#b54708;--accent:#175cd3;
        }
        *{box-sizing:border-box}
        body{
          margin:0;padding:24px;background:
          radial-gradient(circle at 5% 10%, #dde8ff 0, transparent 25%),
          radial-gradient(circle at 95% 95%, #ffe8cf 0, transparent 22%), var(--bg);
          color:var(--text);font-family: ui-sans-serif, -apple-system, "Segoe UI", Roboto, Arial, sans-serif;
        }
        .wrap{max-width:1200px;margin:0 auto}
        h1{margin:0 0 6px 0;font-size:26px}
        .sub{margin:0 0 18px 0;color:var(--muted);font-size:14px}
        .grid{display:grid;gap:12px}
        .kpi{grid-template-columns:repeat(auto-fit,minmax(220px,1fr));margin-bottom:12px}
        .agents{grid-template-columns:repeat(auto-fit,minmax(180px,1fr));margin-bottom:12px}
        .two{grid-template-columns:2fr 1fr}
        @media(max-width:900px){.two{grid-template-columns:1fr}}
        .card{
          background:var(--card);border:1px solid var(--line);border-radius:14px;padding:14px;
          box-shadow:0 2px 8px rgba(16,24,40,.06)
        }
        .label{font-size:12px;color:var(--muted)}
        .value{font-size:26px;font-weight:700;line-height:1.15;margin-top:4px}
        .value.small{font-size:18px}
        .row{display:flex;justify-content:space-between;gap:8px;align-items:center}
        .pill{font-size:12px;padding:2px 8px;border-radius:999px;border:1px solid var(--line)}
        .ok{color:var(--ok);background:#ecfdf3;border-color:#abefc6}
        .bad{color:var(--bad);background:#fef3f2;border-color:#fecdca}
        .warn{color:var(--warn);background:#fffaeb;border-color:#fedf89}
        table{width:100%;border-collapse:collapse;font-size:13px}
        th,td{padding:8px;border-bottom:1px solid var(--line);text-align:left}
        th{font-size:12px;color:var(--muted);font-weight:600}
        .footer{font-size:12px;color:var(--muted);margin-top:10px}
      </style>
    </head>
    <body>
      <div class="wrap">
        <h1>Trading Agents Dashboard</h1>
        <p class="sub">Estado operativo en vivo (refresh cada 10s)</p>

        <section class="grid kpi">
          <article class="card"><div class="label">Revenue Total</div><div id="rev-total" class="value">$0.00</div></article>
          <article class="card"><div class="label">PnL Día</div><div id="pnl-day" class="value">$0.00</div></article>
          <article class="card"><div class="label">Posiciones Abiertas</div><div id="open-pos" class="value">0</div></article>
          <article class="card"><div class="label">Posiciones Cerradas</div><div id="closed-pos" class="value">0</div></article>
          <article class="card"><div class="label">Signals G / A / E / R</div><div id="funnel" class="value small">0 / 0 / 0 / 0</div></article>
          <article class="card"><div class="label">Win Rate / PF</div><div id="wr-pf" class="value small">0% / 0.00</div></article>
        </section>

        <section class="grid agents" id="agents-grid"></section>

        <section class="grid two">
          <article class="card">
            <div class="row"><strong>Staleness por Fuente</strong><span id="degradation-pill" class="pill ok">Sin degradación</span></div>
            <table>
              <thead><tr><th>Fuente</th><th>Stale (s)</th></tr></thead>
              <tbody id="staleness-body"></tbody>
            </table>
          </article>
          <article class="card">
            <strong>Ejecución</strong>
            <table>
              <tbody>
                <tr><th>Approval rate</th><td id="approval-rate">0%</td></tr>
                <tr><th>Execution rate</th><td id="execution-rate">0%</td></tr>
                <tr><th>Live / Dry Run</th><td id="live-dry">0 / 0</td></tr>
                <tr><th>Canceladas</th><td id="cancelled">0</td></tr>
                <tr><th>Drawdown</th><td id="drawdown">0.0%</td></tr>
              </tbody>
            </table>
          </article>
        </section>

        <p id="updated-at" class="footer">Actualizando...</p>
      </div>

      <script>
        const $ = (id) => document.getElementById(id);
        const fmtMoney = (n) => `$${Number(n || 0).toLocaleString("en-US", {minimumFractionDigits: 2, maximumFractionDigits: 2})}`;
        const fmtPct = (n) => `${(Number(n || 0) * 100).toFixed(1)}%`;

        function trendClass(n){
          if (Number(n) > 0) return "ok";
          if (Number(n) < 0) return "bad";
          return "";
        }

        function setText(id, text, cls){
          const el = $(id);
          if (!el) return;
          el.textContent = text;
          if (cls !== undefined) {
            el.classList.remove("ok", "bad");
            if (cls) el.classList.add(cls);
          }
        }

        function renderAgents(health, kpi){
          const agents = health?.agents_status || {};
          const extra = kpi?.agent_status || {};
          const latency = health?.agents_poll_latency_ms || {};
          const degrad = health?.degradacion_silenciosa || {};
          const names = ["agent1_ingestion","agent2a_polymarket","agent2b_confirmations","agent3_risk","agent4_execution","agent5_portfolio","agent6_monitoring"];
          const html = names.map((name) => {
            const up = Boolean(name in agents ? agents[name] : extra[name]);
            const d = Boolean(degrad[name]);
            const lat = Number(latency[name] || 0).toFixed(1);
            const statusClass = up ? "ok" : "bad";
            const statusText = up ? "UP" : "DOWN";
            const degrPill = d ? `<span class="pill warn">Degradado</span>` : `<span class="pill ok">Normal</span>`;
            return `
              <article class="card">
                <div class="row">
                  <strong>${name}</strong>
                  <span class="pill ${statusClass}">${statusText}</span>
                </div>
                <div class="label">Latencia poll: ${lat} ms</div>
                <div style="margin-top:8px">${degrPill}</div>
              </article>`;
          }).join("");
          $("agents-grid").innerHTML = html;
        }

        function renderStaleness(kpi){
          const rows = [
            ["Polymarket", kpi?.stale_polymarket_s],
            ["Binance", kpi?.stale_binance_s],
            ["Gold", kpi?.stale_gold_s],
            ["Orderbook", kpi?.stale_orderbook_s],
            ["CVD", kpi?.stale_cvd_s],
          ];
          $("staleness-body").innerHTML = rows.map(([name, v]) => {
            const val = (v === null || v === undefined) ? "-" : Number(v).toFixed(1);
            return `<tr><th>${name}</th><td>${val}</td></tr>`;
          }).join("");
        }

        async function refresh(){
          try {
            const [healthRes, kpiRes] = await Promise.all([
              fetch("/health"),
              fetch("/kpi/now"),
            ]);
            const health = await healthRes.json();
            const kpi = (await kpiRes.json())?.kpi_now || {};

            setText("rev-total", fmtMoney(kpi.revenue_total_usd), trendClass(kpi.revenue_total_usd));
            setText("pnl-day", `${fmtMoney(kpi.pnl)} (${Number(kpi.pnl_pct || 0).toFixed(2)}%)`, trendClass(kpi.pnl));
            setText("open-pos", String(kpi.posiciones_abiertas || 0));
            setText("closed-pos", String(kpi.posiciones_cerradas || 0));
            setText("funnel", `${kpi.generadas || 0} / ${kpi.aprobadas || 0} / ${kpi.ejecutadas || 0} / ${kpi.rechazadas || 0}`);
            setText("wr-pf", `${fmtPct(kpi.wr)} / ${(Number(kpi.pf || 0)).toFixed(2)}`);

            setText("approval-rate", fmtPct(kpi.approval_rate));
            setText("execution-rate", fmtPct(kpi.execution_rate));
            setText("live-dry", `${kpi.executed_live || 0} / ${kpi.executed_dry_run || 0}`);
            setText("cancelled", String(kpi.cancelled || 0));
            setText("drawdown", `${Number(health.drawdown_pct || 0).toFixed(2)}%`);

            renderAgents(health, kpi);
            renderStaleness(kpi);

            const anyDegradation = Object.values(health?.degradacion_silenciosa || {}).some(Boolean);
            const pill = $("degradation-pill");
            pill.classList.remove("ok", "warn");
            if (anyDegradation) {
              pill.classList.add("warn");
              pill.textContent = "Degradación detectada";
            } else {
              pill.classList.add("ok");
              pill.textContent = "Sin degradación";
            }

            $("updated-at").textContent = `Última actualización: ${new Date().toLocaleString()}`;
          } catch (err) {
            $("updated-at").textContent = `Error de actualización: ${String(err)}`;
          }
        }

        refresh();
        setInterval(refresh, 10000);
      </script>
    </body>
    </html>
    """
    return web.Response(text=html, content_type="text/html")


async def kpi_now_handler(request: web.Request) -> web.Response:
    daily_report: DailyReportScheduler = request.app["daily_report"]
    try:
        snapshot = await daily_report.snapshot_now()
    except Exception as exc:
        body = {
            "status": "error",
            "error": str(exc),
            "timestamp": datetime.now(timezone.utc).isoformat(),
        }
        return web.Response(text=json.dumps(body), content_type="application/json", status=500)

    body = {
        "status": "ok",
        "agent": "agent6_monitoring",
        "kpi_now": snapshot,
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }
    return web.Response(text=json.dumps(body), content_type="application/json")


async def start_health_server(
    host: str, port: int, ctx: dict
) -> web.AppRunner:
    app = web.Application()
    app.update(ctx)
    app.router.add_get("/health", health_handler)
    app.router.add_get("/kpi/daily", kpi_daily_handler)
    app.router.add_get("/kpi/now", kpi_now_handler)
    app.router.add_get("/kpi/dashboard", kpi_dashboard_handler)
    runner = web.AppRunner(app)
    await runner.setup()
    await web.TCPSite(runner, host, port).start()
    logger.info("health_check_started", host=host, port=port)
    return runner


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

async def main() -> None:
    settings = get_settings()

    # --- Telegram credentials ---
    tg_token = settings.telegram_bot_token
    tg_chat_id = settings.telegram_chat_id
    haiku_max = settings.haiku_max_calls_per_hour
    health_port = settings.monitoring_health_port
    dd_thresh_medio = settings.alert_drawdown_medio
    dd_thresh_critico = settings.alert_drawdown_critico
    daily_hour = settings.daily_report_hour_utc

    logger.info(
        "agent6_starting",
        telegram_enabled=bool(tg_token and tg_chat_id),
        health_port=health_port,
    )

    # --- HTTP session (shared) ---
    http_session = aiohttp.ClientSession()

    # --- Telegram bot + formatter ---
    bot = TelegramBot(token=tg_token, chat_id=tg_chat_id, http_session=http_session)
    formatter = AlertFormatter(
        api_key=settings.anthropic_api_key,
        max_calls_per_hour=haiku_max,
    )
    alert_callback = _build_alert_callback(bot, formatter)

    # --- Redis ---
    try:
        redis_client = aioredis.Redis(
            host=settings.redis_host,
            port=settings.redis_port,
            db=settings.redis_db,
            password=settings.redis_password or None,
            decode_responses=True,
        )
        await redis_client.ping()
        logger.info("redis_connected")
    except Exception as exc:
        logger.critical("redis_connection_failed", error=str(exc))
        raise

    # --- Monitors ---
    health_monitor = HealthMonitor(
        alert_callback=alert_callback,
        http_session=http_session,
    )
    signal_monitor = SignalMonitor(
        redis=redis_client,
        alert_callback=alert_callback,
        shared_counts=_signal_counts,
    )
    drawdown_monitor = DrawdownMonitor(
        alert_callback=alert_callback,
        http_session=http_session,
        threshold_medio_pct=dd_thresh_medio,
        threshold_critico_pct=dd_thresh_critico,
    )
    daily_report = DailyReportScheduler(
        alert_callback=alert_callback,
        http_session=http_session,
        redis_client=redis_client,
        report_hour_utc=daily_hour,
        signal_counts_ref=_signal_counts,
    )

    # --- Shutdown handler ---
    stop_event = asyncio.Event()

    def _handle_signal(sig: signal.Signals) -> None:
        logger.info("agent6_shutdown_signal", signal=sig.name)
        stop_event.set()

    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, _handle_signal, sig)

    # --- Health server ---
    runner = await start_health_server(
        settings.health_check_host,
        health_port,
        ctx={
            "health_monitor": health_monitor,
            "drawdown_monitor": drawdown_monitor,
            "daily_report": daily_report,
            "redis_client": redis_client,
            "formatter": formatter,
            "bot": bot,
        },
    )

    # --- Startup message ---
    await health_monitor.check_all()
    agent_status = health_monitor.get_status()
    estado_str = " | ".join(
        f"{a}: {'✅' if up else '❌'}" for a, up in agent_status.items()
    )
    await bot.send_now(
        formatter.format_alert("arranque", {"emoji": "🚀", "estado_agentes": estado_str})
    )

    # --- Sender task ---
    sender_task = asyncio.create_task(bot.run_sender(stop_event))

    logger.info("agent6_running")

    # --- Main loop ---
    await asyncio.gather(
        health_monitor.run(stop_event),
        signal_monitor.run(stop_event),
        drawdown_monitor.run(stop_event),
        daily_report.run(stop_event),
        return_exceptions=True,
    )

    await sender_task

    # --- Graceful shutdown ---
    uptime = str(datetime.now(timezone.utc) - _start_time).split(".")[0]
    await bot.send_now(
        formatter.format_alert("parada", {"emoji": "🔴", "uptime": uptime})
    )

    await runner.cleanup()
    await redis_client.aclose()
    await http_session.close()

    logger.info(
        "agent6_stopped",
        signal_counts=dict(_signal_counts),
        formatter_stats=formatter.stats,
        telegram_stats=bot.stats,
    )


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        sys.exit(0)
