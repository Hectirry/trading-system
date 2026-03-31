"""
Tests for Agent 6 — monitors/

Covers:
  HealthMonitor:    detects agent down, no spam, recovery
  DrawdownMonitor:  alerts at 8%, 15%, resets below 5%
  DailyReport:      correct data collection and format dispatch
"""
from __future__ import annotations

import asyncio
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
import pytest_asyncio

from agents.agent6_monitoring.monitors.drawdown_monitor import DrawdownMonitor
from agents.agent6_monitoring.monitors.health_monitor import HealthMonitor
from agents.agent6_monitoring.monitors.daily_report import DailyReportScheduler


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def make_mock_session(status: int = 200, json_data: dict | None = None):
    """Build an aiohttp-like mock session."""
    resp = AsyncMock()
    resp.status = status
    resp.json = AsyncMock(return_value=json_data or {})
    resp.__aenter__ = AsyncMock(return_value=resp)
    resp.__aexit__ = AsyncMock(return_value=False)

    session = MagicMock()
    session.get = MagicMock(return_value=resp)
    return session


# ---------------------------------------------------------------------------
# HealthMonitor tests
# ---------------------------------------------------------------------------

class TestHealthMonitor:

    @pytest.mark.asyncio
    async def test_health_monitor_detecta_agente_caido(self):
        """When an agent returns non-200, 'agente_caido' alert is fired."""
        alerts = []

        async def capture_alert(tipo: str, data: dict):
            alerts.append((tipo, data))

        session = make_mock_session(status=503)
        monitor = HealthMonitor(alert_callback=capture_alert, http_session=session)

        await monitor.check_all()

        down_alerts = [a for a in alerts if a[0] == "agente_caido"]
        assert len(down_alerts) == 5  # all monitored agents should alert

    @pytest.mark.asyncio
    async def test_health_monitor_no_spam_mismo_agente(self):
        """A downed agent only fires one alert until it recovers."""
        alerts = []

        async def capture_alert(tipo: str, data: dict):
            alerts.append((tipo, data))

        session = make_mock_session(status=503)
        monitor = HealthMonitor(alert_callback=capture_alert, http_session=session)

        # Two consecutive checks with all agents down
        await monitor.check_all()
        await monitor.check_all()

        down_alerts = [a for a in alerts if a[0] == "agente_caido"]
        # Should still be 5, not 10
        assert len(down_alerts) == 5

    @pytest.mark.asyncio
    async def test_health_monitor_recovery_alert(self):
        """Recovery fires 'agente_recuperado' alert after agent comes back up."""
        alerts = []

        async def capture_alert(tipo: str, data: dict):
            alerts.append((tipo, data))

        # First check: all down
        down_session = make_mock_session(status=503)
        monitor = HealthMonitor(alert_callback=capture_alert, http_session=down_session)
        await monitor.check_all()

        # Second check: all up
        up_session = make_mock_session(status=200, json_data={"uptime_seconds": 120})
        monitor._session = up_session
        await monitor.check_all()

        recovered = [a for a in alerts if a[0] == "agente_recuperado"]
        assert len(recovered) == 5

    @pytest.mark.asyncio
    async def test_health_monitor_agentes_arriba_no_alerta(self):
        """No alerts fired when all agents are healthy."""
        alerts = []

        async def capture_alert(tipo: str, data: dict):
            alerts.append((tipo, data))

        session = make_mock_session(status=200, json_data={"status": "ok"})
        monitor = HealthMonitor(alert_callback=capture_alert, http_session=session)
        await monitor.check_all()

        assert len(alerts) == 0

    @pytest.mark.asyncio
    async def test_get_status_refleja_estado_actual(self):
        """get_status returns current up/down state per agent."""
        session = make_mock_session(status=200)
        monitor = HealthMonitor(alert_callback=AsyncMock(), http_session=session)
        await monitor.check_all()

        status = monitor.get_status()
        assert set(status.keys()) == {
            "agent1_ingestion", "agent2a_polymarket", "agent2b_confirmations",
            "agent3_risk", "agent4_execution",
        }
        assert all(v is True for v in status.values())

    @pytest.mark.asyncio
    async def test_health_monitor_alerta_degradacion_silenciosa(self):
        """Stale source data triggers degradacion_silenciosa alert once."""
        alerts = []

        async def capture_alert(tipo: str, data: dict):
            alerts.append((tipo, data))

        stale_data = {
            "source_health": {
                "polymarket": {"stale_seconds": 500},
                "binance": {"stale_seconds": 10},
                "gold": {"stale_seconds": 10},
            }
        }
        session = make_mock_session(status=200, json_data=stale_data)
        monitor = HealthMonitor(alert_callback=capture_alert, http_session=session)
        await monitor.check_all()
        await monitor.check_all()  # no spam

        degraded = [a for a in alerts if a[0] == "degradacion_silenciosa"]
        assert len(degraded) == 1
        assert degraded[0][1]["agente"] == "agent1_ingestion"
        assert degraded[0][1]["stream"] == "polymarket"

    @pytest.mark.asyncio
    async def test_health_monitor_degradacion_resuelta(self):
        """When stale condition clears, degradacion_resuelta is emitted once."""
        alerts = []

        async def capture_alert(tipo: str, data: dict):
            alerts.append((tipo, data))

        stale_session = make_mock_session(
            status=200,
            json_data={
                "source_health": {
                    "polymarket": {"stale_seconds": 400},
                    "binance": {"stale_seconds": 10},
                    "gold": {"stale_seconds": 10},
                }
            },
        )
        monitor = HealthMonitor(alert_callback=capture_alert, http_session=stale_session)
        await monitor.check_all()

        ok_session = make_mock_session(
            status=200,
            json_data={
                "source_health": {
                    "polymarket": {"stale_seconds": 20},
                    "binance": {"stale_seconds": 10},
                    "gold": {"stale_seconds": 10},
                }
            },
        )
        monitor._session = ok_session
        await monitor.check_all()

        resolved = [a for a in alerts if a[0] == "degradacion_resuelta"]
        assert len(resolved) == 1
        assert resolved[0][1]["agente"] == "agent1_ingestion"


# ---------------------------------------------------------------------------
# DrawdownMonitor tests
# ---------------------------------------------------------------------------

class TestDrawdownMonitor:

    def _make_monitor(
        self,
        dd_pct: float,
        capital: float = 900.0,
        medio: float = 8.0,
        critico: float = 15.0,
    ):
        alerts = []

        async def capture(tipo: str, data: dict):
            alerts.append((tipo, data))

        session = make_mock_session(
            status=200,
            json_data={
                "drawdown_actual_pct": dd_pct,
                "capital_disponible": capital,
            },
        )
        monitor = DrawdownMonitor(
            alert_callback=capture,
            http_session=session,
            threshold_medio_pct=medio,
            threshold_critico_pct=critico,
        )
        return monitor, alerts

    @pytest.mark.asyncio
    async def test_drawdown_alerta_sobre_8pct(self):
        """drawdown_medio alert fires when drawdown > 8%."""
        monitor, alerts = self._make_monitor(dd_pct=9.0)
        await monitor.check()

        tipos = [a[0] for a in alerts]
        assert "drawdown_medio" in tipos
        assert "drawdown_critico" not in tipos

    @pytest.mark.asyncio
    async def test_drawdown_critico_sobre_15pct(self):
        """drawdown_critico alert fires when drawdown > 15%."""
        monitor, alerts = self._make_monitor(dd_pct=16.0)
        await monitor.check()

        tipos = [a[0] for a in alerts]
        assert "drawdown_critico" in tipos

    @pytest.mark.asyncio
    async def test_drawdown_critico_no_dispara_medio_por_separado(self):
        """When critical fires, medio is not sent as a separate alert."""
        monitor, alerts = self._make_monitor(dd_pct=16.0)
        await monitor.check()

        # Only one alert (critico), not two
        assert len(alerts) == 1
        assert alerts[0][0] == "drawdown_critico"

    @pytest.mark.asyncio
    async def test_drawdown_no_spam_mismo_nivel(self):
        """Same threshold does not fire twice without a reset."""
        monitor, alerts = self._make_monitor(dd_pct=9.0)
        await monitor.check()
        await monitor.check()  # still 9%, already alerted

        assert len(alerts) == 1

    @pytest.mark.asyncio
    async def test_drawdown_reset_bajo_5pct(self):
        """Alerts re-arm after drawdown drops below 5%."""
        monitor, alerts = self._make_monitor(dd_pct=9.0)
        await monitor.check()
        assert len(alerts) == 1  # medio alert sent

        # Simulate drawdown dropping below reset threshold
        monitor._session = make_mock_session(
            status=200,
            json_data={"drawdown_actual_pct": 3.0, "capital_disponible": 970.0},
        )
        await monitor.check()
        assert not monitor.alerted_medio
        assert not monitor.alerted_critico

        # Rise again — should fire again
        monitor._session = make_mock_session(
            status=200,
            json_data={"drawdown_actual_pct": 10.0, "capital_disponible": 900.0},
        )
        await monitor.check()
        assert len(alerts) == 2

    @pytest.mark.asyncio
    async def test_drawdown_sin_alerta_bajo_umbral(self):
        """No alert when drawdown is comfortably below threshold."""
        monitor, alerts = self._make_monitor(dd_pct=4.0)
        await monitor.check()

        assert len(alerts) == 0

    @pytest.mark.asyncio
    async def test_drawdown_fetch_error_mantiene_ultimo_valor(self):
        """If health endpoint fails, last known drawdown is retained."""
        monitor, _ = self._make_monitor(dd_pct=5.0)
        await monitor.check()
        assert monitor.current_drawdown_pct == 5.0

        # Simulate network error
        bad_session = MagicMock()
        bad_session.get = MagicMock(side_effect=Exception("timeout"))
        monitor._session = bad_session

        await monitor.check()
        assert monitor.current_drawdown_pct == 5.0  # unchanged


# ---------------------------------------------------------------------------
# DailyReportScheduler tests
# ---------------------------------------------------------------------------

class TestDailyReportScheduler:

    @pytest.mark.asyncio
    async def test_daily_report_formato_correcto(self):
        """send_report dispatches 'reporte_diario' with expected keys."""
        alerts = []

        async def capture(tipo: str, data: dict):
            alerts.append((tipo, data))

        session = make_mock_session(
            status=200,
            json_data={
                "capital_disponible": 950.0,
                "drawdown_actual_pct": 5.0,
            },
        )
        counts = {
            "executed": 10,
            "wins": 7,
            "generated": 20,
            "approved": 12,
        }
        scheduler = DailyReportScheduler(
            alert_callback=capture,
            http_session=session,
            signal_counts_ref=counts,
        )
        await scheduler.send_report()

        assert len(alerts) == 1
        tipo, data = alerts[0]
        assert tipo == "reporte_diario"
        assert "pnl" in data
        assert "trades" in data
        assert data["trades"] == 10
        assert "wr" in data
        assert abs(data["wr"] - 0.7) < 1e-6

    @pytest.mark.asyncio
    async def test_daily_report_wr_cero_sin_trades(self):
        """Win rate is 0 when no trades executed."""
        alerts = []

        async def capture(tipo: str, data: dict):
            alerts.append((tipo, data))

        session = make_mock_session(status=200, json_data={})
        scheduler = DailyReportScheduler(
            alert_callback=capture,
            http_session=session,
            signal_counts_ref={},
        )
        await scheduler.send_report()

        _, data = alerts[0]
        assert data["wr"] == 0.0
        assert data["trades"] == 0

    @pytest.mark.asyncio
    async def test_daily_report_fetch_error_no_crash(self):
        """If Agent 3 health fails, report still sends with zero PnL."""
        alerts = []

        async def capture(tipo: str, data: dict):
            alerts.append((tipo, data))

        bad_session = MagicMock()
        bad_session.get = MagicMock(side_effect=Exception("connection refused"))
        scheduler = DailyReportScheduler(
            alert_callback=capture,
            http_session=bad_session,
            signal_counts_ref={},
        )
        await scheduler.send_report()

        assert len(alerts) == 1
        _, data = alerts[0]
        assert data["pnl"] == 0.0

    @pytest.mark.asyncio
    async def test_daily_report_snapshot_now(self):
        """snapshot_now returns a real-time KPI dict without sending alerts."""
        session = make_mock_session(
            status=200,
            json_data={"capital_disponible": 1000.0, "drawdown_actual_pct": 0.0},
        )
        scheduler = DailyReportScheduler(
            alert_callback=AsyncMock(),
            http_session=session,
            signal_counts_ref={"executed": 3, "approved": 5, "generated": 9},
        )
        data = await scheduler.snapshot_now()
        assert "fecha" in data
        assert "generadas" in data
        assert "ejecutadas" in data
