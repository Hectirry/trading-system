# Trading System Multiagente v2.0

## Sistema
Trading cuantitativo en Polymarket (prediction markets).
VPS: Hostinger KVM 1, Frankfurt. Capital: $1,000 USDC en Polygon via MetaMask.
Colombia, VPN Mullvad activa.

## 8 Agentes (arquitectura actual)
- Agent 1: Data Ingestion — Haiku 4.5 (solo anomalías) — COMPLETO (en producción)
- Agent 2A: Polymarket Specialist — sin LLM — COMPLETO
- Agent 2B: Confirmations + Research — sin LLM (heurístico) — COMPLETO
- Agent 3: Risk Manager — Sonnet 4.6 — COMPLETO
- Agent 4: Execution Engine — sin LLM — COMPLETO (dry_run por defecto)
- Agent 5: Portfolio Manager — Sonnet 4.6 — COMPLETO (en producción)
- Agent 6: Monitoring — Haiku 4.5 — COMPLETO (en producción)
- Agent 7: Backtesting + Auto-Research — COMPLETO

## Capital
- Polymarket: $800 (ejecución principal)
- Binance BTC/ETH: señal CVD confirmatoria, sin capital directo
- XAU/USD: señal geopolítica confirmatoria, sin capital directo
- Reserva: $200 buffer gas y slippage
Crypto y Oro son SOLO confirmación en Fases 0-2. Capital directo en Fase 3 si hay edge probado.

## Redis pub/sub (stream interno entre agentes)
Canales: market_events | polymarket_orderbook | cvd_signals | gold_prices | anomalies
Canales nuevos arquitectura 2A/2B:
- candidate_signals (Agent 2A -> Agent 2B)
- enriched_signals (Agent 2B -> Agent 3)

Estructura MarketEvent:
- event_id: uuid4
- timestamp: UTC datetime
- source: polymarket | binance | gold
- event_type: orderbook_update | trade | cvd_update | price_tick | anomaly
- market_id: str
- data: dict (payload específico)
- is_anomaly: bool
- anomaly_label: str | None

Payload orderbook_update: yes_best_bid, yes_best_ask, no_best_bid, no_best_ask,
yes_volume_24h, no_volume_24h, spread, mid_price, liquidity_score

Payload cvd_update: symbol, cvd, cvd_delta_1m, price, cvd_divergence, absorption_signal

Payload price_tick gold: xauusd, change_pct_24h, source_api

## Reglas de riesgo (no modificar sin confirmación explícita)
- Score mínimo: 0.7
- Max por posición: 10% capital
- Max por estrategia: 20%
- Liquidez mínima book: $5,000
- Slippage máximo ejecución: 2% (`risk_max_slippage_pct` → OrderManager)
- Spread máximo filtro de mercado: 10% (`risk_max_spread_pct` → check_spread en Agent 3)
  NOTA: Son parámetros distintos. Polymarket AMM tiene spreads naturales 3-15%.
  El filtro de spread NO controla el slippage de ejecución real.
- Gas máximo: 0.5% del tamaño
- Drawdown mayor a 15% pausa automática

## Comandos frecuentes
- source venv/bin/activate
- python -m agents.agent1_ingestion.main
- pytest tests/agent1/ -v
- curl http://localhost:8001/health
- redis-cli subscribe market_events
- tail -f logs/agent1.jsonl | python -m json.tool
- python -m agents.agent2a_polymarket.main
- python -m agents.agent2b_confirmations.main
- curl http://localhost:8007/health

## Arranque oficial del stack (sin Agent 2 monolítico)
- scripts/start_stack.sh
- scripts/stop_stack.sh
- scripts/status_stack.sh
- scripts/manage_stack.sh restart
- Garantía: el arranque mata preventivamente `agents.agent2_signals.main` si estuviera vivo.

## Decisiones de diseño
- asyncio sobre threads: 3 streams I/O-bound, gather() más eficiente
- Redis sobre queues internas: agentes desplegables independientemente
- Haiku solo anomalías: costo Agent 1 aproximadamente $1-3 por mes
- Sin HFT: edge estructural no de velocidad
- Fallos aislados: si una fuente cae el agente continúa con las demás

## Fases
- Fase 0 ACTUAL: Agent 1 + streams + test con $10
- Fase 1: Agent 3 + Agent 4 con $50 capital
- Fase 2: Agent 2A Arbitrage + backtesting con $200
- Fase 3: sistema completo capital total

## Mejoras recientes (2026-03-31)
- Seguridad:
  .env removido del control de versiones y agregado a .gitignore (no volver a commitear secretos).
- Riesgo / ejecución:
  check_spread ahora usa configuración central de slippage (2%) desde settings.
  OrderManager ahora aplica floor + cap de slippage (0.5% mínimo operativo, techo configurable en 2%).
- Redis / compatibilidad:
  Agent 2 consume canales orderbook y cvd vía parámetros configurables (ya no hardcode rígido).
- Logging:
  cleanup de pubsub en Agent 2 ya no silencia errores; registra en debug.
- Testing:
  nuevas pruebas de integración end-to-end Agent2 -> Agent3 -> Agent4 con fakeredis.
  Suite validada: 98 tests passing (incluye integración).
- CI:
  workflow GitHub Actions agregado en /root/.github/workflows/trading-system-ci.yml
  Ejecuta tests de Agent 3, Agent 4 e integración en push/pull_request sobre trading_system/.

## Mejoras recientes (2026-03-31, observabilidad/reporting)
- Agent 1 (Ingestion):
  soporte para payload batch `price_change` (price_changes[]) sin market_id en raíz.
  Evita pérdida de eventos y reduce warnings `polymarket_ws_missing_market_id`.
- Observabilidad operativa:
  Agent 1 health: `source_health` por fuente (stale_seconds, errores, restarts) + `processing_latency_ms`.
  Agent 2A health: `candidate_signals`, `markets_monitoreados`, `pares_arbitrage_activos`.
  Agent 2B health: `input_health` (stale orderbook/cvd), `counts`, `candidate_signals`, `enriched_signals`.
  Agent 3 health: `motivos_rechazo`, `consumer_errors`, `eval_latency_ms`, staleness de orderbook cache.
  Agent 4 health: `consumer_errors`, `execution_latency_ms`, `ultima_ejecucion_ts`.
  Agent 6 health: `agents_poll_latency_ms` + estado `degradacion_silenciosa` por agente.
- Alertas de degradación silenciosa:
  HealthMonitor detecta staleness con umbrales (Agent1: polymarket/binance/gold; Agent2B: orderbook/cvd).
  Nuevas alertas Telegram: `degradacion_silenciosa` y `degradacion_resuelta` con anti-spam.
- Reporting mejorado:
  Agent 6 DailyReport ahora agrega datos de Agent 1/2/3/4/5 (no solo Agent 3):
  embudo G/A/E/R, approval/execution rate, DD, quality de ejecución (live/dry/cancelled), staleness snapshot.
  Agent 5 DailySummary enriquecido: pnl total, avg win/loss, profit factor, breakdown por estrategia, top mercados, resumen ejecutivo.
  Formatter `reporte_diario` actualizado para lectura ejecutiva en Telegram.
- Integración de contadores:
  SignalMonitor alimenta contadores compartidos reales (`approved/rejected/executed/live/dry/cancelled`) para reportes.
- Validación:
  suite completa actual: 249 tests passing.
  agentes reiniciados y health checks OK en puertos 8001-8007 con nuevas métricas visibles.

## Mejoras 2026-03-31 (diagnóstico rentabilidad — sesión 2)

### Causa raíz de 0 señales (diagnosticado y corregido)
1. **Half-life gate bloqueaba todo el arbitraje**: `calcular_halflife()` requería ≥10 obs pero Polymarket
   no mean-revierte como equities. Fix: bypass del gate cuando historial < 20 obs.
   Archivo: `agents/agent2_signals/arbitrage/detector.py`

2. **CVD signal generation se perdió en split 2A/2B**: El `CVDFlowSignalGen` existía pero nadie
   lo llamaba en 2B. Fix: Agent 2B ahora genera señales CVD independientes además de enriquecerlas.
   Archivo: `agents/agent2b_confirmations/main.py`

3. **Cache sin Gamma enrichment en Agent 2B y Agent 3**: `question=""` y `yes_volume_24h=0` en cache
   raw de CLOB → sin matching de preguntas, sin datos de liquidez.
   Fix: Gamma meta loop (300 mercados × YES+NO tokens = 600 entradas) añadido a ambos agentes.
   Archivos: `agent2b_confirmations/main.py`, `agents/agent3_risk/main.py`

4. **CVD generaba señales para libros CLOB vacíos**: Mercados con Gamma volume pero `spread=0.998`
   (bid=0.001, ask=0.999, sin market makers) → rechazo automático por check_spread (199.6%).
   Fix: Filtro `relative_spread = spread/mid > 0.15` en CVDAnalyzer antes de generar señales.
   Archivo: `agents/agent2_signals/cvd_flow/analyzer.py`

5. **CVD keywords no cubrían mercados activos**: Los únicos mercados con CLOB activo son geopolíticos
   ("US × Iran ceasefire") y deportivos. Añadidos keywords: "ceasefire", "iran", "war", "nuclear",
   "ukraine", "russia", "sanction", "conflict", "nato", "taiwan" a la categoría `gold_up`.
   Archivo: `agents/agent2_signals/cvd_flow/analyzer.py`

### Hallazgos de universo (no modificar código, acción manual requerida)
- Mercados BTC/ETH top en Gamma son contratos de marzo que expiran HOY (31 mar) → precios 0.001-0.999
  → todos fallan check_precio_extremo. NO generan señales útiles.
- Mercados con CLOB activo 24/7 a las 05:40 UTC: solo geopolíticos + partidos del día.
- Señales fluirán naturalmente en horario US (13:00-22:00 UTC) cuando mercados cripto y deportes
  tienen libros CLOB activos con spread < 2%.
- Para señales fuera de horario US: añadir mercados de largo plazo (World Cup, elecciones) a
  `POLYMARKET_MARKET_IDS` en `.env`. Estos tienen libros activos 24/7 con mayor incertidumbre.
- **Prioridad**: ampliar universo con mercados de largo plazo el 1 de abril cuando expiren los de marzo.

### Estado del pipeline post-fixes
- 256 tests passing ✓
- Todos los agentes UP en puertos 8001-8007 ✓
- Gamma enrichment activo en A2A, A2B, A3 (600 entries) ✓
- Señales CVD se generan cuando: absorption=True + CLOB activo + keywords match ✓
- Señales arbitraje se generan cuando: spread>0.02 + z>1.2 + historial>0 obs (ya no bloqueado por halflife) ✓
- check_spread ahora recibe `settings.risk_max_slippage_pct` (2%) en vez de default hardcoded 5% ✓
- OrderManager aplica floor 0.5% + techo 2% a slippage de ejecución ✓

## Reglas críticas
- Nunca silenciar excepciones, todo va a structlog en JSON
- Nunca commitear .env con keys reales
- Robustez sobre performance, hay capital real en juego
- No modificar reglas de riesgo sin confirmación explícita del operador

## Dashboard web (2026-03-31)
- Endpoint activo:
  `http://127.0.0.1:8005/kpi/dashboard`
- API backing:
  `/health`, `/kpi/now`, `/kpi/daily`
- Qué muestra ahora:
  estado de agentes, latencia de polling, degradación silenciosa, posiciones abiertas/cerradas,
  revenue total (`revenue_total_usd`), PnL diario, embudo de señales (G/A/E/R), live vs dry-run, canceladas.
- Vista de agentes separada:
  `agent2a_polymarket` y `agent2b_confirmations` aparecen como servicios independientes.
- Refresh:
  auto-refresh cada 10 segundos en frontend (sin recargar página).

## Agent 7 Backtesting (2026-03-31)
- Nuevo agente: `agents/agent7_backtesting/`
- Objetivo:
  capturar stream real de eventos/señales/ejecuciones y correr replay histórico con métricas.
- Modos:
  - `record`: graba canales Redis a NDJSON.
  - `run`: ejecuta replay/backtest sobre archivo NDJSON y genera reporte JSON.
- Canales capturados por defecto:
  `polymarket_orderbook`, `pending_signals`, `approved_signals`, `rejected_signals`, `execution_results`
- Métricas de salida:
  señales totales/aprobadas/ejecutadas, approval/execution rate, trades backtested,
  win rate, pnl total USD/% , avg pnl, profit factor, max drawdown, breakdown por estrategia.
- Comandos:
  - `python -m agents.agent7_backtesting.main record --minutes 60 --output data/backtests/session.ndjson`
  - `python -m agents.agent7_backtesting.main run --input data/backtests/session.ndjson --horizon-minutes 60 --capital 1000`
- Tests:
  `tests/agent7/test_backtesting_engine.py`

## Playbook operativo Paper 24/7
- Objetivo semanal:
  validar estabilidad del pipeline A1->A6 y calidad de decisiones antes de live.
- Rutina diaria recomendada:
  1) Verificar salud en 8001-8007 y dashboard `/kpi/dashboard`.
  2) Ejecutar `agent7 record` por ventanas (ej. 60 min x 4 sesiones/día).
  3) Ejecutar `agent7 run` para cada sesión y consolidar KPIs.
  4) Revisar rechazo por reglas (Agent 3), staleness de fuentes y latencias.
  5) Ajustar únicamente parámetros permitidos (nunca hard rules sin confirmación).
- Artefactos mínimos a guardar por día:
  - datasets NDJSON de sesiones
  - reportes JSON de backtest
  - snapshot KPI diario (`/kpi/daily`)

## Criterios de avance a MVP Live (gate)
- Estabilidad:
  uptime >= 99% en paper durante 14 días, sin degradación silenciosa persistente.
- Riesgo:
  max drawdown paper <= 10% y sin violaciones de hard rules.
- Calidad de ejecución:
  execution_rate consistente, sin spikes de cancelación por gas/slippage.
- Performance:
  profit factor > 1.2 y pnl neto positivo en múltiples ventanas (no solo un día).
- Gobernanza:
  toda modificación de riesgo documentada en este archivo antes de aplicar.

## Integración futura con TradingAgents (research/debate)
- Meta:
  sumar capa de investigación/argumentación sin romper el pipeline de ejecución actual.
- Propuesta por etapas:
  1) Agent 8 Research (bull/bear) produce tesis estructurada por señal.
  2) Agent 9 Synthesizer combina señal cuantitativa + debate y emite score final auditable.
  3) Agent 3 consume ese score enriquecido como input adicional (sin saltar hard rules).
- Campos sugeridos para metadata de señales:
  `tesis_bull`, `tesis_bear`, `counterpoints`, `confidence_research`, `catalysts`, `risk_flags`.
- Regla de seguridad:
  research agents nunca ejecutan órdenes; solo enriquecen contexto para Agent 3.

## Ajustes de generación de señales (2026-03-31, modo paper agresivo)
- Agent 2 (CVD):
  - compatibilidad `absorption_signal` bool/string corregida.
  - fallback cuando absorción viene neutral: inferencia direccional por signo de `cvd_delta_1m`.
  - umbral estadístico configurable con bypass paper: `CVD_MIN_DELTA_STD=0.0` (solo paper).
  - cooldown CVD reducido: `CVD_LOOKBACK_MINUTES=1`.
  - telemetría nueva en `/health`:
    - `motivos_no_senal`
    - `cvd_diagnostico` (`events_total`, `no_matching_markets`, `cooldown_blocked`, etc.)
- Ranking de mercados CVD:
  - selección priorizada por tradabilidad (volumen alto, spread bajo, precio menos extremo).
  - estrategia de dos capas: filtro estricto + fallback amplio para no quedar sin candidatos.
- Agent 1 (Polymarket universe):
  - discovery inicial ya no reemplaza el `.env`; ahora fusiona `POLYMARKET_MARKET_IDS` + descubiertos.
  - objetivo: mantener mercados objetivo (incluidos cripto) sin perder cobertura dinámica.
- Split de Agent 2 (eficiencia y trazabilidad):
  - Agent 2A publica `candidate_signals` especializados en Polymarket.
  - Agent 2B consume candidatos + CVD/orderbook y publica `enriched_signals` con metadata de investigación.
  - Agent 3 ahora consume `enriched_signals` y fallback `pending_signals`.
- Parámetros paper ajustados en `.env`:
  - `ARBITRAGE_MIN_ZSCORE=1.2`
  - `CVD_MIN_DELTA_STD=0.0`
  - `CVD_LOOKBACK_MINUTES=1`
- Resultado observado:
  - Agent 2 ya genera señales `cvd_flow`.
  - Agent 3 las está evaluando; rechazos actuales dominantes: `check_liquidez` y `check_precio_extremo`.
  - Próximo ajuste sugerido: curar universe de mercados cripto líquidos para subir aprobación.

## Auto-Research inspirado en Karpathy (2026-03-31)
- Se agregó ciclo automático de investigación en Agent 7:
  `agents/agent7_backtesting/autoresearch.py`
- Objetivo:
  iterar generaciones de parámetros, validar en train/holdout, y conservar solo mejoras.
- Evita “muerte lenta” por sobretrading/fees:
  - modela fees por trade (`fee_bps`) en entrada y salida.
  - cap de trades por día (`max_trades_per_day`).
  - kill-switch por racha de pérdidas (`kill_after_losses_n`, `kill_max_loss_streak_usd`).
  - filtro de edge mínimo esperado (`min_expected_edge_pct`).
- Anti-overfitting:
  - split temporal train/validation.
  - rechazo de resultados “sospechosamente perfectos” (sanity anti look-ahead).
  - aceptación solo si mejora `validation objective`.
- CLI:
  - `python -m agents.agent7_backtesting.main autoresearch --input data/backtests/session.ndjson --generations 120 --train-ratio 0.7 --capital 1000`
- Output:
  reporte JSON con `best_params`, `best_train`, `best_validation`, `history` por generación.
- Tests nuevos:
  `tests/agent7/test_autoresearch.py`

## Automatización diaria (cron)
- Script principal:
  `scripts/run_daily_autoresearch.sh`
- Instalador de cron:
  `scripts/install_autoresearch_cron.sh`
- Cron activo:
  `10 0 * * * RECORD_MINUTES=45 GENERATIONS=120 TRAIN_RATIO=0.7 CAPITAL=1000 SEED=42 /root/trading_system/scripts/run_daily_autoresearch.sh >> /root/trading_system/logs/cron_autoresearch.log 2>&1`
- Artefactos diarios generados en:
  `data/backtests/YYYYMMDD/`
  - `session_*.ndjson`
  - `session_*.report.json`
  - `session_*.autoresearch.json`
  - `session_*.summary.json`

## Resumen por agente
- Agent 1 (Ingestion):
  consume Polymarket/Binance/Gold, detecta anomalías y publica eventos a Redis.
- Agent 2A (Polymarket Specialist):
  genera `candidate_signals` desde estructura/microestructura Polymarket (arbitrage).
- Agent 2B (Confirmations + Research):
  enriquece candidatos con confirmaciones CVD + investigación heurística y publica `enriched_signals`.
- Agent 3 (Risk):
  evalúa `enriched_signals` (fallback `pending_signals`) con hard rules + sizing, publica `approved_signals`/`rejected_signals`.
- Agent 4 (Execution):
  ejecuta señales aprobadas (dry_run/live), publica `execution_results`.
- Agent 5 (Portfolio):
  registra ejecuciones, PnL, posiciones abiertas/cerradas y reportes diarios.
- Agent 6 (Monitoring):
  health multiagente, alertas Telegram, degradación silenciosa, KPI dashboard.
- Agent 7 (Backtesting/Auto-Research):
  graba stream real, corre replay/backtest y optimiza parámetros por generaciones con validación holdout.

## Ajuste de arranque (2026-03-31)
- Eliminado definitivamente el arranque del Agent 2 monolítico (`agents.agent2_signals.main`).
- Stack operativo estándar ahora es: A1, A2A, A2B, A3, A4, A5, A6.

## Integración completa del oro XAU/USD (2026-03-31, sesión 4)

### Diagnóstico previo
El canal `gold_prices` se publicaba por Agent 1 pero nadie lo consumía.
No había mercados de oro/Fed en `POLYMARKET_MARKET_IDS`. Pipeline 0% operacional.

### Solución implementada (end-to-end)

**Nuevo módulo**: `agents/agent2b_confirmations/gold_signal_gen.py`
- `GoldPriceSignalGen` suscribe al canal Redis `gold_prices` y emite `gold_flow` signals.
- Umbral configurable: `GOLD_MOVE_THRESHOLD_PCT=0.30` (0.30% cambio 24h mínimo).
- Score base: 0.72 + bonus por magnitud (+0.03 si ≥0.6%, +0.06 si ≥1.0%) + momentum (+0.04).
- Cooldown por mercado: `GOLD_SIGNAL_COOLDOWN_S=900` (15 min).
- Clasificación de mercados: `rate_cut` | `rate_hike` | `no_change` | `gold_price`.
- Lógica de señal:
  - Oro SUBE → YES en rate_cut, NO en rate_hike/no_change, YES en gold_price_target.
  - Oro BAJA → NO en rate_cut, YES en rate_hike/no_change, NO en gold_price_target.

**Agent 2B main.py**: nueva corutina `run_gold_signals()` integrada en `asyncio.gather()`.
- Health endpoint expone: `gold_ticks`, `gold_signals`, `gold_stale_seconds`.

**SignalIn schema** (`agents/agent3_risk/schemas/signals.py`):
- `tipo` ahora incluye `"gold_flow"` además de `arbitrage/copy_trading/cvd_flow`.

**Mercados añadidos a `.env` POLYMARKET_MARKET_IDS** (via Gamma API, 2026-03-31):
| Mercado | Token YES | Vol1w | Spread |
|---------|-----------|-------|--------|
| Fed -50+ bps abril | 18690049… | $7.3M | 0.001 |
| Fed sin cambio abril | 63586620… | $3.4M | 0.001 |
| Fed -25 bps abril | 83479140… | $2.4M | 0.001 |
| Fed +25 bps abril | 95561221… | $2.8M | 0.001 |
| Gold GC hit $3,400 jun | 58266199… | $298k | 0.004 |

**Parámetros nuevos en `.env`**:
- `GOLD_MOVE_THRESHOLD_PCT=0.30`
- `GOLD_SIGNAL_COOLDOWN_S=900`

**Nuevo parámetro en `config/settings.py`**:
- `risk_max_spread_pct = 0.10` (filtro de spread para Agent 3, distinto del 2% de ejecución).

### Tests
- `tests/agent2/test_gold_signal_gen.py`: 24 tests nuevos, todos passing.
- Suite completa: **280 tests passing**.

### Para reiniciar el stack
```
scripts/stop_stack.sh && scripts/start_stack.sh
```
Luego verificar:
```
curl http://localhost:8007/health | jq '.gold_ticks, .gold_signals'
redis-cli subscribe gold_prices  # debe ver ticks cada 60s
redis-cli subscribe enriched_signals  # señales gold_flow cuando oro mueve ≥0.3%
```

## Diagnóstico y fix crítico — 0 señales aprobadas (2026-03-31, sesión 3)

### Causa raíz confirmada
`check_spread` en Agent 3 usaba `risk_max_slippage_pct = 0.02` (2%) para filtrar mercados.
Polymarket tiene spreads AMM naturales de 3-15%, lo que causaba **~68% de rechazos** en esa regla sola.

El problema fue que `risk_max_slippage_pct` servía para dos propósitos distintos y conflictivos:
1. Cap de slippage de **ejecución** → OrderManager (Agent 4) — correcto en 2%
2. Filtro de spread para **selección de mercado** → check_spread (Agent 3) — demasiado restrictivo en 2%

### Fix aplicado
- Nuevo parámetro `risk_max_spread_pct = 0.10` en `config/settings.py` (línea 139).
- `agents/agent3_risk/main.py` (línea 186): `check_spread` ahora usa `settings.risk_max_spread_pct`.
- `settings.risk_max_slippage_pct` queda **intacto en 2%** para uso exclusivo de OrderManager.
- Override vía `.env`: `RISK_MAX_SPREAD_PCT=0.10` (ajustable sin tocar código).

### Breakdown de rechazos pre-fix (últimas 4h de operación)
| Regla | Rechazos | % |
|-------|----------|---|
| check_spread (2% → corregido a 10%) | 41/60 | 68% |
| check_correlacion temática | 13/60 | 23% |
| check_score_minimo | 8/60 | 14% |
| Otros | 7/60 | 12% |

### Pendiente post-fix
- Verificar que rechazos por `check_liquidez` y `check_precio_extremo` bajan con universe correcto.
- Si `check_correlacion` sigue siendo el segundo bloqueador, considerar subir umbral de 0.7 a 0.85
  (requiere confirmación explícita del operador antes de cambiar).
