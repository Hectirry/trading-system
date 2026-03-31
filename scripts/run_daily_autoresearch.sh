#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="/root/trading_system"
PY="$ROOT_DIR/venv/bin/python3"
DATE_UTC="$(date -u +%Y%m%d)"
STAMP_UTC="$(date -u +%Y%m%d_%H%M%S)"
OUT_DIR="$ROOT_DIR/data/backtests/$DATE_UTC"
LOG_DIR="$ROOT_DIR/logs"
LOCK_DIR="/tmp/trading_autoresearch.lock"

RECORD_MINUTES="${RECORD_MINUTES:-45}"
GENERATIONS="${GENERATIONS:-120}"
TRAIN_RATIO="${TRAIN_RATIO:-0.7}"
CAPITAL="${CAPITAL:-1000}"
SEED="${SEED:-42}"

mkdir -p "$OUT_DIR" "$LOG_DIR"

if ! mkdir "$LOCK_DIR" 2>/dev/null; then
  echo "[$(date -u +%FT%TZ)] autoresearch already running, exiting."
  exit 0
fi
trap 'rmdir "$LOCK_DIR" 2>/dev/null || true' EXIT

SESSION_FILE="$OUT_DIR/session_${STAMP_UTC}.ndjson"
BACKTEST_REPORT="$OUT_DIR/session_${STAMP_UTC}.report.json"
AUTORESEARCH_REPORT="$OUT_DIR/session_${STAMP_UTC}.autoresearch.json"
SUMMARY_FILE="$OUT_DIR/session_${STAMP_UTC}.summary.json"

echo "[$(date -u +%FT%TZ)] starting record for ${RECORD_MINUTES}m -> $SESSION_FILE"
"$PY" -m agents.agent7_backtesting.main record \
  --minutes "$RECORD_MINUTES" \
  --output "$SESSION_FILE"

echo "[$(date -u +%FT%TZ)] running baseline backtest -> $BACKTEST_REPORT"
"$PY" -m agents.agent7_backtesting.main run \
  --input "$SESSION_FILE" \
  --horizon-minutes 60 \
  --capital "$CAPITAL" \
  --output "$BACKTEST_REPORT"

echo "[$(date -u +%FT%TZ)] running autoresearch ($GENERATIONS gens) -> $AUTORESEARCH_REPORT"
"$PY" -m agents.agent7_backtesting.main autoresearch \
  --input "$SESSION_FILE" \
  --generations "$GENERATIONS" \
  --train-ratio "$TRAIN_RATIO" \
  --capital "$CAPITAL" \
  --seed "$SEED" \
  --output "$AUTORESEARCH_REPORT"

{
  echo "{"
  echo "  \"timestamp_utc\": \"$(date -u +%FT%TZ)\","
  echo "  \"session_file\": \"${SESSION_FILE}\","
  echo "  \"backtest_report\": \"${BACKTEST_REPORT}\","
  echo "  \"autoresearch_report\": \"${AUTORESEARCH_REPORT}\""
  echo "}"
} > "$SUMMARY_FILE"

echo "[$(date -u +%FT%TZ)] done -> $SUMMARY_FILE"

