#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="/root/trading_system"
JOB_TAG="# trading-autoresearch-daily"
JOB_LINE="10 0 * * * RECORD_MINUTES=45 GENERATIONS=120 TRAIN_RATIO=0.7 CAPITAL=1000 SEED=42 $ROOT_DIR/scripts/run_daily_autoresearch.sh >> $ROOT_DIR/logs/cron_autoresearch.log 2>&1 $JOB_TAG"

TMP_FILE="$(mktemp)"
crontab -l 2>/dev/null > "$TMP_FILE" || true

if grep -Fq "$JOB_TAG" "$TMP_FILE"; then
  echo "cron job already installed"
  rm -f "$TMP_FILE"
  exit 0
fi

echo "$JOB_LINE" >> "$TMP_FILE"
crontab "$TMP_FILE"
rm -f "$TMP_FILE"

echo "installed cron:"
crontab -l | grep -F "$JOB_TAG" || true

