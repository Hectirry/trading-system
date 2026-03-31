#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
LOG_DIR="$ROOT_DIR/logs"
PID_DIR="$LOG_DIR/pids"

if [[ -x "$ROOT_DIR/venv/bin/python" ]]; then
  PYTHON_BIN="$ROOT_DIR/venv/bin/python"
else
  PYTHON_BIN="$(command -v python3)"
fi

mkdir -p "$LOG_DIR" "$PID_DIR"

declare -a AGENTS=(
  "agent1:agents.agent1_ingestion.main"
  "agent2a:agents.agent2a_polymarket.main"
  "agent2b:agents.agent2b_confirmations.main"
  "agent3:agents.agent3_risk.main"
  "agent4:agents.agent4_execution.main"
  "agent5:agents.agent5_portfolio.main"
  "agent6:agents.agent6_monitoring.main"
)

_pid_file() {
  local name="$1"
  echo "$PID_DIR/${name}.pid"
}

_is_running() {
  local pid="$1"
  kill -0 "$pid" 2>/dev/null
}

_kill_legacy_agent2_monolith() {
  pkill -f "agents\\.agent2_signals\\.main" 2>/dev/null || true
}

_kill_agent_by_module() {
  local module="$1"
  pkill -f "$module" 2>/dev/null || true
  sleep 1
  if pgrep -f "$module" >/dev/null 2>&1; then
    pkill -9 -f "$module" 2>/dev/null || true
  fi
}

_running_pid_by_module() {
  local module="$1"
  pgrep -f "$module" | head -n 1 || true
}

start_agent() {
  local name="$1"
  local module="$2"
  local pid_file
  pid_file="$(_pid_file "$name")"

  if [[ -f "$pid_file" ]]; then
    local old_pid
    old_pid="$(cat "$pid_file" 2>/dev/null || true)"
    if [[ -n "${old_pid:-}" ]] && _is_running "$old_pid"; then
      echo "$name already running (pid=$old_pid)"
      return 0
    fi
    rm -f "$pid_file"
  fi

  local existing_pid
  existing_pid="$(_running_pid_by_module "$module")"
  if [[ -n "${existing_pid:-}" ]] && _is_running "$existing_pid"; then
    echo "$existing_pid" >"$pid_file"
    echo "$name already running (pid=$existing_pid, discovered by module)"
    return 0
  fi

  nohup bash -lc "cd \"$ROOT_DIR\" && exec \"$PYTHON_BIN\" -m \"$module\"" >"$LOG_DIR/${name}_stdout.log" 2>&1 &
  local pid=$!
  echo "$pid" >"$pid_file"
  sleep 1
  if _is_running "$pid"; then
    echo "started $name (pid=$pid)"
  else
    echo "failed to start $name"
    return 1
  fi
}

stop_agent() {
  local name="$1"
  local pid_file
  pid_file="$(_pid_file "$name")"
  if [[ ! -f "$pid_file" ]]; then
    echo "$name not running (no pid file)"
    return 0
  fi
  local pid
  pid="$(cat "$pid_file" 2>/dev/null || true)"
  if [[ -z "${pid:-}" ]]; then
    rm -f "$pid_file"
    echo "$name pid file was empty"
    return 0
  fi
  if _is_running "$pid"; then
    kill "$pid" 2>/dev/null || true
    sleep 1
    if _is_running "$pid"; then
      kill -9 "$pid" 2>/dev/null || true
    fi
    echo "stopped $name (pid=$pid)"
  else
    echo "$name already stopped (stale pid=$pid)"
  fi
  rm -f "$pid_file"
}

status_agent() {
  local name="$1"
  local pid_file
  pid_file="$(_pid_file "$name")"
  if [[ -f "$pid_file" ]]; then
    local pid
    pid="$(cat "$pid_file" 2>/dev/null || true)"
    if [[ -n "${pid:-}" ]] && _is_running "$pid"; then
      echo "$name: UP (pid=$pid)"
      return 0
    fi
    echo "$name: DOWN (stale pid file)"
    return 1
  fi
  echo "$name: DOWN"
  return 1
}

usage() {
  echo "Usage: $0 {start|stop|restart|status}"
}

cmd="${1:-}"
case "$cmd" in
  start)
    _kill_legacy_agent2_monolith
    for spec in "${AGENTS[@]}"; do
      IFS=":" read -r _ module <<<"$spec"
      _kill_agent_by_module "$module"
    done
    sleep 1
    for spec in "${AGENTS[@]}"; do
      IFS=":" read -r name module <<<"$spec"
      start_agent "$name" "$module"
    done
    ;;
  stop)
    for ((i=${#AGENTS[@]}-1; i>=0; i--)); do
      IFS=":" read -r name _ <<<"${AGENTS[$i]}"
      stop_agent "$name"
    done
    _kill_legacy_agent2_monolith
    ;;
  restart)
    "$0" stop
    "$0" start
    ;;
  status)
    rc=0
    for spec in "${AGENTS[@]}"; do
      IFS=":" read -r name _ <<<"$spec"
      if ! status_agent "$name"; then
        rc=1
      fi
    done
    if pgrep -f "agents\\.agent2_signals\\.main" >/dev/null 2>&1; then
      echo "agent2_monolith: RUNNING (unexpected)"
      rc=1
    else
      echo "agent2_monolith: NOT RUNNING (expected)"
    fi
    exit "$rc"
    ;;
  *)
    usage
    exit 1
    ;;
esac
