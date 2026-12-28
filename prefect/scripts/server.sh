#!/usr/bin/env bash
# 학습용 Prefect 서버를 로컬 프로세스로 띄우고 내린다 (UI 로 보고 싶을 때). 테스트는 서버가 없으면 스스로 띄운다.
#   scripts/server.sh up    → http://127.0.0.1:14200 (PREFECT_HOME=prefect/.prefect, SQLite)
#   scripts/server.sh down
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
export PREFECT_HOME="$ROOT/.prefect"
PORT="${LEARN_PREFECT_PORT:-14200}"
BIND="${LEARN_PREFECT_BIND:-127.0.0.1}"
PID="$PREFECT_HOME/server.pid"
mkdir -p "$PREFECT_HOME"
case "${1:-}" in
  up)
    if curl -fs "http://$BIND:$PORT/api/health" >/dev/null 2>&1; then echo "already up: http://$BIND:$PORT"; exit 0; fi
    (cd "$ROOT" && nohup uv run prefect server start --host "$BIND" --port "$PORT" >"$PREFECT_HOME/server.log" 2>&1 & echo $! >"$PID")
    for _ in $(seq 60); do curl -fs "http://$BIND:$PORT/api/health" >/dev/null 2>&1 && { echo "up: http://$BIND:$PORT"; exit 0; }; sleep 1; done
    echo "server did not become healthy; see $PREFECT_HOME/server.log" >&2; exit 1 ;;
  down)
    if [ -f "$PID" ]; then
      pkill -TERM -P "$(cat "$PID")" 2>/dev/null || true; kill -TERM "$(cat "$PID")" 2>/dev/null || true
      for _ in $(seq 30); do curl -fs "http://$BIND:$PORT/api/health" >/dev/null 2>&1 || break; sleep 1; done   # 우아한 종료를 기다린다
      pkill -KILL -P "$(cat "$PID")" 2>/dev/null || true; rm -f "$PID"
    fi
    curl -fs "http://$BIND:$PORT/api/health" >/dev/null 2>&1 && { echo "still up (pid 파일이 없는 서버): ps -ef | grep 'prefect server start'" >&2; exit 1; }
    echo "down" ;;
  *) echo "usage: $0 up|down" >&2; exit 2 ;;
esac
