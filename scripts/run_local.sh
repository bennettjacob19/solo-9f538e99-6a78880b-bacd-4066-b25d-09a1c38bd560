#!/usr/bin/env bash
# 本机无 Docker 时的等价启动方式：五个 uvicorn 进程，容器内主机名替换为 127.0.0.1。
# backend-c 端口 18084 默认不加入任何分片，演练时再写进 orders-shard-2。
# 用法: scripts/run_local.sh start|stop|logs
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
PYLIBS="${PYLIBS:-/tmp/pylibs}"
export PYTHONPATH="$ROOT${PYTHONPATH:+:$PYTHONPATH}:$PYLIBS"
RUN_DIR="$ROOT/.run"
mkdir -p "$RUN_DIR"

declare -A PORTS=([mock]=18081 [backend-a]=18082 [backend-b]=18083 [backend-c]=18084 [gateway]=18080)

start() {
  local name port
  for name in mock backend-a backend-b backend-c gateway; do
    port="${PORTS[$name]}"
    case "$name" in
      mock)
        BACKEND_A_HOST=127.0.0.1 BACKEND_B_HOST=127.0.0.1 \
        BACKEND_A_PORT=18082 BACKEND_B_PORT=18083 \
        python3 -m uvicorn app.mock_apiserver:app --host 127.0.0.1 --port "$port" \
          >"$RUN_DIR/$name.log" 2>&1 &
        ;;
      backend-a)
        BACKEND_NAME=backend-a python3 -m uvicorn app.backend:app \
          --host 127.0.0.1 --port "$port" >"$RUN_DIR/$name.log" 2>&1 & ;;
      backend-b)
        BACKEND_NAME=backend-b python3 -m uvicorn app.backend:app \
          --host 127.0.0.1 --port "$port" >"$RUN_DIR/$name.log" 2>&1 & ;;
      backend-c)
        BACKEND_NAME=backend-c python3 -m uvicorn app.backend:app \
          --host 127.0.0.1 --port "$port" >"$RUN_DIR/$name.log" 2>&1 & ;;
      gateway)
        MOCK_APISERVER_URL=http://127.0.0.1:18081 \
        BACKEND_RECORD_TARGETS=127.0.0.1:18082,127.0.0.1:18083,127.0.0.1:18084 \
        python3 -m uvicorn app.gateway:app --host 127.0.0.1 --port "$port" \
          >"$RUN_DIR/$name.log" 2>&1 & ;;
    esac
    echo $! > "$RUN_DIR/$name.pid"
    sleep 0.4
  done
  echo "started: gateway=http://127.0.0.1:18080  mock=18081  a=18082  b=18083  c=18084（c 默认未加入 Service）"
}

stop() {
  for name in gateway backend-c backend-b backend-a mock; do
    [ -f "$RUN_DIR/$name.pid" ] && kill "$(cat "$RUN_DIR/$name.pid")" 2>/dev/null || true
    rm -f "$RUN_DIR/$name.pid"
  done
  echo "stopped"
}

case "${1:-start}" in
  start) start ;;
  stop) stop ;;
  restart) stop; sleep 1; start ;;
  logs) tail -n 80 -f "$RUN_DIR"/*.log ;;
  *) echo "usage: $0 start|stop|restart|logs"; exit 1 ;;
esac
