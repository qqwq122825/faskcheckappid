#!/bin/zsh
set -euo pipefail
cd "${0:A:h}"
PYTHON="/Users/xxx/Documents/并发/.venv/bin/python"
SERVER_PID=""

stop_server() {
  if [[ -n "$SERVER_PID" ]]; then
    kill "$SERVER_PID" 2>/dev/null || true
    wait "$SERVER_PID" 2>/dev/null || true
    SERVER_PID=""
  fi
}
trap stop_server EXIT INT TERM

start_server() {
  : > local-server-urls.json
  : > local-server-stderr.txt
  ./local-https-servers -listeners 10 -response-bytes 5120 \
    > local-server-urls.json 2> local-server-stderr.txt &
  SERVER_PID=$!
  for _ in {1..100}; do
    if [[ -s local-server-urls.json ]] && python3 -m json.tool local-server-urls.json >/dev/null 2>&1; then
      return
    fi
    sleep 0.05
  done
  echo "local HTTPS server failed to start" >&2
  exit 1
}

run_go() {
  local label="$1"
  start_server
  /usr/bin/time -l ./go-local-https3000 \
    -urls-file local-server-urls.json -concurrency 3000 -timeout 30s -payload-bytes 5120 \
    > "local3000-${label}-go.json" 2> "local3000-${label}-go-time.txt"
  stop_server
}

run_python() {
  local label="$1"
  start_server
  /usr/bin/time -l "$PYTHON" ./python_local_https3000.py \
    --urls-file local-server-urls.json --concurrency 3000 --timeout 30 --payload-bytes 5120 \
    > "local3000-${label}-python.json" 2> "local3000-${label}-python-time.txt"
  stop_server
}

gofmt -w local_https_servers.go go_local_https3000.go
go build -trimpath -o local-https-servers local_https_servers.go
go build -trimpath -o go-local-https3000 go_local_https3000.go
"$PYTHON" -m py_compile python_local_https3000.py

# Counterbalance order to expose warm-up or order effects.
run_go a
run_python a
run_python b
run_go b
