#!/bin/zsh
set -euo pipefail
cd "${0:A:h}"

PROXY_FILE="${1:?usage: ./compare.sh /path/to/fresh-proxy-list.txt [go-first|python-first]}"
ORDER="${2:-go-first}"
PYTHON="/Users/xxx/Documents/并发/.venv/bin/python"

gofmt -w google_socks100.go
go build -trimpath -o google-socks100-go google_socks100.go
"$PYTHON" -m py_compile python_socks100.py

run_go() {
  /usr/bin/time -l ./google-socks100-go \
    -proxy-file "$PROXY_FILE" -concurrency 100 -request-timeout 30s \
    > compare-go.json 2> compare-go-time.txt
}

run_python() {
  /usr/bin/time -l "$PYTHON" ./python_socks100.py \
    --proxy-file "$PROXY_FILE" --concurrency 100 --request-timeout 30 \
    > compare-python.json 2> compare-python-time.txt
}

case "$ORDER" in
  go-first) run_go; run_python ;;
  python-first) run_python; run_go ;;
  *) echo "order must be go-first or python-first" >&2; exit 2 ;;
esac

cat compare-go.json
cat compare-python.json
