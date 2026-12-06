#!/bin/zsh
set -euo pipefail
cd "${0:A:h}"

PROXY_FILE="${1:?usage: ./run.sh /path/to/proxy-list.txt}"
gofmt -w google_socks100.go
go test google_socks100.go
go build -trimpath -o google-socks100-go google_socks100.go

/usr/bin/time -l ./google-socks100-go \
  -proxy-file "$PROXY_FILE" \
  -target 'https://www.google.com/generate_204' \
  -concurrency 100 \
  -request-timeout 30s \
  > result.json \
  2> process-time.txt

cat result.json
cat process-time.txt
