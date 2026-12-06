#!/bin/zsh
set -euo pipefail
cd "${0:A:h}"

gofmt -w https100.go
go test https100.go
go build -trimpath -o https100-go https100.go

{
  echo "timestamp=$(date -Iseconds)"
  echo "uname=$(uname -a)"
  echo "macos=$(sw_vers -productVersion) ($(sw_vers -buildVersion))"
  echo "cpu=$(sysctl -n machdep.cpu.brand_string)"
  echo "logical_cpus=$(sysctl -n hw.logicalcpu)"
  echo "physical_cpus=$(sysctl -n hw.physicalcpu)"
  echo "memory_bytes=$(sysctl -n hw.memsize)"
  echo "go=$(go version)"
  echo "goos=$(go env GOOS)"
  echo "goarch=$(go env GOARCH)"
  echo "cgo_enabled=$(go env CGO_ENABLED)"
} > environment.txt

/usr/bin/time -l ./https100-go \
  -concurrency 100 \
  -requests-per-worker 1 \
  -repeats 7 \
  -request-bytes 5120 \
  -response-bytes 5120 \
  > result.json \
  2> process-time.txt

python3 -m json.tool result.json >/dev/null
cat environment.txt
cat result.json
cat process-time.txt
