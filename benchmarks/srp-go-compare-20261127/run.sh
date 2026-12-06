#!/bin/zsh
set -euo pipefail
cd "${0:A:h}"
ROUNDS="${1:-2000}"
REPEATS="${2:-5}"
PYTHON="/Users/xxx/Documents/并发/.venv/bin/python"
PYTHON315="/Users/xxx/Documents/并发/verification-artifacts/node-2x250-process-ip-pool-20261126-v1/python315-runtime/bin/python"

go build -o srpbench-go ./srpbench.go
{
  "$PYTHON" ./srpbench.py --label python311 --mode current --rounds "$ROUNDS" --repeats "$REPEATS"
  "$PYTHON315" ./srpbench.py --label python315 --mode current --rounds "$ROUNDS" --repeats "$REPEATS"
  "$PYTHON" ./srpbench.py --label python311 --mode kernel --rounds "$ROUNDS" --repeats "$REPEATS"
  ./srpbench-go --engine mathbig --rounds "$ROUNDS" --repeats "$REPEATS"
  ./srpbench-go --engine gmp --rounds "$ROUNDS" --repeats "$REPEATS"
} | tee results.jsonl

"$PYTHON" - <<'PY'
import json
from pathlib import Path
rows=[json.loads(line) for line in Path('results.jsonl').read_text().splitlines()]
baseline=next(row for row in rows if row['engine']=='python315-gmpy2-current')
for row in rows:
    row['relative_to_python_current']=row['srp_math_sets_per_second']/baseline['srp_math_sets_per_second']
Path('summary.json').write_text(json.dumps(rows,ensure_ascii=False,indent=2)+'\n')
for row in rows:
    print(f"{row['engine']:<24} {row['srp_math_sets_per_second']:>10.1f} SRP sets/s  {row['relative_to_python_current']:>6.2f}x")
PY
