#!/usr/bin/env bash
# Host-side self-check: waits for the API (local uvicorn or published compose
# port) and runs the zero-dependency API demo with assertions.
#
# Usage:
#   scripts/selfcheck.sh [BASE_URL]
# Default BASE_URL=http://127.0.0.1:8000
set -euo pipefail

BASE="${1:-${API_BASE:-http://127.0.0.1:8000}}"
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

echo "[selfcheck] target: $BASE"
for i in $(seq 1 60); do
  if python3 - "$BASE" <<'PY'
import sys, urllib.request
base = sys.argv[1]
try:
    with urllib.request.urlopen(base + "/healthz", timeout=2) as r:
        sys.exit(0 if r.status == 200 else 1)
except Exception:
    sys.exit(1)
PY
  then
    echo "[selfcheck] service healthy"
    break
  fi
  if [ "$i" -eq 60 ]; then
    echo "[selfcheck] service never became healthy" >&2
    exit 1
  fi
  sleep 0.5
done

cd "$ROOT"
exec python3 examples/api_demo.py --base-url "$BASE"
