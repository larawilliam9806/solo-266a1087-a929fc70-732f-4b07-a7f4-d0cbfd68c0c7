#!/usr/bin/env bash
# API examples for the CI Job Finalizer service (curl version).
#
# Usage:
#   API_BASE=http://localhost:8000 bash examples/curl_demo.sh
#
# The script creates one job per headline scenario, polls status/logs with
# curl, and prints the key responses.  For full assertions and byte-exact
# truncation verification run:  python3 examples/api_demo.py
set -u

BASE="${API_BASE:-http://localhost:8000}"
PY="${PYTHON:-python3}"

say() { printf '\n\033[1;36m== %s ==\033[0m\n' "$*"; }
pp() { "$PY" -m json.tool 2>/dev/null || cat; }

wait_job() {
  local jid="$1" timeout_s="${2:-40}" state=""
  local start; start=$(date +%s)
  while :; do
    state=$(curl -fsS "$BASE/api/v1/jobs/$jid" | "$PY" -c 'import sys,json;print(json.load(sys.stdin)["state"])' 2>/dev/null || echo unknown)
    printf '  [%ss] state=%s\n' "$(( $(date +%s) - start ))" "$state"
    case "$state" in
      succeeded|failed|timeout|cancelled|error) break ;;
    esac
    if [ "$(( $(date +%s) - start ))" -gt "$timeout_s" ]; then
      echo "  timed out waiting for $jid"; break
    fi
    sleep 0.5
  done
}

create() {
  local payload="$1"
  curl -fsS -X POST "$BASE/api/v1/jobs" \
    -H 'Content-Type: application/json' -d "$payload" | pp
}

say "health"
curl -fsS "$BASE/healthz"; echo

say "example 1: normal build (time limit 15s, budget 4096)"
J1=$(create '{"scenario":"build","time_limit_seconds":15,"log_budget_bytes":4096,"label":"curl-build"}')
ID1=$(printf '%s' "$J1" | "$PY" -c 'import sys,json;print(json.load(sys.stdin)["job_id"])')
wait_job "$ID1"
echo "-- status --"; curl -fsS "$BASE/api/v1/jobs/$ID1" | pp
echo "-- logs --";   curl -fsS "$BASE/api/v1/jobs/$ID1/logs" | pp
echo "-- raw stdout (truncation headers) --"
curl -fsS -D - -o /tmp/ci-demo-stdout.bin "$BASE/api/v1/jobs/$ID1/logs/stdout/raw" | grep -iE 'HTTP/|X-Log-' || true
wc -c /tmp/ci-demo-stdout.bin

say "example 2: main script exits first, child keeps writing (child-writer)"
J2=$(create '{"scenario":"child-writer","time_limit_seconds":20,"log_budget_bytes":4096}')
ID2=$(printf '%s' "$J2" | "$PY" -c 'import sys,json;print(json.load(sys.stdin)["job_id"])')
wait_job "$ID2" 30
curl -fsS "$BASE/api/v1/jobs/$ID2" | pp
curl -fsS "$BASE/api/v1/jobs/$ID2/logs" | "$PY" -c 'import sys,json;d=json.load(sys.stdin);print("STDOUT:\n"+d["stdout"]["content"]);print("STDERR:\n"+d["stderr"]["content"])'

say "example 3: child closes the pipe and keeps running (pipe-closed)"
J3=$(create '{"scenario":"pipe-closed","time_limit_seconds":20,"log_budget_bytes":4096}')
ID3=$(printf '%s' "$J3" | "$PY" -c 'import sys,json;print(json.load(sys.stdin)["job_id"])')
# Quick poll to catch "pipes drained but group still running".
for i in $(seq 1 20); do
  curl -fsS "$BASE/api/v1/jobs/$ID3" | "$PY" -c 'import sys,json; s=json.load(sys.stdin); print("  poll %s live=%s out_eof=%s err_eof=%s" % (s["state"], s["group_live_count"], s["stdout_drained"], s["stderr_drained"]))'
  sleep 0.2
done
wait_job "$ID3" 20
curl -fsS "$BASE/api/v1/jobs/$ID3/group" | pp

say "example 4: log truncation (budget 2048 -> exactly 1024 per stream)"
J4=$(create '{"scenario":"verbose","time_limit_seconds":15,"log_budget_bytes":2048}')
ID4=$(printf '%s' "$J4" | "$PY" -c 'import sys,json;print(json.load(sys.stdin)["job_id"])')
wait_job "$ID4"
curl -fsS "$BASE/api/v1/jobs/$ID4/logs" | "$PY" -c '
import sys,json
d=json.load(sys.stdin)
for name in ("stdout","stderr"):
    s=d[name]
    print("%s: total=%s kept=%s truncated=%s" % (name, s["total_bytes"], s["retained_bytes"], s["truncated"]))
    print("  tail:", repr(s["content"][-80:]))
print("total retained:", d["total_retained_bytes"], "budget:", d["log_budget_bytes"])
'

say "example 5: timeout (limit 2s on a 30s hang) -> group killed, output collected"
J5=$(create '{"scenario":"hang","time_limit_seconds":2,"log_budget_bytes":2048}')
ID5=$(printf '%s' "$J5" | "$PY" -c 'import sys,json;print(json.load(sys.stdin)["job_id"])')
wait_job "$ID5" 15
curl -fsS "$BASE/api/v1/jobs/$ID5" | pp
curl -fsS "$BASE/api/v1/jobs/$ID5/group" | pp

say "Done.  IDs: $ID1 $ID2 $ID3 $ID4 $ID5"
