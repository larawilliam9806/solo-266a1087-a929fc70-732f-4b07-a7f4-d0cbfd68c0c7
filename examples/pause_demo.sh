#!/usr/bin/env bash
# Focused curl walkthrough for job pause/resume and pause-then-cancel.
#
# Usage:
#   API_BASE=http://localhost:8000 bash examples/pause_demo.sh
#
# Flow 1: create a long-ish ticker build -> pause -> watch pausing/paused and
#         the frozen remaining limit -> duplicate pause (idempotent) -> resume
#         -> wait for success with the remaining budget.
# Flow 2: create a hang job -> pause (group all T) -> cancel while paused ->
#         observe cancelled, empty group, collected logs, and 409 on further
#         pause/resume.
#
# For full assertions (including timing/accounting invariants) run:
#   python3 examples/pause_demo.py
set -u

BASE="${API_BASE:-http://localhost:8000}"
PY="${PYTHON:-python3}"

say() { printf '\n\033[1;36m== %s ==\033[0m\n' "$*"; }
pp() { "$PY" -m json.tool 2>/dev/null || cat; }

# Fetch a job snapshot once and print one field (argv[1]) from stdin JSON.
jfield() { "$PY" -c 'import sys,json; print(json.load(sys.stdin).get(sys.argv[1],""))' "$1"; }

jget() { curl -fsS "$BASE$1"; }

wait_state() {
  local jid="$1" timeout_s="${2:-40}" start state
  start=$(date +%s)
  while :; do
    state=$(jget "/api/v1/jobs/$jid" | jfield state)
    printf '  [%ss] state=%s\n' "$(( $(date +%s) - start ))" "$state"
    case "$state" in
      succeeded|failed|timeout|cancelled|error) return 0 ;;
    esac
    if [ "$(( $(date +%s) - start ))" -gt "$timeout_s" ]; then
      echo "  timed out waiting for $jid"; return 1
    fi
    sleep 0.5
  done
}

# Poll pause_status until it equals $2, printing the key timing fields.
wait_pause_status() {
  local jid="$1" wanted="$2" timeout_s="${3:-8}" start snap st
  start=$(date +%s)
  while :; do
    snap=$(jget "/api/v1/jobs/$jid")
    st=$(printf '%s' "$snap" | jfield pause_status)
    printf '  pause poll: pause_status=%s remaining=%s live=%s count=%s\n' \
      "$st" \
      "$(printf '%s' "$snap" | jfield remaining_time_seconds)" \
      "$(printf '%s' "$snap" | jfield group_live_count)" \
      "$(printf '%s' "$snap" | jfield pause_count)"
    [ "$st" = "$wanted" ] && return 0
    if [ "$(( $(date +%s) - start ))" -gt "$timeout_s" ]; then
      echo "  did not reach pause_status=$wanted"; return 1
    fi
    sleep 0.1
  done
}

post_json() {
  # post_json PATH [JSON_BODY]
  if [ -n "${2:-}" ]; then
    curl -sS -w '\nHTTP %{http_code}\n' -X POST "$BASE$1" \
      -H 'Content-Type: application/json' -d "$2"
  else
    curl -sS -w '\nHTTP %{http_code}\n' -X POST "$BASE$1" \
      -H 'Content-Type: application/json'
  fi
}

say "health"
curl -fsS "$BASE/healthz"; echo

# ---------------------------------------------------------------- flow 1
say "Flow 1a: create pausable ticker build (24 ticks ~= 6s, limit 30s)"
J1=$(curl -fsS -X POST "$BASE/api/v1/jobs" -H 'Content-Type: application/json' \
  -d '{"scenario":"ticker","time_limit_seconds":30,"log_budget_bytes":4096,"label":"curl-pause-resume"}')
echo "$J1" | pp
ID1=$(printf '%s' "$J1" | jfield job_id)
echo "  job id: $ID1"
sleep 0.6

say "Flow 1b: POST /pause (SIGSTOP the whole group; clock freezes only after confirmation)"
post_json "/api/v1/jobs/$ID1/pause"
wait_pause_status "$ID1" paused

say "Flow 1c: /group shows every live member stopped (state T)"
jget "/api/v1/jobs/$ID1/group" | "$PY" -c '
import sys,json
g=json.load(sys.stdin)
print("live_count=%s members=%s" % (g["live_count"], [(m["pid"], m["state"]) for m in g["members"]]))
assert g["live_count"] >= 1 and all(m["state"] in ("T","t") for m in g["members"] if not m["zombie"]), "group not fully stopped"
print("OK: whole group is stopped")'

say "Flow 1d: remaining limit is frozen for ~1.2s"
for i in 1 2 3 4 5 6; do
  jget "/api/v1/jobs/$ID1" | "$PY" -c 'import sys,json; s=json.load(sys.stdin); print("  remaining=%s pause_status=%s" % (s["remaining_time_seconds"], s["pause_status"]))'
  sleep 0.2
done

say "Flow 1e: duplicate + concurrent pause requests are idempotent"
for i in 1 2 3; do post_json "/api/v1/jobs/$ID1/pause" >/dev/null; done
for i in 1 2 3; do
  curl -sS -X POST "$BASE/api/v1/jobs/$ID1/pause" | "$PY" -c 'import sys,json; b=json.load(sys.stdin); print("  concurrent duplicate pause: duplicate=%s status=%s count=%s" % (b.get("duplicate"), b.get("pause_status"), b.get("pause_count")))' &
done
wait

say "Flow 1f: POST /resume -> one segment deducted, continue with remaining limit"
post_json "/api/v1/jobs/$ID1/resume"
# Wait until the single segment is closed (pause_count becomes 1).
for i in $(seq 1 80); do
  cnt=$(jget "/api/v1/jobs/$ID1" | jfield pause_count)
  [ "$cnt" = "1" ] && break
  sleep 0.05
done
jget "/api/v1/jobs/$ID1" | pp

say "Flow 1g: wait for the ticker build to succeed"
wait_state "$ID1" 40
jget "/api/v1/jobs/$ID1" | "$PY" -c '
import sys,json
s=json.load(sys.stdin)
print("FINAL: state=%s rc=%s wall=%ss running=%ss paused=%ss pause_count=%s segments=%s" % (
  s["state"], s["exit_code"], s["duration_seconds"], s["running_duration_seconds"],
  s["paused_seconds"], s["pause_count"], s["pause_segments"]))
assert s["state"] == "succeeded", s
assert s["pause_count"] == 1 and len(s["pause_segments"]) == 1
assert abs((s["duration_seconds"] - s["running_duration_seconds"]) - s["paused_seconds"]) < 0.3
print("OK: pause deducted exactly once; accounting identity holds")'
jget "/api/v1/jobs/$ID1/logs" | "$PY" -c '
import sys,json
d=json.load(sys.stdin)
out=d["stdout"]["content"]; err=d["stderr"]["content"]
assert "ticker line 024/024" in out and "TICKER BUILD OK" in out
assert "ticker checkpoint 020/024" in err
print("OK: final ticker output and stderr checkpoints captured after resume")'

# ---------------------------------------------------------------- flow 2
say "Flow 2a: create hang job (limit 60s) and pause it"
J2=$(curl -fsS -X POST "$BASE/api/v1/jobs" -H 'Content-Type: application/json' \
  -d '{"scenario":"hang","time_limit_seconds":60,"log_budget_bytes":2048,"label":"curl-pause-cancel"}')
ID2=$(printf '%s' "$J2" | jfield job_id)
echo "  job id: $ID2"
sleep 0.7
post_json "/api/v1/jobs/$ID2/pause" >/dev/null
wait_pause_status "$ID2" paused

say "Flow 2b: cancel the PAUSED job (service wakes + SIGTERMs the group, drains both pipes)"
post_json "/api/v1/jobs/$ID2/cancel"

say "Flow 2c: pause/resume after cancel wrap-up must be rejected with HTTP 409"
echo "-- POST /pause:"
curl -sS -o /tmp/pause-cancel-resp.json -w 'HTTP %{http_code}\n' -X POST "$BASE/api/v1/jobs/$ID2/pause"
cat /tmp/pause-cancel-resp.json; echo
echo "-- POST /resume:"
curl -sS -o /tmp/resume-cancel-resp.json -w 'HTTP %{http_code}\n' -X POST "$BASE/api/v1/jobs/$ID2/resume"
cat /tmp/resume-cancel-resp.json; echo

say "Flow 2d: wait for cancelled terminal state and verify group + logs"
wait_state "$ID2" 20
jget "/api/v1/jobs/$ID2" | "$PY" -c '
import sys,json
s=json.load(sys.stdin)
print("FINAL: state=%s rc=%s stop_reason=%s signals=%s segments=%s" % (
  s["state"], s["exit_code"], s["stop_reason"], s["kill_signals"], s["pause_segments"]))
assert s["state"] == "cancelled" and s["stop_reason"] == "cancel"
assert any("TERM" in x or "KILL" in x for x in s["kill_signals"])
assert s["pause_count"] == 1 and s["pause_segments"][0]["ended_by"] == "cancel"
print("OK: paused job cancelled with group signals and one attributed pause segment")'
jget "/api/v1/jobs/$ID2/group" | "$PY" -c '
import sys,json
g=json.load(sys.stdin); print("group live_count=%s" % g["live_count"]); assert g["live_count"] == 0'
jget "/api/v1/jobs/$ID2/logs" | "$PY" -c '
import sys,json
d=json.load(sys.stdin)
assert "hang worker" in d["stdout"]["content"]
assert d["stdout"]["drained"] and d["stderr"]["drained"]
print("OK: hang output collected and both pipes drained")'

say "Done. IDs: flow1=$ID1 flow2=$ID2"
echo "For machine-checked timing assertions run: python3 examples/pause_demo.py"
