#!/usr/bin/env python3
"""API walkthrough + end-to-end self-check for the CI Job Finalizer service.

Zero third-party dependencies (Python 3.9+ stdlib only).  It drives the real
HTTP API and verifies the three required behaviors plus the two special
process semantics:

  1. normal finalization ............ scenario=build / child-writer / failure
  2. timeout + group kill + drain ... scenario=hang, time_limit=2s
  3. log budget truncation .......... scenario=verbose, budgets 2048 / 8192
  4. main script exits first, child keeps writing (child-writer)
  5. child closes the pipe and keeps running (pipe-closed)

For truncation it additionally runs the built-in sample directly as an oracle
and compares the API-retained suffix byte-for-byte with the true tail.

It also drives the pause/resume feature end-to-end:

  6. pause a ``ticker`` job (SIGSTOP the group), observe ``pausing``/``paused``,
     prove /proc shows every member stopped and the remaining limit is frozen,
     fire duplicate/concurrent pause requests (one segment only), resume and
     verify the segment is deducted once and the job succeeds;
  7. pause a ``hang`` job then cancel it: the paused group is still killed and
     both streams are collected; pause/resume after wrap-up return 409.

The stricter remaining-budget-timeout timing flow lives in
``examples/pause_demo.py`` (and ``tests/test_pause.py``).

Usage:
    python3 examples/api_demo.py [--base-url http://localhost:8000] [--timeout 60]

Exit code 0 means every assertion passed.  Set API_BASE instead of --base-url.
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Tuple

REPO_ROOT = Path(__file__).resolve().parent.parent
SAMPLE = REPO_ROOT / "samples" / "build_sample.py"

MIN_TAIL = 1024
TERMINAL = {"succeeded", "failed", "timeout", "cancelled", "error"}


def header_get(headers: Dict[str, str], name: str, default: str = "") -> str:
    """Case-insensitive header lookup (urllib exposes them as a plain dict)."""
    target = name.lower()
    for key, value in headers.items():
        if key.lower() == target:
            return value
    return default


class Client:
    def __init__(self, base_url: str):
        self.base = base_url.rstrip("/")

    def request(
        self,
        method: str,
        path: str,
        body: Optional[Dict[str, Any]] = None,
        raw: bool = False,
    ) -> Tuple[int, Any, Dict[str, str]]:
        data = None
        headers = {"Accept": "application/json"}
        if body is not None:
            data = json.dumps(body).encode("utf-8")
            headers["Content-Type"] = "application/json"
        req = urllib.request.Request(self.base + path, data=data, headers=headers, method=method)
        try:
            with urllib.request.urlopen(req, timeout=15) as resp:
                payload = resp.read()
                hdrs = {k: v for k, v in resp.headers.items()}
                if raw:
                    return resp.status, payload, hdrs
                return resp.status, json.loads(payload.decode("utf-8")), hdrs
        except urllib.error.HTTPError as exc:
            payload = exc.read()
            hdrs = {k: v for k, v in exc.headers.items()}
            if raw:
                return exc.code, payload, hdrs
            try:
                return exc.code, json.loads(payload.decode("utf-8")), hdrs
            except Exception:
                return exc.code, {"detail": payload.decode("utf-8", "replace")}, hdrs

    def wait_health(self, deadline_s: float = 30.0) -> None:
        t0 = time.monotonic()
        last = None
        while time.monotonic() - t0 < deadline_s:
            try:
                status, body, _ = self.request("GET", "/healthz")
                if status == 200 and body.get("status") == "ok":
                    print(f"[ok] healthz reachable at {self.base} "
                          f"after {time.monotonic() - t0:.1f}s")
                    return
                last = body
            except Exception as exc:  # connection refused while uvicorn boots
                last = repr(exc)
            time.sleep(0.5)
        raise RuntimeError(f"service did not become healthy: {last}")

    def create_job(self, **payload: Any) -> Dict[str, Any]:
        status, body, _ = self.request("POST", "/api/v1/jobs", payload)
        if status != 201:
            raise AssertionError(f"create job failed: HTTP {status} {body}")
        return body

    def get_job(self, job_id: str) -> Dict[str, Any]:
        status, body, _ = self.request("GET", f"/api/v1/jobs/{job_id}")
        if status != 200:
            raise AssertionError(f"get job {job_id} failed: HTTP {status} {body}")
        return body

    def get_logs(self, job_id: str) -> Dict[str, Any]:
        status, body, _ = self.request("GET", f"/api/v1/jobs/{job_id}/logs")
        if status != 200:
            raise AssertionError(f"get logs {job_id} failed: HTTP {status} {body}")
        return body

    def get_group(self, job_id: str) -> Dict[str, Any]:
        status, body, _ = self.request("GET", f"/api/v1/jobs/{job_id}/group")
        if status != 200:
            raise AssertionError(f"get group {job_id} failed: HTTP {status} {body}")
        return body

    def get_raw(self, job_id: str, stream: str) -> Tuple[int, bytes, Dict[str, str]]:
        return self.request("GET", f"/api/v1/jobs/{job_id}/logs/{stream}/raw", raw=True)

    def wait_terminal(
        self,
        job_id: str,
        timeout_s: float,
        poll: Optional[Callable[[Dict[str, Any]], None]] = None,
        interval: float = 0.12,
    ) -> Dict[str, Any]:
        t0 = time.monotonic()
        snap = self.get_job(job_id)
        while snap["state"] not in TERMINAL:
            if time.monotonic() - t0 > timeout_s:
                raise AssertionError(f"job {job_id} did not reach terminal state within {timeout_s}s; "
                                     f"last state={snap['state']}")
            time.sleep(interval)
            snap = self.get_job(job_id)
            if poll is not None:
                poll(snap)
        return snap


class Report:
    def __init__(self) -> None:
        self.passed = 0
        self.failed = 0
        self.failures: List[str] = []

    def check(self, condition: bool, name: str, detail: str = "") -> None:
        if condition:
            self.passed += 1
            print(f"  PASS  {name}")
        else:
            self.failed += 1
            self.failures.append(f"{name} :: {detail}")
            print(f"  FAIL  {name}  -- {detail}")

    def section(self, title: str) -> None:
        print("\n" + "=" * 78)
        print(title)
        print("=" * 78)


def short(text: str, limit: int = 160) -> str:
    text = text.replace("\n", "\\n")
    return text if len(text) <= limit else text[:limit] + " …"


def poll_until(client: "Client", job_id: str,
               predicate: Callable[[Dict[str, Any]], bool],
               timeout: float = 8.0, interval: float = 0.01) -> Optional[Dict[str, Any]]:
    """Poll a job snapshot until ``predicate(snap)`` is true; return the snap."""
    deadline = time.monotonic() + timeout
    last: Optional[Dict[str, Any]] = None
    while time.monotonic() < deadline:
        last = client.get_job(job_id)
        if predicate(last):
            return last
        time.sleep(interval)
    return last


def run_oracle_verbose() -> Tuple[bytes, bytes]:
    """Run the built-in verbose sample directly; return full stdout/stderr."""
    proc = subprocess.run(
        [sys.executable, str(SAMPLE), "verbose"],
        cwd=str(REPO_ROOT),
        capture_output=True,
        timeout=30,
    )
    if proc.returncode != 0:
        raise RuntimeError(f"oracle sample failed rc={proc.returncode}: {proc.stderr!r}")
    return proc.stdout, proc.stderr


def main() -> int:
    parser = argparse.ArgumentParser(description="CI Job Finalizer API demo + self-check")
    parser.add_argument("--base-url", default=os.environ.get("API_BASE", "http://localhost:8000"))
    parser.add_argument("--timeout", type=float, default=60.0, help="per-job wait cap")
    parser.add_argument("--skip-oracle", action="store_true",
                        help="do not run the sample locally for byte-exact tail comparison")
    args = parser.parse_args()

    r = Report()
    api = Client(args.base_url)
    print(f"CI Job Finalizer API demo against {args.base_url}")
    api.wait_health()

    # ----------------------------------------------------------------- 0. contract
    r.section("0. API contract / validation")
    status, body, _ = api.request("POST", "/api/v1/jobs",
                                  {"scenario": "build", "time_limit_seconds": 5,
                                   "log_budget_bytes": 1024})
    r.check(status == 422, "budget < 2048 rejected with 422", f"got {status} {short(json.dumps(body))}")

    status, body, _ = api.request("POST", "/api/v1/jobs",
                                  {"scenario": "build", "time_limit_seconds": 0,
                                   "log_budget_bytes": 2048})
    r.check(status == 422, "time_limit <= 0 rejected with 422", f"got {status}")

    status, body, _ = api.request("POST", "/api/v1/jobs",
                                  {"scenario": "not-a-scenario", "time_limit_seconds": 5,
                                   "log_budget_bytes": 2048})
    r.check(status == 422, "unknown scenario rejected with 422", f"got {status}")

    status, _, _ = api.request("GET", "/api/v1/jobs/does-not-exist")
    r.check(status == 404, "unknown job -> 404", f"got {status}")

    # ----------------------------------------------------------------- 1. normal
    r.section("1. Normal finalization (scenario=build, budget=4096, limit=15s)")
    created = api.create_job(scenario="build", time_limit_seconds=15, log_budget_bytes=4096,
                             label="selfcheck-build")
    jid = created["job_id"]
    print(f"  created job {jid} -> {created['status_url']}")
    final = api.wait_terminal(jid, args.timeout)
    print(f"  final snapshot: state={final['state']} rc={final['exit_code']} "
          f"duration={final['duration_seconds']}s out={final['stdout_total_bytes']}B "
          f"err={final['stderr_total_bytes']}B")
    r.check(final["state"] == "succeeded", "build job succeeded",
            f"state={final['state']} error={final.get('error')}")
    r.check(final["exit_code"] == 0, "build exit code 0", f"rc={final['exit_code']}")
    r.check(final["group_live_count"] == 0, "no live group processes at end",
            f"live={final['group_live_count']} pids={final['group_pids']}")
    logs = api.get_logs(jid)
    r.check(logs["total_retained_bytes"] <= 4096, "retained total <= budget",
            f"total={logs['total_retained_bytes']}")
    r.check("BUILD OK" in logs["stdout"]["content"], "stdout contains BUILD OK",
            short(logs["stdout"]["content"]))
    r.check("compiler worker: link OK" in logs["stdout"]["content"],
            "stdout contains child worker output", short(logs["stdout"]["content"]))
    r.check("simulated compiler warning" in logs["stderr"]["content"],
            "stderr contains worker warning", short(logs["stderr"]["content"]))
    r.check(not logs["stdout"]["truncated"] and not logs["stderr"]["truncated"],
            "small streams are not marked truncated")

    # ----------------------------------------------------------------- 2. child-writer
    r.section("2. Main script exits first; child keeps writing (child-writer)")
    created = api.create_job(scenario="child-writer", time_limit_seconds=20,
                            log_budget_bytes=4096, label="selfcheck-child-writer")
    jid = created["job_id"]
    parent_first_obs: List[Dict[str, Any]] = []

    def observe_writer(snap: Dict[str, Any]) -> None:
        if (snap["state"] == "running"
                and snap.get("leader_exit_code") == 0
                and snap["group_live_count"] >= 1):
            parent_first_obs.append(snap)

    t0 = time.monotonic()
    final = api.wait_terminal(jid, args.timeout, poll=observe_writer)
    wall = time.monotonic() - t0
    print(f"  job {jid}: state={final['state']} duration={final['duration_seconds']}s "
          f"(client wait {wall:.1f}s); API snapshots showing parent reaped while "
          f"group still alive: {len(parent_first_obs)}")
    if parent_first_obs:
        s = parent_first_obs[len(parent_first_obs) // 2]
        print(f"  evidence snapshot: leader_exit_code={s['leader_exit_code']} "
              f"group_live_count={s['group_live_count']} pids={s['group_pids']} "
              f"out_drained={s['stdout_drained']}")
    r.check(final["state"] == "succeeded", "child-writer job succeeded after child finished",
            f"state={final['state']}")
    r.check(len(parent_first_obs) >= 3,
            "API observed parent exited (rc=0) while child group still running",
            f"observations={len(parent_first_obs)}")
    r.check((final["duration_seconds"] or 0) >= 1.8,
            "job duration reflects the ~2.4s child writing window",
            f"duration={final['duration_seconds']}")
    logs = api.get_logs(jid)
    out_text = logs["stdout"]["content"]
    r.check("main build script exiting NOW" in out_text, "parent exit marker captured",
            short(out_text))
    r.check("writer line 06/6" in out_text and "background compiler finished" in out_text,
            "all late child lines captured after parent exit", short(out_text[-300:]))
    idx_parent = out_text.find("main build script exiting NOW")
    idx_last_child = out_text.find("writer line 06/6")
    r.check(0 <= idx_parent < idx_last_child,
            "log ordering proves parent-exit line precedes final child line",
            f"idx_parent={idx_parent} idx_last={idx_last_child}")
    r.check("writer line 02/6" in logs["stderr"]["content"], "stderr child lines captured",
            short(logs["stderr"]["content"]))
    r.check(logs["stdout"]["drained"] and logs["stderr"]["drained"],
            "both pipes reported drained at completion")

    # ----------------------------------------------------------------- 3. pipe-closed
    r.section("3. Child closes the pipe and keeps running (pipe-closed)")
    created = api.create_job(scenario="pipe-closed", time_limit_seconds=20,
                            log_budget_bytes=4096, label="selfcheck-pipe-closed")
    jid = created["job_id"]
    drained_while_running: List[Dict[str, Any]] = []

    def observe_closed(snap: Dict[str, Any]) -> None:
        if (snap["state"] == "running"
                and snap["stdout_drained"] and snap["stderr_drained"]
                and snap["group_live_count"] >= 1):
            drained_while_running.append(snap)

    final = api.wait_terminal(jid, args.timeout, poll=observe_closed, interval=0.08)
    print(f"  job {jid}: state={final['state']} duration={final['duration_seconds']}s; "
          f"snapshots with BOTH pipes EOF but group still live: {len(drained_while_running)}")
    if drained_while_running:
        s = drained_while_running[0]
        print(f"  evidence snapshot: group_live_count={s['group_live_count']} "
              f"pids={s['group_pids']} out_drained={s['stdout_drained']} "
              f"err_drained={s['stderr_drained']}")
    r.check(final["state"] == "succeeded",
            "pipe-closed job only ends after the still-running group exits",
            f"state={final['state']}")
    r.check(len(drained_while_running) >= 1,
            "observed pipes drained (EOF) while processes still ran in group",
            f"observations={len(drained_while_running)}")
    r.check((final["duration_seconds"] or 0) >= 2.5,
            "job waited for the 3s pipe-closer hold",
            f"duration={final['duration_seconds']}")
    logs = api.get_logs(jid)
    r.check("BEFORE closing stdout pipe" in logs["stdout"]["content"],
            "last pre-close stdout line retained", short(logs["stdout"]["content"]))
    r.check("BEFORE closing stderr pipe" in logs["stderr"]["content"],
            "last pre-close stderr line retained", short(logs["stderr"]["content"]))
    group = api.get_group(jid)
    r.check(group["live_count"] == 0, "group empty after pipe-closed job",
            f"live={group['live_count']} members={group['member_count']}")

    # ----------------------------------------------------------------- 4. truncation
    r.section("4. Log truncation + 1 KiB per-stream floor (verbose, budget=2048)")
    oracle_out = oracle_err = None
    if not args.skip_oracle:
        oracle_out, oracle_err = run_oracle_verbose()
        print(f"  oracle sample captured stdout={len(oracle_out)}B stderr={len(oracle_err)}B")

    created = api.create_job(scenario="verbose", time_limit_seconds=15,
                             log_budget_bytes=2048, label="selfcheck-truncate-2k")
    jid = created["job_id"]
    final = api.wait_terminal(jid, args.timeout)
    r.check(final["state"] == "succeeded", "verbose job succeeded", f"state={final['state']}")
    logs = api.get_logs(jid)
    r.check(logs["log_budget_bytes"] == 2048, "budget echoed as 2048")
    r.check(logs["total_retained_bytes"] <= 2048, "total retained <= 2048",
            f"total={logs['total_retained_bytes']}")
    r.check(logs["stdout"]["retained_bytes"] == MIN_TAIL,
            "stdout retains exactly last 1024 B",
            f"kept={logs['stdout']['retained_bytes']}")
    r.check(logs["stderr"]["retained_bytes"] == MIN_TAIL,
            "stderr retains exactly last 1024 B",
            f"kept={logs['stderr']['retained_bytes']}")
    r.check(logs["total_retained_bytes"] == 2048, "budget fully used by the two floors",
            f"total={logs['total_retained_bytes']}")
    r.check(logs["stdout"]["truncated"] is True and logs["stderr"]["truncated"] is True,
            "both streams marked truncated")
    last_out_line = f"STDOUT marker line 00399 {'o' * 48}\n"
    last_err_line = f"STDERR marker line 00399 {'e' * 48}\n"
    r.check(logs["stdout"]["content"].endswith(last_out_line),
            "stdout tail ends with final numbered marker line",
            short(logs["stdout"]["content"][-90:]))
    r.check(logs["stderr"]["content"].endswith(last_err_line),
            "stderr tail ends with final numbered marker line",
            short(logs["stderr"]["content"][-90:]))
    if oracle_out is not None:
        expect_out = oracle_out[-MIN_TAIL:].decode("utf-8")
        expect_err = oracle_err[-MIN_TAIL:].decode("utf-8")
        r.check(logs["stdout"]["content"] == expect_out,
                "stdout retained content is byte-exact last 1024 B of sample",
                "mismatch vs oracle tail")
        r.check(logs["stderr"]["content"] == expect_err,
                "stderr retained content is byte-exact last 1024 B of sample",
                "mismatch vs oracle tail")

    # Raw endpoint headers + body.
    status, raw_body, headers = api.get_raw(jid, "stdout")
    r.check(status == 200 and len(raw_body) == MIN_TAIL,
            "raw stdout endpoint returns exactly 1024 bytes", f"status={status} len={len(raw_body)}")
    r.check(header_get(headers, "X-Log-Truncated", "").lower() == "true",
            "raw endpoint signals truncation via X-Log-Truncated",
            str(header_get(headers, "X-Log-Truncated")))
    r.check(raw_body.endswith(last_out_line.encode()), "raw stdout body ends with final marker")

    # ------------------------------------------------- 4b. larger budget allocation
    r.section("4b. Budget 8192: proportional allocation beyond the 1 KiB floors")
    created = api.create_job(scenario="verbose", time_limit_seconds=15,
                             log_budget_bytes=8192, label="selfcheck-truncate-8k")
    jid8 = created["job_id"]
    api.wait_terminal(jid8, args.timeout)
    logs8 = api.get_logs(jid8)
    ko = logs8["stdout"]["kept_tail_bytes"]
    ke = logs8["stderr"]["kept_tail_bytes"]
    print(f"  allocation: stdout keep={ko}B (total {logs8['stdout']['total_bytes']}); "
          f"stderr keep={ke}B (total {logs8['stderr']['total_bytes']}); "
          f"sum={ko + ke}B / budget=8192")
    r.check(ko + ke <= 8192, "allocated sum <= 8192", f"sum={ko + ke}")
    r.check(ko >= MIN_TAIL and ke >= MIN_TAIL, "each stream still gets >= 1024 B",
            f"ko={ko} ke={ke}")
    r.check(ko + ke == 8192, "extra budget fully distributed to backlogs", f"sum={ko + ke}")
    r.check(logs8["stdout"]["truncated"] and logs8["stderr"]["truncated"],
            "both streams still truncated at 8 KiB (output is ~30 KiB each)")
    if oracle_out is not None:
        r.check(logs8["stdout"]["content"] == oracle_out[-ko:].decode("utf-8"),
                "8 KiB-plan stdout suffix byte-exact vs oracle", f"ko={ko}")
        r.check(logs8["stderr"]["content"] == oracle_err[-ke:].decode("utf-8"),
                "8 KiB-plan stderr suffix byte-exact vs oracle", f"ke={ke}")

    # ----------------------------------------------------------------- 5. timeout
    r.section("5. Timeout: deadline with live group -> timeout, kill, drain")
    created = api.create_job(scenario="hang", time_limit_seconds=2.0,
                             log_budget_bytes=2048, label="selfcheck-timeout")
    jid = created["job_id"]
    t0 = time.monotonic()
    final = api.wait_terminal(jid, args.timeout)
    elapsed = time.monotonic() - t0
    print(f"  job {jid}: state={final['state']} timed_out={final['timed_out']} "
          f"rc={final['exit_code']} signals={final['kill_signals']} "
          f"duration={final['duration_seconds']}s client_elapsed={elapsed:.1f}s")
    r.check(final["state"] == "timeout", "job recorded as timeout", f"state={final['state']}")
    r.check(final["timed_out"] is True, "timed_out flag set")
    r.check(1.5 <= (final["duration_seconds"] or 0) <= 10.0,
            "timeout fires at ~2s and cleanup converges quickly",
            f"duration={final['duration_seconds']}")
    r.check(final["exit_code"] in (-15, -9),
            "group leader terminated by signal (SIGTERM/SIGKILL)", f"rc={final['exit_code']}")
    r.check(any("TERM" in s or "KILL" in s for s in final["kill_signals"]),
            "kill signals recorded", str(final["kill_signals"]))
    group = api.get_group(jid)
    r.check(group["live_count"] == 0, "all remaining group processes terminated",
            f"live={group['live_count']} members={[(m['pid'], m['state']) for m in group['members']]}")
    logs_t = api.get_logs(jid)
    r.check(logs_t["state"] == "timeout", "logs endpoint reports timeout state")
    r.check("hang worker" in logs_t["stdout"]["content"],
            "output produced before the deadline was collected",
            short(logs_t["stdout"]["content"]))
    r.check(logs_t["total_retained_bytes"] <= 2048, "timeout logs respect budget")

    # ----------------------------------------------------------------- 6. failure
    r.section("6. Non-zero build exit (scenario=failure)")
    created = api.create_job(scenario="failure", time_limit_seconds=10,
                             log_budget_bytes=2048, label="selfcheck-failure")
    jid = created["job_id"]
    final = api.wait_terminal(jid, args.timeout)
    r.check(final["state"] == "failed", "non-zero exit -> failed", f"state={final['state']}")
    r.check(final["exit_code"] == 3, "exit code propagated as 3", f"rc={final['exit_code']}")
    logs_f = api.get_logs(jid)
    r.check("simulated compile failure" in logs_f["stderr"]["content"],
            "failure reason available on stderr", short(logs_f["stderr"]["content"]))

    # ----------------------------------------------------------------- 7. list
    r.section("7. Job registry listing")
    status, body, _ = api.request("GET", "/api/v1/jobs")
    ids = {j["job_id"] for j in body["jobs"]}
    r.check(status == 200 and jid in ids and created["job_id"] in ids,
            "list endpoint contains created jobs", f"count={body.get('count')}")

    # ----------------------------------------------------------------- 8. pause/resume
    r.section("8. Pause / resume: SIGSTOP group, confirmed freeze, one deduction")
    created = api.create_job(scenario="ticker", time_limit_seconds=30,
                             log_budget_bytes=4096, label="selfcheck-pause-resume")
    jid = created["job_id"]
    print(f"  created ticker job {jid} (24 ticks x 0.25s, limit 30s)")
    time.sleep(0.6)

    status, body, _ = api.request("POST", f"/api/v1/jobs/{jid}/pause")
    r.check(status == 200 and body.get("pause_requested") is True,
            "POST /pause accepted", f"HTTP {status} {short(json.dumps(body))}")

    phases: List[str] = []
    paused_snap: Optional[Dict[str, Any]] = None
    pause_deadline = time.monotonic() + 8.0
    while time.monotonic() < pause_deadline:
        s = api.get_job(jid)
        phases.append(s["pause_status"])
        if s["pause_status"] == "paused":
            paused_snap = s
            break
        time.sleep(0.01)
    r.check(paused_snap is not None, "job reached pause_status=paused",
            f"phases tail={phases[-10:]}")
    r.check("pausing" in phases, "observed the transient 'pausing' state (confirmation pending)",
            f"phases={sorted(set(phases))}")
    if paused_snap is not None:
        print(f"  evidence: phases seen={sorted(set(phases))} "
              f"live={paused_snap['group_live_count']} remaining={paused_snap['remaining_time_seconds']}")

    group = api.get_group(jid)
    live_members = [m for m in group["members"] if not m["zombie"]]
    r.check(bool(live_members) and all(m["state"] in ("T", "t") for m in live_members),
            "/group shows every live member stopped (state T)",
            str([(m["pid"], m["state"]) for m in group["members"]]))

    frozen_remaining = (paused_snap or {}).get("remaining_time_seconds")
    rem_samples: List[float] = []
    for _ in range(6):
        time.sleep(0.2)
        rem_samples.append(api.get_job(jid)["remaining_time_seconds"])
    r.check(frozen_remaining is not None
            and all(abs(x - frozen_remaining) <= 0.02 for x in rem_samples),
            "remaining_time_seconds frozen while paused",
            f"frozen={frozen_remaining} samples={rem_samples}")

    # Concurrent + repeated duplicate pause requests must not create segments.
    dup_outcomes: List[Tuple[int, Dict[str, Any]]] = []
    dup_lock = threading.Lock()

    def dup_pause() -> None:
        st, bd, _ = api.request("POST", f"/api/v1/jobs/{jid}/pause")
        with dup_lock:
            dup_outcomes.append((st, bd))

    dup_threads = [threading.Thread(target=dup_pause) for _ in range(5)]
    for t in dup_threads:
        t.start()
    for t in dup_threads:
        t.join()
    st_dup, bd_dup, _ = api.request("POST", f"/api/v1/jobs/{jid}/pause")
    dup_outcomes.append((st_dup, bd_dup))
    r.check(all(st == 200 for st, _ in dup_outcomes),
            "6 duplicate/concurrent pause requests -> HTTP 200",
            str([st for st, _ in dup_outcomes]))
    r.check(all(bd.get("duplicate") is True for _, bd in dup_outcomes),
            "duplicate pause responses flagged duplicate=true",
            str([bd.get("duplicate") for _, bd in dup_outcomes]))

    status, body, _ = api.request("POST", f"/api/v1/jobs/{jid}/resume")
    r.check(status == 200, "POST /resume -> 200", f"HTTP {status} {short(json.dumps(body))}")

    resumed: Optional[Dict[str, Any]] = None
    resume_deadline = time.monotonic() + 6.0
    while time.monotonic() < resume_deadline:
        s = api.get_job(jid)
        if s["pause_status"] == "active" and s["pause_count"] == 1:
            resumed = s
            break
        time.sleep(0.01)
    r.check(resumed is not None, "resume closed exactly one confirmed segment",
            f"last={api.get_job(jid).get('pause_segments')}")
    if resumed is not None:
        segs = resumed["pause_segments"]
        r.check(len(segs) == 1 and segs[0]["ended_by"] == "resume",
                "one segment attributed to resume", str(segs))
        if segs:
            r.check(0.9 <= segs[0]["duration_seconds"] <= 6.0,
                    f"segment duration ~hold window ({segs[0]['duration_seconds']:.2f}s)",
                    str(segs[0]))
        r.check(abs(resumed["paused_seconds"] - segs[0]["duration_seconds"]) < 0.01
                if segs else False,
                "paused_seconds equals the single deducted segment")
        r.check(abs(resumed["remaining_time_seconds"] - frozen_remaining) < 0.3,
                "remaining budget continues from the frozen value",
                f"frozen={frozen_remaining} resumed={resumed['remaining_time_seconds']}")
        print(f"  resumed: remaining={resumed['remaining_time_seconds']}s "
              f"paused={resumed['paused_seconds']}s segment={segs}")

    final_pause = api.wait_terminal(jid, args.timeout)
    r.check(final_pause["state"] == "succeeded",
            "ticker job succeeds after pause/resume", f"state={final_pause['state']}")
    r.check(final_pause["exit_code"] == 0, "ticker exit code 0", f"rc={final_pause['exit_code']}")
    r.check(final_pause["pause_count"] == 1 and len(final_pause["pause_segments"]) == 1,
            "terminal snapshot records exactly one pause segment")
    r.check(final_pause["running_duration_seconds"] is not None
            and final_pause["running_duration_seconds"] >= 5.0,
            f"billable running time covers the ~6s ticker workload "
            f"(got {final_pause['running_duration_seconds']})")
    r.check(final_pause["duration_seconds"] > final_pause["running_duration_seconds"],
            "wall duration includes the pause while running duration excludes it",
            f"wall={final_pause['duration_seconds']} run={final_pause['running_duration_seconds']}")
    r.check(abs((final_pause["duration_seconds"] - final_pause["running_duration_seconds"])
                - final_pause["paused_seconds"]) < 0.3,
            "accounting identity: wall - running == paused (deducted once)",
            f"wall={final_pause['duration_seconds']} run={final_pause['running_duration_seconds']} "
            f"paused={final_pause['paused_seconds']}")
    logs_p = api.get_logs(jid)
    r.check("ticker line 024/024" in logs_p["stdout"]["content"]
            and "TICKER BUILD OK" in logs_p["stdout"]["content"],
            "all ticker lines and final marker captured after resume",
            short(logs_p["stdout"]["content"][-200:]))
    r.check("ticker checkpoint 020/024" in logs_p["stderr"]["content"],
            "stderr ticker checkpoints captured")
    r.check(api.get_group(jid)["live_count"] == 0, "group empty after pause/resume run")
    st_term, _, _ = api.request("POST", f"/api/v1/jobs/{jid}/pause")
    r.check(st_term == 409, "pause after terminal -> 409", f"HTTP {st_term}")

    # --------------------------------------------------------- 9. pause then cancel
    r.section("9. Pause then cancel: paused group killed, both streams collected, 409 rules")
    created = api.create_job(scenario="hang", time_limit_seconds=60,
                             log_budget_bytes=2048, label="selfcheck-pause-cancel")
    jid = created["job_id"]
    print(f"  created hang job {jid} (limit 60s; will pause + cancel)")
    time.sleep(0.7)

    status, _, _ = api.request("POST", f"/api/v1/jobs/{jid}/pause")
    r.check(status == 200, "POST /pause on hang -> 200", f"HTTP {status}")
    pc = poll_until(api, jid, lambda s: s["pause_status"] == "paused", timeout=8.0)
    r.check(pc is not None and pc["group_live_count"] >= 2,
            "hang job confirmed paused with >=2 live members", str(pc))
    g_cancel = api.get_group(jid)
    live_c = [m for m in g_cancel["members"] if not m["zombie"]]
    r.check(bool(live_c) and all(m["state"] in ("T", "t") for m in live_c),
            "paused hang group all in state T",
            str([(m["pid"], m["state"]) for m in g_cancel["members"]]))

    status, body, _ = api.request("POST", f"/api/v1/jobs/{jid}/cancel")
    r.check(status == 200 and body.get("cancel_requested") is True,
            "POST /cancel on paused job -> 200", f"HTTP {status} {body}")
    st_p, bp, _ = api.request("POST", f"/api/v1/jobs/{jid}/pause")
    st_r, br, _ = api.request("POST", f"/api/v1/jobs/{jid}/resume")
    r.check(st_p == 409 and bool(bp.get("detail")),
            "pause after cancel wrap-up -> 409", f"HTTP {st_p} {short(json.dumps(bp))}")
    r.check(st_r == 409 and bool(br.get("detail")),
            "resume after cancel wrap-up -> 409", f"HTTP {st_r} {short(json.dumps(br))}")

    final_c = api.wait_terminal(jid, args.timeout)
    r.check(final_c["state"] == "cancelled",
            "pause-then-cancel converges to cancelled", f"state={final_c['state']}")
    r.check(final_c["cancelled"] is True and final_c["stop_reason"] == "cancel",
            "cancelled flags/stop_reason set", str({k: final_c.get(k) for k in
                                                    ("cancelled", "stop_reason")}))
    r.check(any("TERM" in s or "KILL" in s for s in final_c["kill_signals"]),
            f"group terminated by signal: {final_c['kill_signals']}")
    r.check(api.get_group(jid)["live_count"] == 0,
            "group empty after pause-cancel cleanup")
    logs_c = api.get_logs(jid)
    r.check("hang worker" in logs_c["stdout"]["content"],
            "pre-cancel hang output collected", short(logs_c["stdout"]["content"]))
    r.check(logs_c["stdout"]["drained"] and logs_c["stderr"]["drained"],
            "both pipes drained during pause-cancel cleanup")
    r.check(final_c["pause_count"] == 1
            and len(final_c["pause_segments"]) == 1
            and final_c["pause_segments"][0]["ended_by"] == "cancel",
            "confirmed pause segment closed once and attributed to cancel",
            str(final_c["pause_segments"]))
    st_after, _, _ = api.request("POST", f"/api/v1/jobs/{jid}/pause")
    r.check(st_after == 409, "pause after cancelled terminal -> 409", f"HTTP {st_after}")

    # ----------------------------------------------------------------- summary
    print("\n" + "#" * 78)
    print(f"SELF-CHECK SUMMARY: {r.passed} passed, {r.failed} failed")
    if r.failures:
        print("Failures:")
        for f in r.failures:
            print(f"  - {f}")
    print("#" * 78)
    return 1 if r.failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
