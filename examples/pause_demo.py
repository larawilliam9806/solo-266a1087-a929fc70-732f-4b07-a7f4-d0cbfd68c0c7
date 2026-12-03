#!/usr/bin/env python3
"""Focused API demo for job pause / resume (and pause-then-cancel).

Drives the real HTTP API with the Python standard library only and verifies the
pause semantics from the task spec:

  Flow A  pause -> resume on the built-in ``ticker`` workload
          * API exposes ``pause_status: pausing`` then ``paused``
          * ``/group`` shows every live group member in state ``T`` (stopped)
          * ``remaining_time_seconds`` stays frozen while paused
          * concurrent/repeated pause requests are idempotent (one segment)
          * resume deducts the confirmed segment exactly once and the job
            finishes successfully using the remaining limit

  Flow B  pause -> cancel on the ``hang`` workload
          * a paused group is still killed (SIGCONT + SIGTERM) and both pipes
            are collected; terminal state is ``cancelled``
          * pause/resume after cancel wrap-up starts are rejected with 409

  Flow C  pause -> resume with a short limit; the timeout must fire on the
          *remaining* budget after resume, and the confirmed pause is not
          counted as running time.

Usage:
    python3 examples/pause_demo.py [--base-url http://localhost:8000]
                                   [--skip-flow-c]
Exit code 0 means every assertion passed.  Set API_BASE instead of --base-url.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import threading
import time
import urllib.error
import urllib.request
from typing import Any, Dict, List, Optional, Tuple

TERMINAL = {"succeeded", "failed", "timeout", "cancelled", "error"}


class Client:
    def __init__(self, base_url: str):
        self.base = base_url.rstrip("/")

    def request(self, method: str, path: str,
                body: Optional[Dict[str, Any]] = None) -> Tuple[int, Any]:
        data = json.dumps(body).encode("utf-8") if body is not None else None
        headers = {"Accept": "application/json"}
        if body is not None:
            headers["Content-Type"] = "application/json"
        req = urllib.request.Request(self.base + path, data=data,
                                     headers=headers, method=method)
        try:
            with urllib.request.urlopen(req, timeout=20) as resp:
                raw = resp.read()
                return resp.status, json.loads(raw.decode("utf-8")) if raw else {}
        except urllib.error.HTTPError as exc:
            raw = exc.read()
            try:
                return exc.code, json.loads(raw.decode("utf-8"))
            except Exception:
                return exc.code, {"detail": raw.decode("utf-8", "replace")}

    def wait_health(self, deadline_s: float = 30.0) -> None:
        t0 = time.monotonic()
        last = ""
        while time.monotonic() - t0 < deadline_s:
            try:
                status, body = self.request("GET", "/healthz")
                if status == 200 and body.get("status") == "ok":
                    print(f"[ok] healthz reachable at {self.base} "
                          f"after {time.monotonic() - t0:.1f}s")
                    return
            except Exception as exc:  # connection refused while uvicorn boots
                last = repr(exc)
            time.sleep(0.5)
        raise RuntimeError(f"service did not become healthy: {last}")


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


def create(client: Client, report: Report, **payload: Any) -> Optional[str]:
    status, body = client.request("POST", "/api/v1/jobs", payload)
    report.check(status == 201, f"create job {payload.get('scenario')} -> 201",
                 f"HTTP {status} {body}")
    return body.get("job_id") if status == 201 else None


def snap(client: Client, jid: str) -> Dict[str, Any]:
    status, body = client.request("GET", f"/api/v1/jobs/{jid}")
    assert status == 200, (status, body)
    return body


def wait_terminal(client: Client, jid: str, timeout_s: float = 45.0) -> Dict[str, Any]:
    t0 = time.monotonic()
    s = snap(client, jid)
    while s["state"] not in TERMINAL:
        if time.monotonic() - t0 > timeout_s:
            raise AssertionError(f"job {jid} did not finish in {timeout_s}s: {s}")
        time.sleep(0.05)
        s = snap(client, jid)
    return s


def wait_pause(client: Client, jid: str, wanted: str, timeout_s: float = 8.0,
               interval: float = 0.01, record: Optional[List[str]] = None) -> Dict[str, Any]:
    t0 = time.monotonic()
    last: Dict[str, Any] = {}
    while time.monotonic() - t0 < timeout_s:
        last = snap(client, jid)
        if record is not None:
            record.append(last["pause_status"])
        if last["pause_status"] == wanted:
            return last
        time.sleep(interval)
    raise AssertionError(f"job {jid} never reached pause_status={wanted}; last={last}")


def all_live_stopped(group: Dict[str, Any]) -> bool:
    live = [m for m in group.get("members", []) if not m.get("zombie")]
    return bool(live) and all(m.get("state") in ("T", "t") for m in live)


def flow_pause_resume(client: Client, r: Report) -> None:
    r.section("Flow A: pause -> observe pausing/paused -> frozen remaining -> resume")
    jid = create(client, r, scenario="ticker", time_limit_seconds=30,
                 log_budget_bytes=4096, label="pause-demo-resume")
    if not jid:
        return
    print(f"  job {jid}: ticker (24 ticks x 0.25s), limit 30s")
    time.sleep(0.6)

    status, body = client.request("POST", f"/api/v1/jobs/{jid}/pause")
    r.check(status == 200 and body.get("pause_requested") is True,
            "POST /pause accepted", f"HTTP {status} {body}")
    print(f"  -> POST /pause -> {json.dumps(body, ensure_ascii=False)}")

    phases: List[str] = []
    paused = wait_pause(client, jid, "paused", record=phases)
    r.check("pausing" in phases, "polls observed the transient 'pausing' state",
            f"phases tail={phases[-12:]}")
    r.check(paused["pause_status"] == "paused", "snapshot reports pause_status=paused",
            str(paused.get("pause_status")))
    print(f"  evidence: saw phases {sorted(set(phases))}; paused snapshot "
          f"live={paused['group_live_count']} remaining={paused['remaining_time_seconds']}s")

    group = snap_group(client, jid)
    r.check(all_live_stopped(group), "every live group member is in /proc state T (SIGSTOP)",
            str([(m["pid"], m["state"]) for m in group.get("members", [])]))

    frozen = paused["remaining_time_seconds"]
    frozen_samples = []
    for _ in range(5):
        time.sleep(0.25)
        frozen_samples.append(snap(client, jid)["remaining_time_seconds"])
    print(f"  remaining while paused: {frozen_samples} (frozen at {frozen})")
    r.check(all(abs(x - frozen) <= 0.02 for x in frozen_samples),
            "remaining_time_seconds stays frozen during pause", str(frozen_samples))

    # Concurrent duplicates from multiple threads plus a sequential retry.
    outcomes: List[Tuple[int, Dict[str, Any]]] = []
    lock = threading.Lock()

    def duplicate_pause() -> None:
        st, bd = client.request("POST", f"/api/v1/jobs/{jid}/pause")
        with lock:
            outcomes.append((st, bd))

    threads = [threading.Thread(target=duplicate_pause) for _ in range(5)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    st, bd = client.request("POST", f"/api/v1/jobs/{jid}/pause")
    outcomes.append((st, bd))
    r.check(all(st == 200 for st, _ in outcomes),
            "6 duplicate/concurrent pause requests all HTTP 200",
            str([st for st, _ in outcomes]))
    r.check(all(bd.get("duplicate") is True for _, bd in outcomes),
            "all duplicate pause responses flagged duplicate=true",
            str([bd.get("duplicate") for _, bd in outcomes]))

    status, body = client.request("POST", f"/api/v1/jobs/{jid}/resume")
    r.check(status == 200, "POST /resume -> 200", f"HTTP {status} {body}")
    print(f"  -> POST /resume -> {json.dumps(body, ensure_ascii=False)}")
    resumed = wait_pause_until_count(client, jid, count=1, phase="active")
    segs = resumed["pause_segments"]
    r.check(resumed["pause_count"] == 1 and len(segs) == 1,
            "exactly one confirmed pause segment after duplicates+resume",
            f"count={resumed['pause_count']} segments={segs}")
    if segs:
        seg = segs[0]
        r.check(seg["ended_by"] == "resume" and 0.9 <= seg["duration_seconds"] <= 6.0,
                "segment recorded with resume attribution and ~hold duration", str(seg))
        r.check(abs(resumed["paused_seconds"] - seg["duration_seconds"]) < 0.01,
                "paused_seconds equals the single segment duration")
    r.check(abs(resumed["remaining_time_seconds"] - frozen) < 0.3,
            "remaining budget continues from the frozen value",
            f"frozen={frozen} resumed={resumed['remaining_time_seconds']}")
    print(f"  resumed: remaining={resumed['remaining_time_seconds']}s "
          f"paused_total={resumed['paused_seconds']}s segment={segs}")

    final = wait_terminal(client, jid)
    r.check(final["state"] == "succeeded" and final["exit_code"] == 0,
            "ticker job succeeds after pause/resume", f"state={final['state']} rc={final['exit_code']}")
    r.check(final["pause_count"] == 1, "terminal snapshot still shows one pause")
    r.check(final["duration_seconds"] > final["running_duration_seconds"],
            "wall duration exceeds billable running duration (pause excluded)",
            f"wall={final['duration_seconds']} running={final['running_duration_seconds']}")
    r.check(abs((final["duration_seconds"] - final["running_duration_seconds"])
                - final["paused_seconds"]) < 0.3,
            "duration - running_duration == paused_seconds (deducted once)",
            f"wall={final['duration_seconds']} run={final['running_duration_seconds']} "
            f"paused={final['paused_seconds']}")
    logs_st, logs = client.request("GET", f"/api/v1/jobs/{jid}/logs")
    out_text = logs.get("stdout", {}).get("content", "")
    err_text = logs.get("stderr", {}).get("content", "")
    r.check("ticker line 024/024" in out_text and "TICKER BUILD OK" in out_text,
            "all late ticker output captured after resume", out_text[-160:])
    r.check("ticker checkpoint 020/024" in err_text, "stderr checkpoints captured")
    group = snap_group(client, jid)
    r.check(group["live_count"] == 0, "group empty after successful resume run",
            f"live={group['live_count']}")

    st, _ = client.request("POST", f"/api/v1/jobs/{jid}/pause")
    r.check(st == 409, "pause after terminal -> 409", f"HTTP {st}")


def wait_pause_until_count(client: Client, jid: str, count: int, phase: str,
                           timeout_s: float = 6.0) -> Dict[str, Any]:
    t0 = time.monotonic()
    last: Dict[str, Any] = {}
    while time.monotonic() - t0 < timeout_s:
        last = snap(client, jid)
        if last["pause_count"] >= count and last["pause_status"] == phase:
            return last
        time.sleep(0.01)
    raise AssertionError(f"job {jid} did not reach count={count} phase={phase}: {last}")


def snap_group(client: Client, jid: str) -> Dict[str, Any]:
    status, body = client.request("GET", f"/api/v1/jobs/{jid}/group")
    assert status == 200, (status, body)
    return body


def flow_pause_cancel(client: Client, r: Report) -> None:
    r.section("Flow B: pause then cancel (paused group killed, both streams collected, 409 rules)")
    jid = create(client, r, scenario="hang", time_limit_seconds=60,
                 log_budget_bytes=2048, label="pause-demo-cancel")
    if not jid:
        return
    print(f"  job {jid}: hang worker sleeps 30s; limit 60s (we cancel)")
    time.sleep(0.7)
    st, body = client.request("POST", f"/api/v1/jobs/{jid}/pause")
    r.check(st == 200, "POST /pause on hang -> 200", f"HTTP {st} {body}")
    paused = wait_pause(client, jid, "paused")
    r.check(paused["pause_status"] == "paused" and paused["group_live_count"] >= 2,
            "hang group confirmed paused with >=2 live members", str(paused))
    group = snap_group(client, jid)
    r.check(all_live_stopped(group), "paused hang group all in state T",
            str([(m["pid"], m["state"]) for m in group.get("members", [])]))

    st, body = client.request("POST", f"/api/v1/jobs/{jid}/cancel")
    r.check(st == 200 and body.get("cancel_requested") is True,
            "POST /cancel on paused job -> 200", f"HTTP {st} {body}")
    print(f"  -> POST /cancel -> {json.dumps(body, ensure_ascii=False)}")

    st_p, body_p = client.request("POST", f"/api/v1/jobs/{jid}/pause")
    st_r, body_r = client.request("POST", f"/api/v1/jobs/{jid}/resume")
    r.check(st_p == 409 and bool(body_p.get("detail")),
            "pause during cancel wrap-up -> 409 with detail", f"HTTP {st_p} {body_p}")
    r.check(st_r == 409 and bool(body_r.get("detail")),
            "resume during cancel wrap-up -> 409 with detail", f"HTTP {st_r} {body_r}")
    print(f"  -> POST /pause  after cancel: HTTP {st_p} {body_p.get('detail')}")
    print(f"  -> POST /resume after cancel: HTTP {st_r} {body_r.get('detail')}")

    final = wait_terminal(client, jid, timeout_s=20)
    r.check(final["state"] == "cancelled" and final["cancelled"] is True,
            "paused job converges to cancelled", f"state={final['state']}")
    r.check(final["stop_reason"] == "cancel", "stop_reason=cancel")
    r.check(any("TERM" in s or "KILL" in s for s in final["kill_signals"]),
            f"group terminated by signal: {final['kill_signals']}")
    group = snap_group(client, jid)
    r.check(group["live_count"] == 0, "process group empty after pause-cancel",
            f"live={group['live_count']}")
    _, logs = client.request("GET", f"/api/v1/jobs/{jid}/logs")
    r.check("hang worker" in logs.get("stdout", {}).get("content", ""),
            "pre-cancel stdout collected", "")
    r.check(logs.get("stdout", {}).get("drained") and logs.get("stderr", {}).get("drained"),
            "both pipes drained during cancel cleanup")
    segs = final["pause_segments"]
    r.check(final["pause_count"] == 1 and len(segs) == 1 and segs[0]["ended_by"] == "cancel",
            "pause segment closed once and attributed to cancel", str(segs))
    st_p, _ = client.request("POST", f"/api/v1/jobs/{jid}/pause")
    r.check(st_p == 409, "pause after cancelled terminal -> 409", f"HTTP {st_p}")


def flow_resume_timeout(client: Client, r: Report) -> None:
    r.section("Flow C: resume uses the remaining limit (timeout fires on budget left)")
    jid = create(client, r, scenario="hang", time_limit_seconds=4.0,
                 log_budget_bytes=2048, label="pause-demo-resume-timeout")
    if not jid:
        return
    time.sleep(0.5)
    client.request("POST", f"/api/v1/jobs/{jid}/pause")
    paused = wait_pause(client, jid, "paused")
    frozen = paused["remaining_time_seconds"]
    r.check(frozen is not None and 2.2 < frozen < 3.9,
             f"remaining after early pause ~3.x s (got {frozen})", str(frozen))
    print(f"  frozen remaining at pause confirmation: {frozen}s; holding 1.2s")
    time.sleep(1.2)
    client.request("POST", f"/api/v1/jobs/{jid}/resume")
    resumed = wait_pause_until_count(client, jid, count=1, phase="active")
    seg_dur = resumed["pause_segments"][0]["duration_seconds"]
    r.check(0.9 <= seg_dur <= 2.5, f"confirmed segment ~1.2s (got {seg_dur:.3f})")
    r.check(abs(resumed["remaining_time_seconds"] - frozen) < 0.25,
            "remaining after resume equals frozen budget",
            f"frozen={frozen} resumed={resumed['remaining_time_seconds']}")

    t0 = time.monotonic()
    final = wait_terminal(client, jid, timeout_s=30)
    elapsed = time.monotonic() - t0
    r.check(final["state"] == "timeout" and final["timed_out"] is True,
            "job times out after resume on the remaining budget", f"state={final['state']}")
    running = final["running_duration_seconds"]
    r.check(running is not None and 3.7 <= running <= 5.2,
            f"billable running time ≈ 4s limit (got {running})", str(running))
    r.check(final["duration_seconds"] >= final["paused_seconds"] + 3.5,
             "wall duration includes the deducted pause",
             f"wall={final['duration_seconds']} paused={final['paused_seconds']}")
    r.check(abs((final["duration_seconds"] - final["paused_seconds"]) - running) < 0.05,
            "terminal accounting identity holds")
    group = snap_group(client, jid)
    r.check(group["live_count"] == 0, "timeout group fully killed", f"live={group['live_count']}")
    print(f"  timeout terminal after {elapsed:.1f}s client wait: "
          f"wall={final['duration_seconds']}s running={running}s "
          f"paused={final['paused_seconds']}s signals={final['kill_signals']}")


def main() -> int:
    parser = argparse.ArgumentParser(description="Pause/resume API demo + assertions")
    parser.add_argument("--base-url", default=os.environ.get("API_BASE", "http://localhost:8000"))
    parser.add_argument("--skip-flow-c", action="store_true",
                        help="skip the ~7s resume-timeout timing flow")
    args = parser.parse_args()

    r = Report()
    client = Client(args.base_url)
    print(f"CI Job Finalizer pause/resume demo against {args.base_url}")
    client.wait_health()

    flow_pause_resume(client, r)
    flow_pause_cancel(client, r)
    if not args.skip_flow_c:
        flow_resume_timeout(client, r)

    print("\n" + "#" * 78)
    print(f"PAUSE DEMO SUMMARY: {r.passed} passed, {r.failed} failed")
    for f in r.failures:
        print(f"  - {f}")
    print("#" * 78)
    return 1 if r.failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
