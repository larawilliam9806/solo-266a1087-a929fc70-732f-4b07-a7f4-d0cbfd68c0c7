"""Tests for job pause/resume.

Covers three layers:

* deterministic :class:`app.pause.PauseTracker` clock/accounting invariants;
* real-process TestClient flows: pause -> confirm (all group members in T) ->
  frozen remaining limit -> idempotent duplicate/concurrent requests ->
  resume with the remaining budget and exactly one deduction;
* pause-then-cancel (stopped group still killed, both streams collected,
  control requests rejected with 409);
* timeout after resume uses the remaining limit;
* the deadline race where pause is requested but stop-all is never confirmed
  (scanned state forced to running) still times out normally.
"""

from __future__ import annotations

import os
import sys
import time
from concurrent.futures import ThreadPoolExecutor

import pytest
from fastapi.testclient import TestClient

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from app.main import app  # noqa: E402
from app.pause import (  # noqa: E402
    PHASE_ACTIVE,
    PHASE_PAUSING,
    PHASE_PAUSED,
    PauseTracker,
    all_group_stopped,
)
import app.manager as manager_mod  # noqa: E402

TERMINAL = {"succeeded", "failed", "timeout", "cancelled", "error"}


@pytest.fixture(scope="module")
def client():
    with TestClient(app) as c:
        yield c


# --------------------------------------------------------------------------- helpers
def create_job(client: TestClient, **payload) -> str:
    resp = client.post("/api/v1/jobs", json=payload)
    assert resp.status_code == 201, resp.text
    return resp.json()["job_id"]


def get_snap(client: TestClient, job_id: str) -> dict:
    resp = client.get(f"/api/v1/jobs/{job_id}")
    assert resp.status_code == 200, resp.text
    return resp.json()


def wait_terminal(client: TestClient, job_id: str, timeout: float = 40.0) -> dict:
    deadline = time.monotonic() + timeout
    snap = get_snap(client, job_id)
    while snap["state"] not in TERMINAL:
        if time.monotonic() > deadline:
            raise AssertionError(
                f"job {job_id} stuck at state={snap['state']} "
                f"pause_status={snap.get('pause_status')} stop_reason={snap.get('stop_reason')}"
            )
        time.sleep(0.05)
        snap = get_snap(client, job_id)
    return snap


def poll_pause_until(client: TestClient, job_id: str, predicate, timeout: float = 8.0,
                     interval: float = 0.01):
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        last = get_snap(client, job_id)
        if predicate(last):
            return last
        time.sleep(interval)
    raise AssertionError(f"job {job_id} pause condition never reached; last={last}")


# --------------------------------------------------------------------------- pure clock
class TestPauseTrackerClock:
    def test_confirm_resume_deducts_segment_exactly_once(self):
        t = PauseTracker()
        start, limit = 1000.0, 10.0

        assert t.request_pause() is True
        assert t.phase == PHASE_PAUSING
        # Duplicate pause transition is a no-op.
        assert t.request_pause() is False
        # The unconfirmed pausing window still counts against the limit.
        assert t.remaining_seconds(1001.0, start, limit) == pytest.approx(9.0)

        assert t.confirm(1001.5) is True
        assert t.phase == PHASE_PAUSED
        # Clock frozen at the confirmation instant (10 - 1.5 = 8.5).
        assert t.remaining_seconds(1005.0, start, limit) == pytest.approx(8.5)

        action, seg = t.resume(1003.5)  # confirmed segment lasted 2.0s
        assert action == "closed"
        assert seg is not None and seg["duration_seconds"] == pytest.approx(2.0)
        assert t.pause_count == 1
        assert t.paused_total == pytest.approx(2.0)
        # Remaining is continuous across the resume instant.
        assert t.remaining_seconds(1003.5, start, limit) == pytest.approx(8.5)

        # Repeated resume creates no second deduction.
        action2, seg2 = t.resume(1004.0)
        assert action2 == "noop" and seg2 is None
        assert t.pause_count == 1 and t.paused_total == pytest.approx(2.0)
        # Deadline shifted by the deducted segment.
        assert t.deadline_mono(start, limit) == pytest.approx(1012.0)

    def test_resume_during_pausing_deducts_nothing(self):
        t = PauseTracker()
        t.request_pause()
        action, seg = t.resume(10.0)
        assert action == "cancelled-pending" and seg is None
        assert t.phase == PHASE_ACTIVE
        assert t.pause_count == 0 and t.paused_total == 0.0

        # A later fully-confirmed segment is still accounted once.
        assert t.request_pause() is True
        assert t.confirm(11.0) is True
        _, seg = t.resume(12.5)
        assert seg["duration_seconds"] == pytest.approx(1.5)
        assert t.pause_count == 1 and t.paused_total == pytest.approx(1.5)

    def test_multiple_segments_accumulate_and_freeze(self):
        t = PauseTracker()
        start, limit = 0.0, 100.0
        t.request_pause(); t.confirm(10.0); t.resume(12.0)   # +2s
        t.request_pause(); t.confirm(20.0); t.resume(25.0)   # +5s
        assert t.pause_count == 2
        assert t.paused_total == pytest.approx(7.0)
        assert t.deadline_mono(start, limit) == pytest.approx(107.0)
        assert t.running_elapsed_seconds(30.0, start) == pytest.approx(23.0)
        assert t.remaining_seconds(30.0, start, limit) == pytest.approx(77.0)

        # Open segment freezes the displayed remaining at confirmation:
        # by t=40 wall, 7s were already deducted, so running consumed = 33
        # and the frozen remaining is 100 - 33 = 67 (it stays 67 at t=99).
        t.request_pause(); t.confirm(40.0)
        assert t.remaining_seconds(99.0, start, limit) == pytest.approx(67.0)
        # Running elapsed at t=99 excludes the open segment [40,99] too:
        # 99 - 7 (closed) - 59 (open) = 33.
        assert t.running_elapsed_seconds(99.0, start) == pytest.approx(33.0)

    def test_begin_stop_closes_or_discards(self):
        t = PauseTracker()
        t.request_pause(); t.confirm(5.0)
        seg = t.begin_stop(7.5, None, "cancel")
        assert seg is not None
        assert seg["ended_by"] == "cancel"
        assert seg["duration_seconds"] == pytest.approx(2.5)
        assert t.pause_count == 1 and t.phase == PHASE_ACTIVE

        t2 = PauseTracker()
        t2.request_pause()
        assert t2.begin_stop(1.0, None, "timeout") is None
        assert t2.pause_count == 0 and t2.phase == PHASE_ACTIVE

    def test_all_group_stopped_predicate(self):
        assert all_group_stopped([{"zombie": False, "state": "T"},
                                 {"zombie": False, "state": "t"}])
        assert not all_group_stopped([{"zombie": False, "state": "T"},
                                      {"zombie": False, "state": "S"}])
        assert not all_group_stopped([{"zombie": True, "state": "Z"}])
        assert not all_group_stopped([])


# --------------------------------------------------------------------------- integration
def test_pause_unknown_job_returns_404(client: TestClient):
    assert client.post("/api/v1/jobs/does-not-exist/pause").status_code == 404
    assert client.post("/api/v1/jobs/does-not-exist/resume").status_code == 404


def test_pause_resume_ticker_freezes_clock_and_deducts_once(client: TestClient):
    jid = create_job(client, scenario="ticker", time_limit_seconds=30,
                     log_budget_bytes=4096, label="pytest-pause-resume")
    # Let the leader + ticker worker spawn and start emitting.
    time.sleep(0.6)

    resp = client.post(f"/api/v1/jobs/{jid}/pause")
    assert resp.status_code == 200, resp.text
    assert resp.json()["pause_requested"] is True

    # Fast polling must observe the transient "pausing" state and then "paused".
    seen_phases = []
    paused = poll_pause_until(
        client, jid,
        lambda s: (seen_phases.append(s["pause_status"]) or s["pause_status"] == "paused"),
        timeout=8.0, interval=0.01,
    )
    assert "pausing" in seen_phases, f"never observed pausing: {seen_phases[-10:]}"
    assert paused["pause_status"] == "paused"
    assert paused["group_live_count"] >= 2

    # /proc proves the whole group is actually stopped (SIGSTOP effect).
    group = client.get(f"/api/v1/jobs/{jid}/group").json()
    live_members = [m for m in group["members"] if not m["zombie"]]
    assert live_members, group
    assert all(m["state"] in ("T", "t") for m in live_members), \
        [(m["pid"], m["state"]) for m in live_members]

    # Remaining limit is frozen while paused.
    frozen_remaining = paused["remaining_time_seconds"]
    assert frozen_remaining is not None and 20.0 < frozen_remaining < 30.0
    rem_samples = [get_snap(client, jid)["remaining_time_seconds"] for _ in range(6)]
    time.sleep(1.0)
    rem_samples += [get_snap(client, jid)["remaining_time_seconds"] for _ in range(3)]
    assert all(abs(r - frozen_remaining) <= 0.02 for r in rem_samples), rem_samples

    # Concurrent + repeated duplicate pause requests: all idempotent, one segment.
    with ThreadPoolExecutor(max_workers=6) as pool:
        dup_responses = list(pool.map(
            lambda _: client.post(f"/api/v1/jobs/{jid}/pause"), range(6)))
    assert all(r.status_code == 200 for r in dup_responses)
    assert all(r.json()["duplicate"] is True for r in dup_responses)
    again = client.post(f"/api/v1/jobs/{jid}/pause")
    assert again.status_code == 200 and again.json()["duplicate"] is True

    # Resume and wait for the single segment to close.
    resp = client.post(f"/api/v1/jobs/{jid}/resume")
    assert resp.status_code == 200, resp.text
    resumed = poll_pause_until(
        client, jid,
        lambda s: s["pause_status"] == "active" and s["pause_count"] == 1,
        timeout=5.0, interval=0.01,
    )
    segments = resumed["pause_segments"]
    assert len(segments) == 1
    seg = segments[0]
    assert seg["ended_by"] == "resume"
    # The confirmed hold was roughly the ~1.2s sampling window plus scheduling.
    assert 0.9 <= seg["duration_seconds"] <= 5.0, seg
    assert abs(resumed["paused_seconds"] - seg["duration_seconds"]) < 0.01
    # Continuing uses the frozen remaining budget (no jump/re-reset).
    assert abs(resumed["remaining_time_seconds"] - frozen_remaining) < 0.25

    # The ticker finishes its ~6s of running work well inside the remaining limit.
    final = wait_terminal(client, jid, timeout=45)
    assert final["state"] == "succeeded", final
    assert final["exit_code"] == 0
    assert final["pause_count"] == 1
    assert len(final["pause_segments"]) == 1
    assert final["pause_segments"][0]["ended_by"] == "resume"
    assert final["pause_segments"][0]["seq"] == 1
    # Wall duration includes the pause; billable running duration excludes it.
    assert final["duration_seconds"] > final["running_duration_seconds"]
    assert abs(
        (final["duration_seconds"] - final["running_duration_seconds"])
        - final["paused_seconds"]
    ) < 0.25
    assert final["running_duration_seconds"] >= 5.0  # all 24 ticks * 0.25s

    logs = client.get(f"/api/v1/jobs/{jid}/logs").json()
    assert "ticker line 001/024" in logs["stdout"]["content"] or \
        "ticker compiler started" in logs["stdout"]["content"]
    assert "ticker line 024/024" in logs["stdout"]["content"]
    assert "TICKER BUILD OK" in logs["stdout"]["content"]
    assert "ticker checkpoint 020/024" in logs["stderr"]["content"]
    assert client.get(f"/api/v1/jobs/{jid}/group").json()["live_count"] == 0

    # Control requests on a terminal job are rejected.
    assert client.post(f"/api/v1/jobs/{jid}/pause").status_code == 409
    assert client.post(f"/api/v1/jobs/{jid}/resume").status_code == 409


def test_pause_after_main_script_exited_freezes_surviving_child(client: TestClient):
    """Spec headline: even if the build script (group leader) exits first, the
    clock stops only after the service confirms the surviving group member
    (the writer child) is stopped."""
    jid = create_job(client, scenario="child-writer", time_limit_seconds=20,
                     log_budget_bytes=4096, label="pytest-pause-after-leader-exit")

    # Wait until the leader has been reaped with rc=0 while the writer child
    # is still the only live group member.
    leader_gone = poll_pause_until(
        client, jid,
        lambda s: s.get("leader_exit_code") == 0 and s["group_live_count"] >= 1,
        timeout=8.0, interval=0.02,
    )
    assert leader_gone is not None
    assert leader_gone["leader_exit_code"] == 0
    assert leader_gone["group_live_count"] == 1, leader_gone["group_pids"]

    assert client.post(f"/api/v1/jobs/{jid}/pause").status_code == 200
    paused = poll_pause_until(client, jid, lambda s: s["pause_status"] == "paused",
                              timeout=8.0, interval=0.01)
    assert paused["pause_status"] == "paused"
    group = client.get(f"/api/v1/jobs/{jid}/group").json()
    live_members = [m for m in group["members"] if not m["zombie"]]
    assert len(live_members) == 1
    assert live_members[0]["state"] in ("T", "t")
    assert "worker.py" in live_members[0]["cmdline"], live_members[0]

    frozen = paused["remaining_time_seconds"]
    time.sleep(0.8)
    assert get_snap(client, jid)["remaining_time_seconds"] == pytest.approx(frozen, abs=0.02)

    assert client.post(f"/api/v1/jobs/{jid}/resume").status_code == 200
    poll_pause_until(client, jid,
                     lambda s: s["pause_status"] == "active" and s["pause_count"] == 1,
                     timeout=5.0, interval=0.01)

    final = wait_terminal(client, jid, timeout=30)
    assert final["state"] == "succeeded", final
    assert final["pause_count"] == 1
    logs = client.get(f"/api/v1/jobs/{jid}/logs").json()
    out = logs["stdout"]["content"]
    assert "main build script exiting NOW" in out
    assert "writer line 06/6" in out and "background compiler finished" in out
    # The parent exit marker still precedes the final child line after the pause.
    assert 0 <= out.find("main build script exiting NOW") < out.find("writer line 06/6")
    assert client.get(f"/api/v1/jobs/{jid}/group").json()["live_count"] == 0


def test_pause_alias_routes(client: TestClient):
    jid = create_job(client, scenario="hang", time_limit_seconds=30, log_budget_bytes=2048)
    time.sleep(0.6)
    assert client.post(f"/jobs/{jid}/pause").status_code == 200
    paused = poll_pause_until(client, jid, lambda s: s["pause_status"] == "paused")
    assert paused["pause_status"] == "paused"
    assert client.post(f"/jobs/{jid}/resume").status_code == 200
    poll_pause_until(client, jid, lambda s: s["pause_count"] == 1 and s["pause_status"] == "active")
    # Cancel through the canonical route and confirm the job still winds down.
    assert client.post(f"/api/v1/jobs/{jid}/cancel").status_code == 200
    final = wait_terminal(client, jid, timeout=20)
    assert final["state"] == "cancelled"


def test_pause_then_cancel_kills_group_and_collects_both_streams(client: TestClient):
    jid = create_job(client, scenario="hang", time_limit_seconds=60,
                     log_budget_bytes=2048, label="pytest-pause-cancel")
    time.sleep(0.7)
    assert client.post(f"/api/v1/jobs/{jid}/pause").status_code == 200
    paused = poll_pause_until(client, jid, lambda s: s["pause_status"] == "paused")
    assert paused["group_live_count"] >= 2
    group = client.get(f"/api/v1/jobs/{jid}/group").json()
    live_members = [m for m in group["members"] if not m["zombie"]]
    assert live_members and all(m["state"] in ("T", "t") for m in live_members)

    cancel = client.post(f"/api/v1/jobs/{jid}/cancel")
    assert cancel.status_code == 200 and cancel.json()["cancel_requested"] is True

    # New pause/resume are rejected as soon as cancel wrap-up begins.
    rp = client.post(f"/api/v1/jobs/{jid}/pause")
    rr = client.post(f"/api/v1/jobs/{jid}/resume")
    assert rp.status_code == 409, rp.text
    assert rr.status_code == 409, rr.text
    assert "409" or rp.json()["detail"]
    assert rp.json()["detail"] and rr.json()["detail"]

    final = wait_terminal(client, jid, timeout=20)
    assert final["state"] == "cancelled", final
    assert final["cancelled"] is True
    assert final["stop_reason"] == "cancel"
    assert any("TERM" in s or "KILL" in s for s in final["kill_signals"])
    assert client.get(f"/api/v1/jobs/{jid}/group").json()["live_count"] == 0

    logs = client.get(f"/api/v1/jobs/{jid}/logs").json()
    assert logs["state"] == "cancelled"
    assert "hang worker" in logs["stdout"]["content"]
    assert logs["stdout"]["drained"] and logs["stderr"]["drained"]

    # The confirmed pause was closed once and attributed to the cancel cleanup.
    assert final["pause_count"] == 1
    assert len(final["pause_segments"]) == 1
    seg = final["pause_segments"][0]
    assert seg["ended_by"] == "cancel"
    assert seg["duration_seconds"] >= 0.0

    # Repeated cancel stays the idempotent terminal-ish contract (200), while
    # pause/resume stay rejected.
    again_cancel = client.post(f"/api/v1/jobs/{jid}/cancel")
    assert again_cancel.status_code == 200
    assert client.post(f"/api/v1/jobs/{jid}/pause").status_code == 409


def test_timeout_after_resume_uses_remaining_limit(client: TestClient):
    jid = create_job(client, scenario="hang", time_limit_seconds=4.0,
                     log_budget_bytes=2048, label="pytest-resume-timeout")
    time.sleep(0.5)
    client.post(f"/api/v1/jobs/{jid}/pause")
    paused = poll_pause_until(client, jid, lambda s: s["pause_status"] == "paused")
    frozen = paused["remaining_time_seconds"]
    assert frozen is not None and 2.2 < frozen < 3.9, frozen

    # Hold the confirmed pause for ~1.2s; the limit must not shrink meanwhile.
    time.sleep(1.2)
    client.post(f"/api/v1/jobs/{jid}/resume")
    resumed = poll_pause_until(
        client, jid,
        lambda s: s["pause_status"] == "active" and s["pause_count"] == 1,
        timeout=5.0, interval=0.02,
    )
    seg_duration = resumed["pause_segments"][0]["duration_seconds"]
    assert 0.9 <= seg_duration <= 2.5, seg_duration
    assert abs(resumed["remaining_time_seconds"] - frozen) < 0.25

    final = wait_terminal(client, jid, timeout=30)
    assert final["state"] == "timeout", final
    assert final["timed_out"] is True
    assert final["stop_reason"] == "timeout"
    assert final["pause_count"] == 1
    assert final["pause_segments"][0]["ended_by"] == "resume"

    # Billable running time is the requested 4s limit (poll/cleanup slack).
    running = final["running_duration_seconds"]
    assert 3.7 <= running <= 5.2, running
    # Wall time additionally contains the deducted pause segment.
    assert final["duration_seconds"] >= final["paused_seconds"] + 3.5
    assert abs(
        (final["duration_seconds"] - final["paused_seconds"]) - running
    ) < 0.05
    assert any("TERM" in s or "KILL" in s for s in final["kill_signals"])
    assert client.get(f"/api/v1/jobs/{jid}/group").json()["live_count"] == 0
    logs = client.get(f"/api/v1/jobs/{jid}/logs").json()
    assert "hang worker" in logs["stdout"]["content"]


def test_timeout_proceeds_when_pause_never_confirmed(client: TestClient, monkeypatch):
    """Deadline race: SIGSTOP was sent but the service never observes all group
    members stopped (scan forced to running).  The job must time out normally
    instead of freezing the clock."""
    real_scan = manager_mod.list_group_members
    gate = {"block": True}

    def forced_running_scan(pgid: int):
        members = real_scan(pgid)
        if gate["block"] and members:
            for member in members:
                if not member.get("zombie"):
                    # Simulate stop-all confirmation never happening.
                    member["state"] = "R"
        return members

    monkeypatch.setattr(manager_mod, "list_group_members", forced_running_scan)

    jid = create_job(client, scenario="hang", time_limit_seconds=1.0,
                     log_budget_bytes=2048, label="pytest-pause-race-timeout")
    assert client.post(f"/api/v1/jobs/{jid}/pause").status_code == 200

    # Wait for the timeout decision while the confirmation gate is closed.
    decision = poll_pause_until(
        client, jid, lambda s: s["stop_reason"] == "timeout",
        timeout=15.0, interval=0.02,
    )
    assert decision["timed_out"] is True
    gate["block"] = False  # subsequent /proc scans report the real killed group

    final = wait_terminal(client, jid, timeout=20)
    assert final["state"] == "timeout", final
    assert final["timed_out"] is True
    # No confirmed segment -> nothing deducted, clock was not frozen.
    assert final["pause_count"] == 0
    assert final["pause_segments"] == []
    assert final["paused_seconds"] == 0.0
    assert final["duration_seconds"] < 4.0, final["duration_seconds"]
    assert client.get(f"/api/v1/jobs/{jid}/group").json()["live_count"] == 0
