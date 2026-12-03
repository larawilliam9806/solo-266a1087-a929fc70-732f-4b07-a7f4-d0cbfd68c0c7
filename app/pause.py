"""Pause/resume state machine and time-limit accounting.

The on-call operator can pause a running built-in build by job number.  The
supervisor implements the actual freeze at the process level with
``SIGSTOP``/``SIGCONT`` to the whole job process group (see
:mod:`app.procgroup`); this module owns the *timing* semantics so they are
deterministic and unit-testable:

* A pause request first enters ``pausing``: ``SIGSTOP`` has been sent but the
  service has not yet observed every live group member in a stopped state
  (``/proc`` state ``T``/``t``).  The time limit keeps counting during this
  window -- the clock is frozen only when the pause is *confirmed*.
* On confirmation the tracker enters ``paused`` and the remaining run budget
  is frozen at its current value.  While paused the displayed
  ``remaining_time_seconds`` does not move.
* On resume the confirmed segment ``[confirmed_at, resumed_at]`` is closed and
  its duration is added to ``paused_total`` exactly once.  The deadline then
  shifts by that amount, so the job continues with the remaining limit.
* A resume that arrives while still ``pausing`` cancels the unconfirmed pause
  (the supervisor sends ``SIGCONT`` to undo the pending ``SIGSTOP``); no
  segment is recorded and nothing is deducted.
* Every transition happens in the single supervisor thread; the API layer only
  sets boolean request flags, so concurrent or repeated pause/resume requests
  can never create more than one segment per confirmed pause.
"""

from __future__ import annotations

import threading
from typing import Any, Dict, List, Optional, Tuple

#: No pause in effect; the run clock is counting.
PHASE_ACTIVE = "active"
#: Pause requested + SIGSTOP sent; waiting for all live members to be stopped.
PHASE_PAUSING = "pausing"
#: All live group members observed stopped; the run clock is frozen.
PHASE_PAUSED = "paused"

#: /proc/<pid>/stat states that mean the process is stopped (SIGSTOP) or
#: tracing-stop (ptrace).  Zombies (``Z``) are excluded by the caller.
STOPPED_STATES = {"T", "t"}


def all_group_stopped(members: List[Dict[str, Any]]) -> bool:
    """Return True when every non-zombie group member is stopped.

    An empty live set is reported as False so callers can distinguish
    "nothing live to confirm" (the job is finishing) from "all stopped".
    """
    live = [m for m in members if not m.get("zombie")]
    if not live:
        return False
    return all(str(m.get("state")) in STOPPED_STATES for m in live)


class PauseTracker:
    """Thread-safe pause phase + deducted-pause accounting for one job."""

    def __init__(self) -> None:
        # RLock because status() holds the lock and delegates to the other
        # locking accessors (remaining_seconds/...).
        self._lock = threading.RLock()
        self.phase: str = PHASE_ACTIVE

        #: Number of *confirmed* pause segments closed so far.
        self.pause_count: int = 0
        #: Total seconds deducted from the run-time limit (closed segments).
        self.paused_total: float = 0.0
        #: One record per confirmed segment, appended exactly once on close.
        self.segments: List[Dict[str, Any]] = []

        # Open confirmed segment (phase == PHASE_PAUSED).  Monotonic clock for
        # duration math; wall clock only for the ISO timestamps in the API.
        self._segment_start_mono: Optional[float] = None
        self._segment_start_wall: Optional[float] = None
        self._seq: int = 0

    # ------------------------------------------------------------- transitions
    def request_pause(self) -> bool:
        """API/supervisor entry for a pause request.

        Returns True only when the tracker moved ``active -> pausing``.
        Duplicate requests while already pausing/paused are no-ops.
        """
        with self._lock:
            if self.phase != PHASE_ACTIVE:
                return False
            self.phase = PHASE_PAUSING
            return True

    def confirm(self, now_mono: float, now_wall: Optional[float] = None) -> bool:
        """Mark the pending pause confirmed (all live group procs stopped)."""
        with self._lock:
            if self.phase != PHASE_PAUSING:
                return False
            self.phase = PHASE_PAUSED
            self._segment_start_mono = now_mono
            self._segment_start_wall = now_wall
            self._seq += 1
            return True

    def abort_pending(self) -> None:
        """Drop an unconfirmed ``pausing`` pause (empty group / race)."""
        with self._lock:
            if self.phase == PHASE_PAUSING:
                self.phase = PHASE_ACTIVE

    def resume(
        self, now_mono: float, now_wall: Optional[float] = None
    ) -> Tuple[str, Optional[Dict[str, Any]]]:
        """Process a resume request.

        Returns ``(action, segment)`` where action is one of:

        * ``"closed"``: a confirmed segment was closed and deducted once;
        * ``"cancelled-pending"``: the pause was never confirmed, no deduction;
        * ``"noop"``: there was no pause in effect.
        """
        with self._lock:
            if self.phase == PHASE_PAUSED:
                seg = self._close_locked(now_mono, now_wall, ended_by="resume")
                return "closed", seg
            if self.phase == PHASE_PAUSING:
                self.phase = PHASE_ACTIVE
                return "cancelled-pending", None
            return "noop", None

    def begin_stop(
        self, now_mono: float, now_wall: Optional[float], reason: str
    ) -> Optional[Dict[str, Any]]:
        """Close out pause state when cancel/timeout cleanup starts.

        A confirmed-but-still-open segment is recorded (and deducted) exactly
        like a resume; an unconfirmed pending pause is discarded.  The tracker
        returns to ``active`` so the terminal snapshot's pause_status describes
        no live pause.
        """
        with self._lock:
            if self.phase == PHASE_PAUSED:
                return self._close_locked(now_mono, now_wall, ended_by=reason)
            if self.phase == PHASE_PAUSING:
                self.phase = PHASE_ACTIVE
            return None

    def close_open_segment(
        self, now_mono: float, now_wall: Optional[float] = None,
        ended_by: str = "completed",
    ) -> Optional[Dict[str, Any]]:
        """Close an open confirmed segment without a resume (rare completion
        race where the group emptied while paused)."""
        with self._lock:
            if self.phase == PHASE_PAUSED:
                return self._close_locked(now_mono, now_wall, ended_by=ended_by)
            return None

    def _close_locked(
        self, now_mono: float, now_wall: Optional[float], ended_by: str
    ) -> Dict[str, Any]:
        assert self._segment_start_mono is not None
        duration = max(0.0, now_mono - self._segment_start_mono)
        self.pause_count += 1
        self.paused_total += duration
        seg = {
            "seq": self.pause_count,
            "started_wall": self._segment_start_wall,
            "ended_wall": now_wall,
            "started_mono": self._segment_start_mono,
            "ended_mono": now_mono,
            "duration_seconds": duration,
            "ended_by": ended_by,
        }
        self.segments.append(seg)
        self._segment_start_mono = None
        self._segment_start_wall = None
        self.phase = PHASE_ACTIVE
        return seg

    # ------------------------------------------------------------------ timing
    def deadline_mono(self, started_mono: float, time_limit_seconds: float) -> float:
        """Monotonic instant at which running time is exhausted.

        Closed confirmed segments have already been deducted (their duration
        shifted the deadline); the open confirmed segment is intentionally not
        included -- deadline enforcement is skipped while ``paused`` and the
        segment is folded in when it closes.
        """
        with self._lock:
            return started_mono + float(time_limit_seconds) + self.paused_total

    def remaining_seconds(
        self, now_mono: float, started_mono: float, time_limit_seconds: float
    ) -> float:
        """Remaining run budget.

        While paused the value is frozen at the confirmation instant; during
        active/pausing wall time (including the unconfirmed pause window)
        counts normally.
        """
        with self._lock:
            limit = float(time_limit_seconds)
            if self.phase == PHASE_PAUSED and self._segment_start_mono is not None:
                running_consumed = (
                    self._segment_start_mono - started_mono
                ) - self.paused_total
            else:
                running_consumed = (now_mono - started_mono) - self.paused_total
            return max(0.0, limit - running_consumed)

    def running_elapsed_seconds(
        self, now_mono: float, started_mono: float
    ) -> float:
        """Wall time minus all confirmed pause time (open segment included)."""
        with self._lock:
            deducted = self.paused_total
            if self.phase == PHASE_PAUSED and self._segment_start_mono is not None:
                deducted += max(0.0, now_mono - self._segment_start_mono)
            return max(0.0, now_mono - started_mono - deducted)

    def status(self, now_mono: float, started_mono: Optional[float],
               time_limit_seconds: float) -> Dict[str, Any]:
        """JSON-safe-ish snapshot used by the API layer."""
        with self._lock:
            remaining = None
            if started_mono is not None:
                remaining = self.remaining_seconds(
                    now_mono, started_mono, time_limit_seconds
                )
            return {
                "phase": self.phase,
                "pause_count": self.pause_count,
                "paused_total": self.paused_total,
                "remaining": remaining,
                "segments": list(self.segments),
            }
