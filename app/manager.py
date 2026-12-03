"""Job model and lifecycle supervisor.

End-of-job semantics (the core requirement):

A job is only finished when **both** hold:

1. there are no *live* (non-zombie) processes left in the job's process group;
2. both output pipes have reached EOF, i.e. the reader threads drained every
   byte the group (or any inherited write end) produced.

At the caller-supplied deadline, if the group still contains live processes the
job is recorded as ``timeout``; the whole group is signalled (SIGTERM, then
SIGKILL after a grace period) and the remaining pipe output is collected until
EOF.  A manual cancel uses the same cleanup path and records ``cancelled``.

A dedicated reader thread per pipe continuously drains output so a verbose
child can never block on a full pipe buffer.
"""

from __future__ import annotations

import logging
import os
import signal
import subprocess
import sys
import threading
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional

from .logs import StreamLog
from .pause import (
    PauseTracker,
    PHASE_ACTIVE,
    PHASE_PAUSING,
    PHASE_PAUSED,
    all_group_stopped,
)
from .procgroup import kill_group, list_group_members, signal_name

logger = logging.getLogger("ci_jobs")

#: States exposed through the API.
QUEUED = "queued"
RUNNING = "running"
SUCCEEDED = "succeeded"
FAILED = "failed"
TIMEOUT = "timeout"
CANCELLED = "cancelled"
ERROR = "error"

TERMINAL_STATES = {SUCCEEDED, FAILED, TIMEOUT, CANCELLED, ERROR}


class JobControlConflict(RuntimeError):
    """Raised when pause/resume is requested after stop wrap-up began or the
    job already reached a terminal state.  The API maps this to HTTP 409."""

#: How long to wait after SIGTERM before escalating to SIGKILL.
SIGTERM_GRACE_SECONDS = 2.0
#: Hard cap on cleanup after a stop decision, so a wedged pipe cannot hang us.
CLEANUP_HARD_LIMIT_SECONDS = 10.0
#: Polling interval of the supervisor loop.
POLL_INTERVAL_SECONDS = 0.1

#: Built-in sample location.  In the container it is /app/samples; in a local
#: checkout it is <repo>/samples.  ``CI_SAMPLE_SCRIPT`` overrides both.
_DEFAULT_SAMPLE = Path(__file__).resolve().parent.parent / "samples" / "build_sample.py"
SAMPLE_SCRIPT = Path(os.environ.get("CI_SAMPLE_SCRIPT", str(_DEFAULT_SAMPLE)))


def iso_timestamp(wall_seconds: Optional[float]) -> Optional[str]:
    if wall_seconds is None:
        return None
    return datetime.fromtimestamp(wall_seconds, tz=timezone.utc).isoformat()


class Job:
    def __init__(
        self,
        job_id: str,
        scenario: str,
        time_limit_seconds: float,
        log_budget_bytes: int,
        label: Optional[str] = None,
    ):
        self.id = job_id
        self.scenario = scenario
        self.time_limit_seconds = float(time_limit_seconds)
        self.log_budget_bytes = int(log_budget_bytes)
        self.label = label

        self.created_wall = time.time()
        self.started_wall: Optional[float] = None
        self.ended_wall: Optional[float] = None
        self.started_mono: Optional[float] = None
        self.duration_seconds: Optional[float] = None
        #: Wall duration minus all confirmed pause segments (the billable run).
        self.running_duration_seconds: Optional[float] = None

        self.state: str = QUEUED
        self.error: Optional[str] = None

        # Process group / leader bookkeeping.
        self.leader_pid: Optional[int] = None
        self.pgid: Optional[int] = None
        self.leader_exit_code: Optional[int] = None
        self.exit_code: Optional[int] = None
        self.kill_signals: List[str] = []

        # Latest /proc group snapshot.
        self.group_members: List[Dict[str, Any]] = []
        self.group_live_count = 0
        self.group_pids: List[int] = []

        # Output collectors: one rolling tail per stream, capacity = budget so
        # every suffix the retention planner may ask for is still buffered.
        self.stdout = StreamLog(self.log_budget_bytes)
        self.stderr = StreamLog(self.log_budget_bytes)

        # Pause/resume accounting and the API -> supervisor request flags.  The
        # PauseTracker is mutated only by the supervisor thread; the API layer
        # sets the boolean flags under ``_lock`` and reads snapshots.
        self.pause = PauseTracker()
        self.pause_requested = False
        self.resume_requested = False

        # Control flags.
        self.cancel_requested = False
        self.timed_out = False
        self.cancelled = False
        #: None until a stop decision is made; "timeout" | "cancel".  The job
        #: stays in RUNNING until group cleanup + pipe drain converge, then the
        #: terminal state (timeout/cancelled) is assigned by mark_terminal().
        self.stop_reason: Optional[str] = None

        self._lock = threading.Lock()

    def mark_terminal(self, state: str, exit_code: Optional[int] = None) -> None:
        self.state = state
        self.exit_code = exit_code
        self.ended_wall = time.time()
        if self.started_mono is not None:
            wall_duration = max(0.0, time.monotonic() - self.started_mono)
            self.duration_seconds = wall_duration
            # Every confirmed pause segment is closed by the supervisor before
            # terminal assignment, so paused_total is the full deducted time.
            self.running_duration_seconds = max(
                0.0, wall_duration - self.pause.paused_total
            )


class JobManager:
    """Owns all jobs and their supervisor threads (process-local registry)."""

    def __init__(self, sample_script: Optional[Path] = None):
        self._jobs: Dict[str, Job] = {}
        self._lock = threading.RLock()
        self._threads: List[threading.Thread] = []
        self._sample_script = Path(sample_script) if sample_script else SAMPLE_SCRIPT
        self._shutdown = False

    # ------------------------------------------------------------------ registry
    def create_job(
        self,
        scenario: str,
        time_limit_seconds: float,
        log_budget_bytes: int,
        label: Optional[str] = None,
    ) -> Job:
        job = Job(
            uuid.uuid4().hex[:12],
            scenario=scenario,
            time_limit_seconds=time_limit_seconds,
            log_budget_bytes=log_budget_bytes,
            label=label,
        )
        with self._lock:
            self._jobs[job.id] = job
        thread = threading.Thread(
            target=self._supervise,
            args=(job,),
            name=f"job-{job.id}",
            daemon=True,
        )
        thread.start()
        self._threads.append(thread)
        logger.info(
            "job %s created scenario=%s limit=%.2fs budget=%d",
            job.id, scenario, time_limit_seconds, log_budget_bytes,
        )
        return job

    def get(self, job_id: str) -> Optional[Job]:
        with self._lock:
            return self._jobs.get(job_id)

    def list_jobs(self) -> List[Job]:
        with self._lock:
            return list(self._jobs.values())

    def request_cancel(self, job: Job) -> bool:
        with self._lock:
            if job.state in TERMINAL_STATES:
                return False
            job.cancel_requested = True
        return True

    # ------------------------------------------------------------- pause control
    @staticmethod
    def _control_open(job: Job) -> None:
        """Raise JobControlConflict once cancel/timeout wrap-up or terminal."""
        if job.state in TERMINAL_STATES:
            raise JobControlConflict(
                f"job {job.id} is already terminal ({job.state}); "
                "pause/resume are rejected"
            )
        if job.stop_reason is not None or job.cancel_requested:
            raise JobControlConflict(
                f"job {job.id} stop wrap-up ({job.stop_reason or 'cancel'}) "
                "has started; pause/resume are rejected"
            )

    def pause_view(self, job: Job) -> Dict[str, Any]:
        now = time.monotonic()
        status = job.pause.status(
            now, job.started_mono, job.time_limit_seconds
        )
        remaining = (
            round(status["remaining"], 3)
            if status["remaining"] is not None else None
        )
        phase = status["phase"]
        return {
            "pause_status": phase,
            # Aliases for callers that prefer ``pause_state`` / ``remaining_seconds``.
            "pause_state": phase,
            "is_paused": phase == PHASE_PAUSED,
            "pause_count": status["pause_count"],
            "paused_seconds": round(status["paused_total"], 3),
            "remaining_time_seconds": remaining,
            "remaining_seconds": remaining,
            "pause_segments": [self._segment_view(s) for s in status["segments"]],
        }

    @staticmethod
    def _segment_view(seg: Dict[str, Any]) -> Dict[str, Any]:
        return {
            "seq": seg["seq"],
            "started_at": iso_timestamp(seg.get("started_wall")),
            "ended_at": iso_timestamp(seg.get("ended_wall")),
            "duration_seconds": round(float(seg["duration_seconds"]), 3),
            "ended_by": seg["ended_by"],
        }

    def request_pause(self, job: Job) -> Dict[str, Any]:
        """Accept an idempotent pause request.

        A pause already pending/confirmed (or a request flag already waiting
        for the supervisor) yields ``duplicate=True`` and creates no new
        segment.  Requests after stop wrap-up/terminal raise
        :class:`JobControlConflict` (HTTP 409).
        """
        with job._lock:
            self._control_open(job)
            phase = job.pause.phase
            if phase in (PHASE_PAUSING, PHASE_PAUSED) or job.pause_requested:
                view = self.pause_view(job)
                view.update({"job_id": job.id, "state": job.state,
                             "pause_requested": False, "duplicate": True})
                return view
            job.pause_requested = True
            view = self.pause_view(job)
            view.update({"job_id": job.id, "state": job.state,
                         "pause_requested": True, "duplicate": False})
            return view

    def request_resume(self, job: Job) -> Dict[str, Any]:
        """Accept an idempotent resume request (see request_pause)."""
        with job._lock:
            self._control_open(job)
            phase = job.pause.phase
            # Already a resume waiting for the supervisor, or nothing is paused
            # and no pause is queued ahead of us: idempotent no-op.
            if job.resume_requested or (phase == PHASE_ACTIVE and not job.pause_requested):
                view = self.pause_view(job)
                view.update({"job_id": job.id, "state": job.state,
                             "resume_requested": False, "duplicate": True})
                return view
            job.resume_requested = True
            view = self.pause_view(job)
            view.update({"job_id": job.id, "state": job.state,
                         "resume_requested": True, "duplicate": False})
            return view

    def shutdown(self) -> None:
        """Best-effort cleanup on API process exit: stop every active group."""
        self._shutdown = True
        for job in self.list_jobs():
            if job.state not in TERMINAL_STATES and job.pgid:
                logger.info("shutdown: killing group %s for job %s", job.pgid, job.id)
                kill_group(job.pgid, signal.SIGTERM)

    # ------------------------------------------------------------------ snapshots
    def status_snapshot(self, job: Job) -> Dict[str, Any]:
        pause = self.pause_view(job)
        return {
            "job_id": job.id,
            "scenario": job.scenario,
            "label": job.label,
            "state": job.state,
            "created_at": iso_timestamp(job.created_wall),
            "started_at": iso_timestamp(job.started_wall),
            "ended_at": iso_timestamp(job.ended_wall),
            "duration_seconds": (
                round(job.duration_seconds, 3) if job.duration_seconds is not None else None
            ),
            "running_duration_seconds": (
                round(job.running_duration_seconds, 3)
                if job.running_duration_seconds is not None else None
            ),
            "time_limit_seconds": job.time_limit_seconds,
            "remaining_time_seconds": pause["remaining_time_seconds"],
            "remaining_seconds": pause["remaining_seconds"],
            "pause_status": pause["pause_status"],
            "pause_state": pause["pause_state"],
            "is_paused": pause["is_paused"],
            "pause_count": pause["pause_count"],
            "paused_seconds": pause["paused_seconds"],
            "pause_segments": pause["pause_segments"],
            "log_budget_bytes": job.log_budget_bytes,
            "timed_out": job.timed_out,
            "cancel_requested": job.cancel_requested,
            "cancelled": job.cancelled,
            "stop_reason": job.stop_reason,
            "leader_pid": job.leader_pid,
            "pgid": job.pgid,
            "leader_exit_code": job.leader_exit_code,
            "exit_code": job.exit_code,
            "kill_signals": list(job.kill_signals),
            "group_live_count": job.group_live_count,
            "group_pids": list(job.group_pids),
            "stdout_drained": job.stdout.drained,
            "stderr_drained": job.stderr.drained,
            "stdout_total_bytes": job.stdout.total_bytes,
            "stderr_total_bytes": job.stderr.total_bytes,
            "error": job.error,
            "sample_script": str(self._sample_script),
        }

    def group_snapshot(self, job: Job) -> Dict[str, Any]:
        members = list_group_members(job.pgid) if job.pgid else []
        live = [m for m in members if not m["zombie"]]
        return {
            "job_id": job.id,
            "pgid": job.pgid,
            "live_count": len(live),
            "member_count": len(members),
            "members": members,
        }

    # ------------------------------------------------------------------ runner
    def _child_env(self, job: Job) -> Dict[str, str]:
        env = dict(os.environ)
        env["PYTHONUNBUFFERED"] = "1"
        env["PYTHONDONTWRITEBYTECODE"] = "1"
        env["CI_JOB_ID"] = job.id
        env["CI_JOB_SCENARIO"] = job.scenario
        return env

    def _reader(self, pipe: Any, stream: StreamLog, stream_name: str, job_id: str) -> None:
        try:
            while True:
                try:
                    chunk = os.read(pipe.fileno(), 65536)
                except OSError:
                    break
                if not chunk:
                    break
                stream.append(chunk)
        except Exception:  # pragma: no cover - reader must never die loudly
            logger.exception("job %s %s reader failed", job_id, stream_name)
        finally:
            stream.mark_drained()
            try:
                pipe.close()
            except Exception:
                pass

    def _spawn_sample(self, job: Job) -> subprocess.Popen:
        if not self._sample_script.exists():
            raise FileNotFoundError(f"built-in sample not found: {self._sample_script}")
        return subprocess.Popen(
            [sys.executable, str(self._sample_script), job.scenario],
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            cwd=str(self._sample_script.parent.parent),
            env=self._child_env(job),
            # New session + new process group; child pid == pgid.  All sample
            # descendants inherit this group unless they setsid themselves.
            start_new_session=True,
            close_fds=True,
        )

    def _supervise(self, job: Job) -> None:
        job.state = RUNNING
        job.started_wall = time.time()
        job.started_mono = time.monotonic()

        try:
            proc = self._spawn_sample(job)
        except Exception as exc:
            logger.exception("job %s failed to spawn sample", job.id)
            job.error = f"failed to spawn built-in sample: {exc!r}"
            job.mark_terminal(ERROR)
            return

        job.leader_pid = proc.pid
        job.pgid = proc.pid

        out_thread = threading.Thread(
            target=self._reader,
            args=(proc.stdout, job.stdout, "stdout", job.id),
            name=f"job-{job.id}-stdout",
            daemon=True,
        )
        err_thread = threading.Thread(
            target=self._reader,
            args=(proc.stderr, job.stderr, "stderr", job.id),
            name=f"job-{job.id}-stderr",
            daemon=True,
        )
        out_thread.start()
        err_thread.start()

        started_mono = job.started_mono
        pause = job.pause
        stop_reason: Optional[str] = None  # "timeout" | "cancel"
        stop_started_mono: Optional[float] = None
        escalate_at_mono: Optional[float] = None
        escalated_kill = False

        try:
            while True:
                now = time.monotonic()
                wall = time.time()

                # Reap / observe the direct leader (the build script itself).
                rc = proc.poll()
                if rc is not None and job.leader_exit_code is None:
                    job.leader_exit_code = rc
                    logger.info("job %s leader pid=%s exited rc=%s", job.id, job.leader_pid, rc)

                members = list_group_members(job.pgid)
                job.group_members = members
                live = [m for m in members if not m["zombie"]]
                job.group_live_count = len(live)
                job.group_pids = [int(m["pid"]) for m in live]

                out_eof = job.stdout.drained
                err_eof = job.stderr.drained

                # ---- consume pause/resume request flags (single consumer) ----
                # Pause is handled before resume so a pause and an immediate
                # resume queued in the same tick net out to no frozen segment.
                if job.pause_requested:
                    job.pause_requested = False
                    if (
                        stop_reason is None
                        and not job.cancel_requested
                        and pause.phase == PHASE_ACTIVE
                        and pause.request_pause()
                    ):
                        logger.info(
                            "job %s pause requested; sending SIGSTOP to group %s (%d live)",
                            job.id, job.pgid, len(live),
                        )
                        kill_group(job.pgid, signal.SIGSTOP)

                if job.resume_requested:
                    job.resume_requested = False
                    action, seg = pause.resume(now, wall)
                    if action == "closed" and seg is not None:
                        logger.info(
                            "job %s resumed after confirmed pause #%d (%.3fs deducted)",
                            job.id, seg["seq"], seg["duration_seconds"],
                        )
                        # Resume the whole group; processes that were not yet
                        # stopped are unaffected by SIGCONT.
                        kill_group(job.pgid, signal.SIGCONT)
                    elif action == "cancelled-pending":
                        logger.info(
                            "job %s resume arrived before pause confirmation; "
                            "undoing pending SIGSTOP", job.id,
                        )
                        kill_group(job.pgid, signal.SIGCONT)

                # ---- pause confirmation: all live group members stopped? -----
                # The run clock is frozen ONLY here, once the scan proves every
                # non-zombie member is in T/t state.  The pausing window and
                # any unconfirmed request keep counting against the limit.
                if pause.phase == PHASE_PAUSING:
                    deadline_at = pause.deadline_mono(started_mono, job.time_limit_seconds)
                    if not live:
                        # No live process left to stop; the normal completion /
                        # timeout logic decides the job.  Drop the pending pause.
                        pause.abort_pending()
                        logger.info(
                            "job %s group empty while pause confirming; pause dropped", job.id
                        )
                    elif all_group_stopped(members):
                        if now >= deadline_at:
                            # The deadline was reached before stop-all was
                            # confirmed: per contract this is an ordinary timeout
                            # (the trigger below fires with the group still live).
                            logger.warning(
                                "job %s limit reached (%.2fs) before pause "
                                "confirmation with %d member(s); timeout proceeds",
                                job.id, job.time_limit_seconds, len(live),
                            )
                        else:
                            pause.confirm(now, wall)
                            logger.info(
                                "job %s pause confirmed: all %d live group "
                                "process(es) stopped; clock frozen, remaining=%.3fs",
                                job.id, len(live),
                                pause.remaining_seconds(
                                    now, started_mono, job.time_limit_seconds
                                ),
                            )

                # ---- stop triggers -------------------------------------------------
                if stop_reason is None:
                    if job.cancel_requested:
                        stop_reason = "cancel"
                        stop_started_mono = now
                        job.stop_reason = "cancel"
                        job.cancelled = True
                        seg = pause.begin_stop(now, wall, "cancel")
                        if seg is not None:
                            logger.info(
                                "job %s cancel while paused; confirmed pause #%d "
                                "(%.3fs) counted once before cleanup",
                                job.id, seg["seq"], seg["duration_seconds"],
                            )
                        logger.info("job %s cancel requested; signalling group %s", job.id, job.pgid)
                        # Wake stopped members so SIGTERM is delivered and
                        # handled; harmless to already-running members.
                        kill_group(job.pgid, signal.SIGCONT)
                        if kill_group(job.pgid, signal.SIGTERM):
                            job.kill_signals.append(signal_name(signal.SIGTERM))
                        escalate_at_mono = now + SIGTERM_GRACE_SECONDS
                    elif pause.phase != PHASE_PAUSED:
                        # While fully paused the clock is frozen (the open
                        # segment is not yet in paused_total); deadline
                        # enforcement resumes only after the segment closes.
                        deadline_at = pause.deadline_mono(started_mono, job.time_limit_seconds)
                        if now >= deadline_at and live:
                            # Deadline reached WITH processes still in the group
                            # (this also covers a pause whose confirmation lost
                            # the deadline race).  Record the timeout decision
                            # immediately (visible via timed_out/stop_reason) but
                            # keep state=running until the group is killed and
                            # the pipes are fully drained; the terminal state is
                            # assigned at finalize below.
                            stop_reason = "timeout"
                            stop_started_mono = now
                            job.stop_reason = "timeout"
                            job.timed_out = True
                            seg = pause.begin_stop(now, wall, "timeout")
                            logger.warning(
                                "job %s hit %.2fs limit with %d live group process(es) %s; "
                                "terminating group %s%s",
                                job.id, job.time_limit_seconds, len(live),
                                job.group_pids, job.pgid,
                                f" (open pause segment {seg['seq']} closed)" if seg else "",
                            )
                            kill_group(job.pgid, signal.SIGCONT)
                            if kill_group(job.pgid, signal.SIGTERM):
                                job.kill_signals.append(signal_name(signal.SIGTERM))
                            escalate_at_mono = now + SIGTERM_GRACE_SECONDS
                        # If the group is already empty we simply fall through to
                        # the normal completion check and wait for pipe EOF.

                # ---- escalation SIGKILL after grace -------------------------------
                if stop_reason is not None and not escalated_kill and escalate_at_mono is not None:
                    if now >= escalate_at_mono and live:
                        logger.warning("job %s group %s survived SIGTERM; sending SIGKILL",
                                       job.id, job.pgid)
                        if kill_group(job.pgid, signal.SIGKILL):
                            job.kill_signals.append(signal_name(signal.SIGKILL))
                        escalated_kill = True

                # ---- completion: group empty AND both pipes drained ---------------
                fully_done = rc is not None and not live and out_eof and err_eof
                if fully_done:
                    # Accounting safety: close any open confirmed pause segment
                    # before computing terminal run duration (normally a paused
                    # job cannot reach this branch because its members are T).
                    pause.close_open_segment(now, wall, ended_by="completed")
                    job.exit_code = rc
                    if stop_reason == "timeout":
                        job.mark_terminal(TIMEOUT, exit_code=rc)
                    elif stop_reason == "cancel":
                        job.mark_terminal(CANCELLED, exit_code=rc)
                    else:
                        job.mark_terminal(SUCCEEDED if rc == 0 else FAILED, exit_code=rc)
                    logger.info(
                        "job %s finished state=%s rc=%s duration=%.3fs "
                        "running=%.3fs paused=%.3fs pause_segments=%d out=%d err=%d",
                        job.id, job.state, rc,
                        job.duration_seconds or -1,
                        job.running_duration_seconds or -1,
                        pause.paused_total, pause.pause_count,
                        job.stdout.total_bytes, job.stderr.total_bytes,
                    )
                    break

                # ---- hard cleanup safety net ---------------------------------------
                if (
                    stop_reason is not None
                    and stop_started_mono is not None
                    and now - stop_started_mono > CLEANUP_HARD_LIMIT_SECONDS
                ):
                    logger.error(
                        "job %s cleanup did not converge (rc=%s live=%s out_eof=%s err_eof=%s); "
                        "force-finalizing",
                        job.id, rc, job.group_pids, out_eof, err_eof,
                    )
                    kill_group(job.pgid, signal.SIGKILL)
                    job.exit_code = rc
                    final_state = TIMEOUT if stop_reason == "timeout" else CANCELLED
                    job.mark_terminal(final_state, exit_code=rc)
                    break

                time.sleep(POLL_INTERVAL_SECONDS)
        finally:
            # Reap the leader if the loop exited for any reason, then give the
            # reader threads a moment to flush the last bytes after EOF.
            try:
                if proc.poll() is None:
                    proc.wait(timeout=5)
            except Exception:
                try:
                    proc.kill()
                except Exception:
                    pass
            out_thread.join(timeout=5.0)
            err_thread.join(timeout=5.0)
            for pipe in (proc.stdout, proc.stderr):
                try:
                    pipe.close()
                except Exception:
                    pass

        # If the safety net broke the loop while readers were still alive, make
        # sure drained flags are eventually set by the daemon threads; the
        # snapshots above already captured everything retained.
