"""FastAPI application: Linux CI job finalization service.

Run locally (development)::

    python -m uvicorn app.main:app --host 0.0.0.0 --port 8000

Or via Docker Compose (see docker-compose.yml).
"""

from __future__ import annotations

import logging
import os
from contextlib import asynccontextmanager
from typing import Literal

from fastapi import FastAPI, HTTPException, Response
from fastapi.responses import JSONResponse

from .manager import TERMINAL_STATES, JobControlConflict, JobManager
from .models import JobCreate, JobCreated, JobLogsOut, StreamLogView
from .retention import MIN_TAIL_BYTES, plan_tails

logging.basicConfig(
    level=os.environ.get("CI_LOG_LEVEL", "INFO").upper(),
    format="%(asctime)s %(levelname)s %(name)s: %(message)s",
)
logger = logging.getLogger("ci_jobs.api")

manager = JobManager()


@asynccontextmanager
async def lifespan(app: FastAPI):
    logger.info("CI job finalizer starting; sample=%s", manager._sample_script)
    yield
    logger.info("CI job finalizer shutting down; cleaning active job groups")
    manager.shutdown()


app = FastAPI(
    title="CI Job Finalizer",
    version="1.0.0",
    description=(
        "Linux CI 作业收尾服务：运行内置构建样例，按作业号查询状态/日志，"
        "进程组清空且双路输出收尽才结束；支持按作业号暂停（SIGSTOP 整组，"
        "确认全停后才冻结时限）与继续（按剩余时限运行，暂停段只扣一次）；"
        "超时杀组并收齐管道；日志总量受预算约束且每流至少保留最后 1 KiB。"
    ),
    lifespan=lifespan,
)


@app.get("/", tags=["meta"])
def root() -> dict:
    return {
        "service": "ci-job-finalizer",
        "version": app.version,
        "docs": "/docs",
        "health": "/healthz",
        "endpoints": {
            "create_job": "POST /api/v1/jobs",
            "list_jobs": "GET /api/v1/jobs",
            "get_job": "GET /api/v1/jobs/{job_id}",
            "get_logs": "GET /api/v1/jobs/{job_id}/logs",
            "raw_stream_log": "GET /api/v1/jobs/{job_id}/logs/{stream}/raw",
            "group": "GET /api/v1/jobs/{job_id}/group",
            "pause": "POST /api/v1/jobs/{job_id}/pause",
            "resume": "POST /api/v1/jobs/{job_id}/resume",
            "cancel": "POST /api/v1/jobs/{job_id}/cancel",
        },
        "min_log_budget_bytes": 2 * MIN_TAIL_BYTES,
        "min_stream_tail_bytes": MIN_TAIL_BYTES,
    }


@app.get("/healthz", tags=["meta"])
def healthz() -> dict:
    return {"status": "ok"}


@app.post("/api/v1/jobs", status_code=201, response_model=JobCreated, tags=["jobs"])
def create_job(body: JobCreate) -> JobCreated:
    job = manager.create_job(
        scenario=body.scenario,
        time_limit_seconds=body.time_limit_seconds,
        log_budget_bytes=body.log_budget_bytes,
        label=body.label,
    )
    return JobCreated(
        job_id=job.id,
        state=job.state,
        status_url=f"/api/v1/jobs/{job.id}",
        logs_url=f"/api/v1/jobs/{job.id}/logs",
        group_url=f"/api/v1/jobs/{job.id}/group",
    )


@app.get("/api/v1/jobs", tags=["jobs"])
def list_jobs() -> dict:
    jobs = manager.list_jobs()
    # Newest first (ids are random; sort by creation wall time descending).
    jobs.sort(key=lambda j: j.created_wall, reverse=True)
    return {"count": len(jobs), "jobs": [manager.status_snapshot(j) for j in jobs]}


@app.get("/api/v1/jobs/{job_id}", tags=["jobs"])
def get_job(job_id: str) -> dict:
    job = manager.get(job_id)
    if job is None:
        raise HTTPException(status_code=404, detail=f"job {job_id!r} not found")
    return manager.status_snapshot(job)


@app.get("/api/v1/jobs/{job_id}/group", tags=["jobs"])
def get_job_group(job_id: str) -> dict:
    job = manager.get(job_id)
    if job is None:
        raise HTTPException(status_code=404, detail=f"job {job_id!r} not found")
    return manager.group_snapshot(job)


@app.post("/api/v1/jobs/{job_id}/cancel", tags=["jobs"])
def cancel_job(job_id: str) -> dict:
    job = manager.get(job_id)
    if job is None:
        raise HTTPException(status_code=404, detail=f"job {job_id!r} not found")
    if job.state in TERMINAL_STATES:
        return {"job_id": job_id, "state": job.state, "cancel_requested": False,
                "detail": "job already terminal"}
    requested = manager.request_cancel(job)
    return {"job_id": job_id, "state": job.state, "cancel_requested": requested}


@app.post("/api/v1/jobs/{job_id}/pause", tags=["jobs"])
def pause_job(job_id: str) -> dict:
    """Pause the job's whole process group (SIGSTOP) and freeze the clock once
    the service has confirmed every live group member is stopped.

    Idempotent: repeated/concurrent pause calls while pausing/paused return the
    current pause view with ``duplicate=true`` and never add another segment.
    Returns 409 once cancel/timeout wrap-up has started or the job is terminal.
    """
    job = manager.get(job_id)
    if job is None:
        raise HTTPException(status_code=404, detail=f"job {job_id!r} not found")
    try:
        return manager.request_pause(job)
    except JobControlConflict as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc


@app.post("/api/v1/jobs/{job_id}/resume", tags=["jobs"])
def resume_job(job_id: str) -> dict:
    """Resume a paused group (SIGCONT); the confirmed pause segment is deducted
    from the time limit exactly once and the job continues with the remaining
    budget.  Idempotent no-op when the job is not paused; 409 after stop
    wrap-up/terminal."""
    job = manager.get(job_id)
    if job is None:
        raise HTTPException(status_code=404, detail=f"job {job_id!r} not found")
    try:
        return manager.request_resume(job)
    except JobControlConflict as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc


def _stream_view(job, stream_name: Literal["stdout", "stderr"]) -> StreamLogView:
    stream = job.stdout if stream_name == "stdout" else job.stderr
    keep = _plan_keep(job)[0 if stream_name == "stdout" else 1]
    raw = stream.suffix(keep)
    total = stream.total_bytes
    truncated = keep < total
    return StreamLogView(
        content=raw.decode("utf-8", errors="replace"),
        retained_bytes=len(raw),
        kept_tail_bytes=keep,
        total_bytes=total,
        truncated=truncated,
        guaranteed_tail_bytes=min(MIN_TAIL_BYTES, total),
        drained=stream.drained,
    )


def _plan_keep(job):
    return plan_tails(job.stdout.total_bytes, job.stderr.total_bytes, job.log_budget_bytes)


@app.get("/api/v1/jobs/{job_id}/logs", response_model=JobLogsOut, tags=["logs"])
def get_job_logs(job_id: str) -> JobLogsOut:
    job = manager.get(job_id)
    if job is None:
        raise HTTPException(status_code=404, detail=f"job {job_id!r} not found")

    out_view = _stream_view(job, "stdout")
    err_view = _stream_view(job, "stderr")
    total_retained = out_view.retained_bytes + err_view.retained_bytes

    return JobLogsOut(
        job_id=job.id,
        scenario=job.scenario,
        state=job.state,
        log_budget_bytes=job.log_budget_bytes,
        total_retained_bytes=total_retained,
        budget_remaining_bytes=max(0, job.log_budget_bytes - total_retained),
        policy={
            "budget_bytes": job.log_budget_bytes,
            "min_tail_per_stream_bytes": MIN_TAIL_BYTES,
            "rule": (
                "Each stream keeps the last min(1024, total) bytes as a guaranteed "
                "tail; remaining budget is distributed proportionally to the "
                "older backlog; total retained bytes <= budget."
            ),
            "keep_stdout_bytes": out_view.kept_tail_bytes,
            "keep_stderr_bytes": err_view.kept_tail_bytes,
        },
        stdout=out_view,
        stderr=err_view,
    )


@app.get("/api/v1/jobs/{job_id}/logs/{stream}/raw", tags=["logs"])
def get_raw_stream_log(job_id: str, stream: Literal["stdout", "stderr"]) -> Response:
    """Return the budget-selected retained suffix of one stream as plain text.

    Truncation is surfaced through response headers so curl users can see it.
    """
    job = manager.get(job_id)
    if job is None:
        raise HTTPException(status_code=404, detail=f"job {job_id!r} not found")
    if stream not in ("stdout", "stderr"):
        raise HTTPException(status_code=422, detail="stream must be 'stdout' or 'stderr'")

    view = _stream_view(job, stream)
    return Response(
        content=view.content.encode("utf-8", errors="replace"),
        media_type="text/plain; charset=utf-8",
        headers={
            "X-Job-Id": job.id,
            "X-Log-Stream": stream,
            "X-Log-Total-Bytes": str(view.total_bytes),
            "X-Log-Kept-Bytes": str(view.retained_bytes),
            "X-Log-Truncated": "true" if view.truncated else "false",
            "X-Log-Drained": "true" if view.drained else "false",
            "Cache-Control": "no-store",
        },
    )


@app.exception_handler(404)
async def not_found_handler(request, exc):  # pragma: no cover - trivial
    return JSONResponse(status_code=404, content={"detail": exc.detail if hasattr(exc, "detail") else "not found"})


# ---------------------------------------------------------------------------
# Compatibility aliases without the /api/v1 prefix.  The canonical contract is
# the /api/v1/... set documented in the README and OpenAPI; these aliases let
# simple callers hit /jobs/... directly.
# ---------------------------------------------------------------------------
for _path, _func, _methods, _status in (
    ("/jobs", create_job, ["POST"], 201),
    ("/jobs", list_jobs, ["GET"], 200),
    ("/jobs/{job_id}", get_job, ["GET"], 200),
    ("/jobs/{job_id}/logs", get_job_logs, ["GET"], 200),
    ("/jobs/{job_id}/logs/{stream}/raw", get_raw_stream_log, ["GET"], 200),
    ("/jobs/{job_id}/group", get_job_group, ["GET"], 200),
    ("/jobs/{job_id}/pause", pause_job, ["POST"], 200),
    ("/jobs/{job_id}/resume", resume_job, ["POST"], 200),
    ("/jobs/{job_id}/cancel", cancel_job, ["POST"], 200),
):
    app.add_api_route(
        _path, _func, methods=_methods, status_code=_status, tags=["jobs-alias"]
    )
