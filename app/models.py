"""Pydantic request/response schemas for the CI job service."""

from __future__ import annotations

from typing import Literal, Optional

from pydantic import BaseModel, Field

from .retention import MIN_LOG_BUDGET_BYTES

#: Built-in build sample scenarios (see samples/build_sample.py).
Scenario = Literal[
    "build",          # ordinary successful build with a compiler child
    "child-writer",   # main script exits first; child keeps writing logs
    "pipe-closed",    # child closes the pipe write ends and keeps running
    "verbose",        # emits >> 2 KiB per stream for truncation checks
    "hang",           # long-running group for timeout checks
    "failure",        # build step fails with exit code 3
    "ticker",         # periodic progress ticks; designed for pause/resume demos
]


class JobCreate(BaseModel):
    scenario: Scenario = Field(
        default="build",
        description="Built-in sample scenario to execute inside the job group.",
    )
    time_limit_seconds: float = Field(
        ...,
        gt=0,
        le=600,
        description="Run time limit in seconds. At the deadline a live group is "
        "signalled and the job is recorded as timeout.",
    )
    log_budget_bytes: int = Field(
        ...,
        ge=MIN_LOG_BUDGET_BYTES,
        le=1_048_576,
        description="Maximum total retained log bytes (>= 2048). Each stream keeps "
        "at least its last 1024 bytes.",
    )
    label: Optional[str] = Field(default=None, max_length=120, description="Optional caller label.")


class JobCreated(BaseModel):
    job_id: str
    state: str
    status_url: str
    logs_url: str
    group_url: str


class StreamLogView(BaseModel):
    content: str = Field(description="Retained suffix decoded as UTF-8 (lossy).")
    retained_bytes: int = Field(description="Bytes actually returned for this stream.")
    kept_tail_bytes: int = Field(description="Suffix length selected by the budget policy.")
    total_bytes: int = Field(description="Total bytes ever observed on this stream.")
    truncated: bool = Field(description="True when an older prefix was dropped.")
    guaranteed_tail_bytes: int = Field(description="The mandatory last-1 KiB floor.")
    drained: bool = Field(description="Whether the pipe reached EOF.")


class JobLogsOut(BaseModel):
    job_id: str
    scenario: str
    state: str
    log_budget_bytes: int
    total_retained_bytes: int
    budget_remaining_bytes: int
    policy: dict
    stdout: StreamLogView
    stderr: StreamLogView
