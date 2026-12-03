"""Integration tests for the FastAPI service against the real sample process.

Uses FastAPI's TestClient (in-process ASGI) while the JobManager supervisor
threads spawn the built-in sample exactly like the real uvicorn deployment.
"""

import os
import sys
import time

import pytest
from fastapi.testclient import TestClient

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from app.main import app  # noqa: E402

TERMINAL = {"succeeded", "failed", "timeout", "cancelled", "error"}


@pytest.fixture(scope="module")
def client():
    with TestClient(app) as c:
        yield c


def wait_for(client: TestClient, job_id: str, timeout: float = 40.0, poll=None):
    deadline = time.monotonic() + timeout
    snap = client.get(f"/api/v1/jobs/{job_id}").json()
    while snap["state"] not in TERMINAL:
        if time.monotonic() > deadline:
            raise AssertionError(f"job {job_id} stuck at {snap['state']}")
        time.sleep(0.1)
        snap = client.get(f"/api/v1/jobs/{job_id}").json()
        if poll:
            poll(snap)
    return snap


def create(client: TestClient, **payload):
    resp = client.post("/api/v1/jobs", json=payload)
    assert resp.status_code == 201, resp.text
    return resp.json()["job_id"]


def test_health_and_root(client):
    assert client.get("/healthz").json() == {"status": "ok"}
    root = client.get("/").json()
    assert root["service"] == "ci-job-finalizer"
    assert root["min_log_budget_bytes"] == 2048


def test_alias_routes_without_api_prefix(client):
    resp = client.post("/jobs", json={
        "scenario": "build", "time_limit_seconds": 10, "log_budget_bytes": 2048})
    assert resp.status_code == 201, resp.text
    jid = resp.json()["job_id"]
    assert client.get("/jobs").status_code == 200
    assert client.get(f"/jobs/{jid}").status_code == 200
    assert client.get(f"/jobs/{jid}/logs").status_code == 200
    raw = client.get(f"/jobs/{jid}/logs/stdout/raw")
    assert raw.status_code == 200
    final = wait_for(client, jid)
    assert final["state"] == "succeeded"


def test_validation(client):
    assert client.post("/api/v1/jobs", json={
        "scenario": "build", "time_limit_seconds": 5, "log_budget_bytes": 1024}).status_code == 422
    assert client.post("/api/v1/jobs", json={
        "scenario": "build", "time_limit_seconds": 0, "log_budget_bytes": 2048}).status_code == 422
    assert client.post("/api/v1/jobs", json={
        "scenario": "build", "time_limit_seconds": -1, "log_budget_bytes": 2048}).status_code == 422
    assert client.post("/api/v1/jobs", json={
        "scenario": "bogus", "time_limit_seconds": 5, "log_budget_bytes": 2048}).status_code == 422
    assert client.get("/api/v1/jobs/nope").status_code == 404
    assert client.get("/api/v1/jobs/nope/logs").status_code == 404
    assert client.get("/api/v1/jobs/nope/group").status_code == 404


def test_normal_build(client):
    jid = create(client, scenario="build", time_limit_seconds=15, log_budget_bytes=4096)
    final = wait_for(client, jid)
    assert final["state"] == "succeeded"
    assert final["exit_code"] == 0
    assert final["group_live_count"] == 0

    logs = client.get(f"/api/v1/jobs/{jid}/logs").json()
    assert logs["total_retained_bytes"] <= 4096
    assert "BUILD OK" in logs["stdout"]["content"]
    assert "simulated compiler warning" in logs["stderr"]["content"]
    assert logs["stdout"]["truncated"] is False
    assert logs["stderr"]["truncated"] is False

    raw = client.get(f"/api/v1/jobs/{jid}/logs/stdout/raw")
    assert raw.status_code == 200
    assert raw.headers["x-log-truncated"] == "false"
    assert b"BUILD OK" in raw.content


def test_child_writer_parent_exits_first(client):
    jid = create(client, scenario="child-writer", time_limit_seconds=20, log_budget_bytes=4096)
    observations = []

    def poll(snap):
        if (snap["state"] == "running" and snap.get("leader_exit_code") == 0
                and snap["group_live_count"] >= 1):
            observations.append(snap)

    final = wait_for(client, jid, poll=poll)
    assert final["state"] == "succeeded"
    assert len(observations) >= 3
    assert final["duration_seconds"] >= 1.8

    logs = client.get(f"/api/v1/jobs/{jid}/logs").json()
    text = logs["stdout"]["content"]
    assert text.find("main build script exiting NOW") < text.find("writer line 06/6")
    assert "background compiler finished" in text
    assert "writer line 02/6" in logs["stderr"]["content"]


def test_pipe_closed_wait_for_group(client):
    jid = create(client, scenario="pipe-closed", time_limit_seconds=20, log_budget_bytes=4096)
    drained_running = []

    def poll(snap):
        if (snap["state"] == "running" and snap["stdout_drained"]
                and snap["stderr_drained"] and snap["group_live_count"] >= 1):
            drained_running.append(snap)

    final = wait_for(client, jid, poll=poll)
    assert final["state"] == "succeeded"
    assert len(drained_running) >= 1
    assert final["duration_seconds"] >= 2.5

    group = client.get(f"/api/v1/jobs/{jid}/group").json()
    assert group["live_count"] == 0

    logs = client.get(f"/api/v1/jobs/{jid}/logs").json()
    assert "BEFORE closing stdout pipe" in logs["stdout"]["content"]
    assert "BEFORE closing stderr pipe" in logs["stderr"]["content"]


def test_verbose_truncation_2k(client):
    jid = create(client, scenario="verbose", time_limit_seconds=15, log_budget_bytes=2048)
    final = wait_for(client, jid)
    assert final["state"] == "succeeded"

    logs = client.get(f"/api/v1/jobs/{jid}/logs").json()
    assert logs["total_retained_bytes"] == 2048
    assert logs["stdout"]["retained_bytes"] == 1024
    assert logs["stderr"]["retained_bytes"] == 1024
    assert logs["stdout"]["truncated"] is True
    assert logs["stderr"]["truncated"] is True
    assert logs["stdout"]["content"].endswith(f"STDOUT marker line 00399 {'o' * 48}\n")
    assert logs["stderr"]["content"].endswith(f"STDERR marker line 00399 {'e' * 48}\n")

    raw = client.get(f"/api/v1/jobs/{jid}/logs/stderr/raw")
    assert len(raw.content) == 1024
    assert raw.headers["x-log-truncated"] == "true"


def test_verbose_budget_8k_allocation(client):
    jid = create(client, scenario="verbose", time_limit_seconds=15, log_budget_bytes=8192)
    wait_for(client, jid)
    logs = client.get(f"/api/v1/jobs/{jid}/logs").json()
    ko = logs["stdout"]["kept_tail_bytes"]
    ke = logs["stderr"]["kept_tail_bytes"]
    assert ko + ke == 8192
    assert ko >= 1024 and ke >= 1024
    assert logs["stdout"]["truncated"] and logs["stderr"]["truncated"]


def test_timeout_kills_group_and_collects(client):
    jid = create(client, scenario="hang", time_limit_seconds=2, log_budget_bytes=2048)
    t0 = time.monotonic()
    final = wait_for(client, jid, timeout=30)
    elapsed = time.monotonic() - t0
    assert final["state"] == "timeout"
    assert final["timed_out"] is True
    assert 1.5 <= final["duration_seconds"] <= 10
    assert elapsed < 15
    assert final["exit_code"] in (-15, -9)

    group = client.get(f"/api/v1/jobs/{jid}/group").json()
    assert group["live_count"] == 0

    logs = client.get(f"/api/v1/jobs/{jid}/logs").json()
    assert logs["state"] == "timeout"
    assert "hang worker" in logs["stdout"]["content"]
    assert logs["total_retained_bytes"] <= 2048


def test_failure_exit_code(client):
    jid = create(client, scenario="failure", time_limit_seconds=10, log_budget_bytes=2048)
    final = wait_for(client, jid)
    assert final["state"] == "failed"
    assert final["exit_code"] == 3
    logs = client.get(f"/api/v1/jobs/{jid}/logs").json()
    assert "simulated compile failure" in logs["stderr"]["content"]


def test_cancel_active_job(client):
    jid = create(client, scenario="hang", time_limit_seconds=60, log_budget_bytes=2048)
    # Let the hang worker start.
    time.sleep(1.0)
    resp = client.post(f"/api/v1/jobs/{jid}/cancel")
    assert resp.status_code == 200
    final = wait_for(client, jid, timeout=20)
    assert final["state"] == "cancelled"
    assert final["cancelled"] is True
    group = client.get(f"/api/v1/jobs/{jid}/group").json()
    assert group["live_count"] == 0
