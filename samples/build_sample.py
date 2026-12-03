#!/usr/bin/env python3
"""Built-in build sample for the CI job finalizer service.

This is the "build script" the FastAPI service spawns inside a fresh process
group.  It deliberately reproduces the real-world situation the service exists
for: the build script exits while a compiler child is still alive and/or still
holds the output pipes.

Usage:
    python build_sample.py <scenario>

Scenarios:
    build          Ordinary successful build; the parent waits for the worker.
    child-writer   Main script exits first; the child keeps writing logs.
    pipe-closed    Main exits; the child closes the pipe ends and keeps running.
    verbose        Emits ~30 KiB per stream with numbered tail-checkable lines.
    hang           Long-running group; exercises the deadline/timeout path.
    failure        Emits an error and exits with status 3.
    ticker         Periodic progress ticks (~6s); pause/resume demo workload.
"""

from __future__ import annotations

import os
import sys
import time
import subprocess
from pathlib import Path

HERE = Path(__file__).resolve().parent
WORKER = HERE / "worker.py"

#: Length of the repeated padding so each numbered line is exactly 74 bytes.
STDOUT_PAD = "o" * 48
STDERR_PAD = "e" * 48


def stamp() -> str:
    return f"{time.monotonic():8.3f}"


def out(message: str) -> None:
    print(f"[build-script pid={os.getpid()} t={stamp()}] {message}", flush=True)


def err(message: str) -> None:
    print(f"[build-script pid={os.getpid()} t={stamp()}] {message}", file=sys.stderr, flush=True)


def spawn_worker(*worker_args: str) -> subprocess.Popen:
    return subprocess.Popen(
        [sys.executable, str(WORKER), *worker_args],
        cwd=str(HERE),
        # stdout/stderr inherit the job pipes from this script.
        stdin=subprocess.DEVNULL,
        close_fds=True,
    )


def scenario_build() -> int:
    out("=== built-in build: start (scenario=build) ===")
    err("build-script: warning: simulated compiler warning on stderr")
    worker = spawn_worker("quick")
    rc = worker.wait()
    out(f"compiler worker exited rc={rc}")
    if rc != 0:
        err(f"compiler worker failed rc={rc}")
        return rc
    out("=== BUILD OK ===")
    return 0


def scenario_child_writer() -> int:
    out("=== scenario=child-writer: spawning background compiler ===")
    worker = spawn_worker("writer", "--lines", "6", "--interval", "0.4")
    out(
        f"main build script exiting NOW with rc=0; "
        f"child compiler pid={worker.pid} is still running and holds the pipes"
    )
    err("build-script: parent stderr farewell line (parent exits after this)")
    # Returning from main() exits the interpreter and closes the parent's copies
    # of the pipe fds; the child keeps its inherited copies and keeps writing.
    return 0


def scenario_pipe_closed() -> int:
    out("=== scenario=pipe-closed: worker will close the pipe and keep running ===")
    worker = spawn_worker("pipe-closer", "--hold", "3.0")
    out(f"main build script exiting; worker pid={worker.pid} inherited stdout/stderr")
    err("build-script: parent stderr farewell for pipe-closed scenario")
    return 0


def scenario_verbose() -> int:
    out("=== scenario=verbose: emitting large numbered output on both streams ===")
    err("=== scenario=verbose: stderr marker block follows ===")
    # The numbered marker blocks are the LAST output on each stream so that the
    # retained suffix is deterministic and can be compared byte-for-byte against
    # a direct run of the sample.  400 lines * 74 bytes = 29,600 bytes/stream,
    # well above the 2 KiB budget and the 1 KiB guaranteed tail.
    for i in range(400):
        sys.stdout.write(f"STDOUT marker line {i:05d} {STDOUT_PAD}\n")
    sys.stdout.flush()
    for i in range(400):
        sys.stderr.write(f"STDERR marker line {i:05d} {STDERR_PAD}\n")
    sys.stderr.flush()
    return 0


def scenario_hang() -> int:
    out("=== scenario=hang: starting a 30s compiler; build script waits ===")
    worker = spawn_worker("hang", "--seconds", "30")
    out(f"hang worker pid={worker.pid} started; build script waiting on it")
    err("build-script: this build is expected to exceed the caller time limit")
    rc = worker.wait()
    out(f"hang worker finally exited rc={rc}")
    return rc


def scenario_failure() -> int:
    out("=== scenario=failure: running failing build step ===")
    out("build-script: compiling modules ...")
    err("error: simulated compile failure at sample/build_sample.py:42: undefined symbol")
    err("error: build failed (this is expected in the failure demo)")
    out("=== BUILD FAILED (exit 3) ===")
    return 3


def scenario_ticker() -> int:
    out("=== scenario=ticker: pausable build with periodic progress ticks ===")
    worker = spawn_worker("ticker", "--ticks", "24", "--interval", "0.25")
    out(f"ticker worker pid={worker.pid} started; build script waits (pause-safe)")
    err("build-script: ticker scenario ready for pause/resume demos")
    rc = worker.wait()
    out(f"ticker worker exited rc={rc}")
    if rc != 0:
        err(f"ticker worker failed rc={rc}")
        return rc
    out("=== TICKER BUILD OK ===")
    return 0


SCENARIOS = {
    "build": scenario_build,
    "child-writer": scenario_child_writer,
    "pipe-closed": scenario_pipe_closed,
    "verbose": scenario_verbose,
    "hang": scenario_hang,
    "failure": scenario_failure,
    "ticker": scenario_ticker,
}


def main(argv: list[str]) -> int:
    scenario = argv[1] if len(argv) > 1 else "build"
    handler = SCENARIOS.get(scenario)
    if handler is None:
        print(f"unknown scenario {scenario!r}; choose from: {', '.join(SCENARIOS)}", file=sys.stderr)
        return 2
    try:
        return int(handler())
    except KeyboardInterrupt:
        err("build sample interrupted")
        return 130


if __name__ == "__main__":
    raise SystemExit(main(sys.argv))
