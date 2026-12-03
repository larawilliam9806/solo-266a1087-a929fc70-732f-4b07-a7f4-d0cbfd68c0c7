#!/usr/bin/env python3
"""Simulated compiler/build worker spawned by ``build_sample.py``.

Modes (argv):
    quick                 : print a couple of lines and exit 0 quickly.
    writer --lines N --interval S
                          : keep writing timestamped lines to stdout/stderr
                            after its parent (the build script) has exited.
    pipe-closer --hold S  : print one line per stream, then close the inherited
                            stdout/stderr pipe write ends (redirect them to
                            /dev/null) and keep running (sleep) before exiting.
    hang --seconds S      : sleep (used by the timeout scenario).

The worker intentionally does NOT change its process group, so it stays in the
job group created by the service.
"""

from __future__ import annotations

import argparse
import os
import sys
import time


def monotonic() -> float:
    return time.monotonic()


def emit(stream, message: str) -> None:
    print(f"[child pid={os.getpid()} t={monotonic():7.3f}] {message}", file=stream, flush=True)


def mode_quick() -> int:
    emit(sys.stdout, "compiler worker: compiling src/main.c ...")
    emit(sys.stderr, "compiler worker: note: simulated optimization enabled")
    time.sleep(0.2)
    emit(sys.stdout, "compiler worker: link OK")
    return 0


def mode_writer(lines: int, interval: float) -> int:
    emit(sys.stdout, f"background compiler started (pid={os.getpid()}); parent may already be gone")
    for i in range(1, lines + 1):
        emit(sys.stdout, f"writer line {i:02d}/{lines} to stdout (still compiling)")
        if i % 2 == 0:
            emit(sys.stderr, f"writer line {i:02d}/{lines} to stderr (progress warning)")
        time.sleep(interval)
    emit(sys.stdout, "background compiler finished; all output flushed")
    return 0


def mode_pipe_closer(hold: float) -> int:
    emit(sys.stdout, "pipe-closer: writing final line BEFORE closing stdout pipe")
    emit(sys.stderr, "pipe-closer: writing final line BEFORE closing stderr pipe")
    sys.stdout.flush()
    sys.stderr.flush()

    # Close the inherited pipe write ends for fd 1/2 by redirecting them to
    # /dev/null (dup2 closes the old pipe fds).  The service readers then see
    # EOF even though this process keeps running.
    devnull = os.open(os.devnull, os.O_WRONLY)
    try:
        os.dup2(devnull, 1)
        os.dup2(devnull, 2)
    finally:
        os.close(devnull)

    # From here on stdout/stderr no longer reference the job pipes.
    time.sleep(hold)
    # Exit without writing to the (now detached) streams.
    return 0


def mode_hang(seconds: float) -> int:
    emit(sys.stdout, f"hang worker pid={os.getpid()} sleeping {seconds:.0f}s (will exceed any short limit)")
    sys.stdout.flush()
    time.sleep(seconds)
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description="Built-in CI sample worker")
    sub = parser.add_subparsers(dest="mode", required=True)

    sub.add_parser("quick")

    p_writer = sub.add_parser("writer")
    p_writer.add_argument("--lines", type=int, default=6)
    p_writer.add_argument("--interval", type=float, default=0.4)

    p_close = sub.add_parser("pipe-closer")
    p_close.add_argument("--hold", type=float, default=3.0)

    p_hang = sub.add_parser("hang")
    p_hang.add_argument("--seconds", type=float, default=30.0)

    args = parser.parse_args()

    if args.mode == "quick":
        return mode_quick()
    if args.mode == "writer":
        return mode_writer(args.lines, args.interval)
    if args.mode == "pipe-closer":
        return mode_pipe_closer(args.hold)
    if args.mode == "hang":
        return mode_hang(args.seconds)
    parser.error(f"unknown mode {args.mode!r}")
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
