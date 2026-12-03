"""Linux process-group inspection and signalling via ``/proc``.

The job supervisor spawns the built-in sample in a fresh session/process group
(``start_new_session=True``), so the group id equals the leader pid.  Descendant
build/compile processes stay in that group unless they deliberately call
``setsid``.  We cannot rely solely on ``killpg(pgid, 0)`` because zombies still
answer to it and because we want per-process state (running vs zombie) for the
"group has no live processes" end condition.
"""

from __future__ import annotations

import os
import signal
from typing import Dict, List, Optional


def list_group_members(pgid: int) -> List[Dict[str, object]]:
    """Return best-effort snapshots of every process whose ``pgrp == pgid``.

    Zombies are reported with ``state == "Z"``; callers filter them out when
    counting *live* processes.  Processes that vanish while ``/proc`` is being
    scanned are skipped.
    """
    members: List[Dict[str, object]] = []
    if pgid is None or pgid <= 0:
        return members

    try:
        entries = os.listdir("/proc")
    except FileNotFoundError:
        return members

    for name in entries:
        if not name.isdigit():
            continue
        pid = int(name)
        stat_path = f"/proc/{pid}/stat"
        try:
            with open(stat_path, "rb") as fh:
                stat = fh.read()
        except (FileNotFoundError, ProcessLookupError, PermissionError):
            continue
        except OSError:
            continue

        # /proc/<pid>/stat: pid (comm) state ppid pgrp ...
        # ``comm`` may contain spaces/parentheses, so split after the last ')'.
        try:
            close = stat.rfind(b")")
            if close < 0:
                continue
            fields = stat[close + 2:].split()
            state = fields[0].decode("ascii", "replace")
            ppid = int(fields[1])
            pgrp = int(fields[2])
        except (IndexError, ValueError):
            continue

        if pgrp != pgid:
            continue

        cmdline = ""
        try:
            with open(f"/proc/{pid}/cmdline", "rb") as fh:
                raw_cmd = fh.read()
            cmdline = raw_cmd.replace(b"\x00", b" ").decode("utf-8", "replace").strip()
        except (FileNotFoundError, ProcessLookupError, PermissionError, OSError):
            cmdline = ""

        members.append(
            {
                "pid": pid,
                "ppid": ppid,
                "pgrp": pgrp,
                "state": state,
                "zombie": state == "Z",
                "cmdline": cmdline[:512],
            }
        )

    members.sort(key=lambda m: int(m["pid"]))
    return members


def live_pids(pgid: int) -> List[int]:
    """Pids in the group that are not zombies."""
    return [int(m["pid"]) for m in list_group_members(pgid) if not m["zombie"]]


def group_exists(pgid: int) -> bool:
    return bool(list_group_members(pgid))


def kill_group(pgid: int, sig: int = signal.SIGTERM) -> bool:
    """Send ``sig`` to every process in ``pgid``.

    Returns ``True`` if the signal was delivered (or the group existed),
    ``False`` if the process group is already gone (ESRCH).
    """
    if not pgid or pgid <= 0:
        return False
    try:
        os.killpg(pgid, sig)
        return True
    except ProcessLookupError:
        return False
    except PermissionError:
        # The group exists but we may not signal it; report via the scan.
        return True


def signal_name(sig: int) -> str:
    try:
        return signal.Signals(sig).name
    except ValueError:
        return f"signal-{sig}"
