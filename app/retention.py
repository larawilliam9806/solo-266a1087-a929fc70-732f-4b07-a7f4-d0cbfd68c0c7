"""Log budget retention policy.

The CI finalizer keeps at most ``log_budget_bytes`` bytes of log per job and
guarantees that each stream (stdout/stderr) keeps at least the last 1 KiB of
its own output.  When a stream produced fewer than 1 KiB it is kept in full.

The policy is deliberately deterministic and pure so it can be unit tested
and shared by the API layer and the rolling collectors.
"""

from __future__ import annotations

from typing import List, Tuple

#: Every stream is guaranteed to retain at least its last 1024 bytes.
MIN_TAIL_BYTES = 1024

#: Callers must request a budget large enough for both guaranteed tails.
MIN_LOG_BUDGET_BYTES = 2 * MIN_TAIL_BYTES  # 2048


def mandatory_floor(total_bytes: int) -> int:
    """Bytes that must be retained for one stream: ``min(1024, seen)``."""
    if total_bytes <= 0:
        return 0
    return min(MIN_TAIL_BYTES, total_bytes)


def distribute_extra(extra: int, capacities: List[int]) -> List[int]:
    """Distribute ``extra`` bytes among streams without exceeding capacities.

    Allocation is proportional to the available capacity, with integer floors
    and the remaining bytes handed out by largest fractional remainder (and
    then round-robin while capacity remains).  Deterministic and O(n) for the
    two-stream case used here.
    """
    n = len(capacities)
    alloc = [0] * n
    if extra <= 0:
        return alloc
    total_capacity = sum(capacities)
    if total_capacity <= 0:
        return alloc

    raw = [extra * cap / total_capacity for cap in capacities]
    for i in range(n):
        alloc[i] = min(capacities[i], int(raw[i]))
    remaining = extra - sum(alloc)

    order = sorted(range(n), key=lambda i: raw[i] - int(raw[i]), reverse=True)
    while remaining > 0:
        progressed = False
        for i in order:
            if remaining <= 0:
                break
            if alloc[i] < capacities[i]:
                alloc[i] += 1
                remaining -= 1
                progressed = True
        if not progressed:
            break
    return alloc


def plan_tails(
    total_stdout: int,
    total_stderr: int,
    budget_bytes: int,
) -> Tuple[int, int]:
    """Return ``(keep_stdout, keep_stderr)`` suffix lengths.

    Guarantees (for the API-validated ``budget >= 2048``):

    * ``keep_i >= min(1024, total_i)`` -- last 1 KiB per stream, or all of it;
    * ``keep_i <= total_i``;
    * ``keep_stdout + keep_stderr <= budget_bytes``.

    For budgets smaller than 2048 (rejected by the API) the function degrades
    gracefully to a proportional split of the budget.
    """
    totals = (max(0, total_stdout), max(0, total_stderr))
    budget = max(0, budget_bytes)

    floors = [mandatory_floor(t) for t in totals]
    if sum(floors) > budget:
        # Invalid-by-contract tiny budget (API rejects budget < 2048): the two
        # guaranteed 1 KiB tails cannot both fit, so split the available budget
        # by total size instead of violating the byte cap.  Equality is the
        # normal minimum-budget case and is handled by the path below.
        keep = distribute_extra(budget, list(totals))
        return keep[0], keep[1]

    extra = budget - sum(floors)
    capacities = [totals[i] - floors[i] for i in range(2)]
    added = distribute_extra(extra, capacities)
    return floors[0] + added[0], floors[1] + added[1]
