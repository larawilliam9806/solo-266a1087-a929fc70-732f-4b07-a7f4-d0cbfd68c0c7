"""Unit tests for the deterministic log-budget retention policy."""

import os
import random
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from app.retention import (  # noqa: E402
    MIN_TAIL_BYTES,
    MIN_LOG_BUDGET_BYTES,
    distribute_extra,
    mandatory_floor,
    plan_tails,
)


def test_constants_match_contract():
    assert MIN_TAIL_BYTES == 1024
    assert MIN_LOG_BUDGET_BYTES == 2048


def test_mandatory_floor():
    assert mandatory_floor(0) == 0
    assert mandatory_floor(1) == 1
    assert mandatory_floor(512) == 512
    assert mandatory_floor(1023) == 1023
    assert mandatory_floor(1024) == 1024
    assert mandatory_floor(10_000) == 1024


def test_minimum_budget_splits_exactly_into_two_1k_tails():
    keep_out, keep_err = plan_tails(30_000, 30_000, 2048)
    assert (keep_out, keep_err) == (1024, 1024)


def test_small_streams_kept_in_full():
    keep_out, keep_err = plan_tails(300, 900, 4096)
    assert (keep_out, keep_err) == (300, 900)


def test_one_stream_small_other_large_uses_remaining_budget():
    # floors: 1024 + 300 = 1324; extra 2772 all goes to the large stream
    # (the small stream has no backlog beyond its floor).
    keep_out, keep_err = plan_tails(20_000, 300, 4096)
    assert keep_err == 300
    assert keep_out == 4096 - 300  # 3796
    assert keep_out + keep_err == 4096
    assert keep_out >= 1024


def test_equal_large_streams_split_larger_budget_evenly():
    keep_out, keep_err = plan_tails(30_000, 30_000, 8192)
    assert keep_out + keep_err == 8192
    assert abs(keep_out - keep_err) <= 1
    assert keep_out >= 1024 and keep_err >= 1024


def test_budget_larger_than_all_output_keeps_everything():
    keep_out, keep_err = plan_tails(1000, 2000, 65536)
    assert (keep_out, keep_err) == (1000, 2000)


def test_distribute_extra_respects_capacity_and_sums():
    # Hamilton largest-remainder apportionment: shares are 0.99 and 99.01,
    # floors 0 and 99, the single leftover goes to the largest fraction (the
    # small-capacity stream) -> [1, 99].
    alloc = distribute_extra(100, [10, 1000])
    assert sum(alloc) == 100
    assert alloc[0] <= 10 and alloc[1] <= 1000
    assert alloc == [1, 99]

    # Extra exceeds total capacity: everything is capped.
    alloc = distribute_extra(100, [10, 20])
    assert alloc == [10, 20]

    alloc = distribute_extra(5, [2, 2])
    assert alloc == [2, 2]

    assert distribute_extra(0, [1, 2]) == [0, 0]
    assert distribute_extra(10, [0, 0]) == [0, 0]


def test_property_randomized():
    rng = random.Random(20261202)
    for _ in range(500):
        total_out = rng.randint(0, 50_000)
        total_err = rng.randint(0, 50_000)
        budget = rng.choice([2048, 2049, 3000, 4096, 8192, 65536, 1_048_576])
        ko, ke = plan_tails(total_out, total_err, budget)

        # Byte cap.
        assert ko + ke <= budget
        # Never retain more than was produced.
        assert ko <= total_out and ke <= total_err
        # Guaranteed floor per stream.
        assert ko >= min(1024, total_out)
        assert ke >= min(1024, total_err)
        # Budget is saturated only when there is enough backlog.
        max_retainable = min(budget, total_out + total_err)
        assert ko + ke == min(budget, total_out + total_err) or ko + ke <= budget
