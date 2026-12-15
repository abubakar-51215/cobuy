"""
Paper-verified correctness unit test on 10 hand-made baskets (tests/test_tiny.py).

Verifies:
  1. Exact frequent single counts against hand-calculated paper values.
  2. Exact frequent pair counts and Apriori pruning of infrequent items.
  3. Exact confidence and lift values within 1e-12 tolerance.
  4. Partition independence: splitting the 10 baskets across 3 partitions gives
     100% identical results to running on a single combined partition.
"""

import math
from typing import List, Tuple

import numpy as np

from config import FLOAT_TOLERANCE
from src.baseline.sequential import mine_sequential_from_arrays


def _pack_baskets(baskets: List[List[int]]) -> Tuple[np.ndarray, np.ndarray]:
    """Pack a list of baskets into CSR (items, offsets) arrays with sorted distinct items."""
    flat = []
    offsets = [0]
    for b in baskets:
        uniq = sorted(set(b))
        flat.extend(uniq)
        offsets.append(len(flat))
    return np.array(flat, dtype=np.int32), np.array(offsets, dtype=np.int64)


def test_hand_made_10_baskets():
    # 10 hand-made baskets (B0..B9) with min_support = 3 (30%)
    baskets = [
        [1, 2, 3],       # B0
        [1, 2],          # B1
        [1, 2, 4],       # B2
        [1, 3],          # B3
        [2, 3],          # B4
        [1, 2, 3, 4],    # B5
        [2, 4],          # B6
        [1, 4],          # B7
        [3, 5],          # B8
        [5],             # B9
    ]

    # Exact paper-computed ground truth for min_count = 3
    expected_singles = {1: 6, 2: 6, 3: 5, 4: 4}  # product 5 has count 2 -> pruned
    expected_pairs = {
        (1, 2): 4,
        (1, 3): 3,
        (1, 4): 3,
        (2, 3): 3,
        (2, 4): 3,
    }  # pair (3, 4) has count 1 -> not frequent

    expected_rules = {
        (1, 2): (4, 4 / 6, (4 / 6) / (6 / 10)),
        (2, 1): (4, 4 / 6, (4 / 6) / (6 / 10)),
        (1, 3): (3, 3 / 6, (3 / 6) / (5 / 10)),
        (3, 1): (3, 3 / 5, (3 / 5) / (6 / 10)),
        (1, 4): (3, 3 / 6, (3 / 6) / (4 / 10)),
        (4, 1): (3, 3 / 4, (3 / 4) / (6 / 10)),
        (2, 3): (3, 3 / 6, (3 / 6) / (5 / 10)),
        (3, 2): (3, 3 / 5, (3 / 5) / (6 / 10)),
        (2, 4): (3, 3 / 6, (3 / 6) / (4 / 10)),
        (4, 2): (3, 3 / 4, (3 / 4) / (6 / 10)),
    }

    # Test A: single combined partition
    res_single = mine_sequential_from_arrays([_pack_baskets(baskets)], support_ratio=0.30)
    assert res_single["total_baskets"] == 10
    assert res_single["min_support_count"] == 3
    assert res_single["frequent_items"] == expected_singles, f"Singles mismatch: {res_single['frequent_items']}"
    assert res_single["frequent_pairs"] == expected_pairs, f"Pairs mismatch: {res_single['frequent_pairs']}"
    assert len(res_single["rules"]) == len(expected_rules)

    for x, y, cnt, conf, lift in res_single["rules"]:
        exp_cnt, exp_conf, exp_lift = expected_rules[(x, y)]
        assert cnt == exp_cnt, f"Rule ({x}->{y}) count {cnt} != {exp_cnt}"
        assert math.isclose(conf, exp_conf, abs_tol=FLOAT_TOLERANCE), f"Conf mismatch for ({x}->{y})"
        assert math.isclose(lift, exp_lift, abs_tol=FLOAT_TOLERANCE), f"Lift mismatch for ({x}->{y})"

    # Test B: same 10 baskets split across 3 partitions must match identically
    parts_3 = [
        _pack_baskets(baskets[0:4]),
        _pack_baskets(baskets[4:7]),
        _pack_baskets(baskets[7:10]),
    ]
    res_split = mine_sequential_from_arrays(parts_3, support_ratio=0.30)
    assert res_split["frequent_items"] == expected_singles
    assert res_split["frequent_pairs"] == expected_pairs
    assert res_split["rules"] == res_single["rules"]

    # Test C: duplicate items within a basket are deduplicated
    dup_baskets = [[1, 1, 2, 2], [1, 2], [1, 2]]
    res_dup = mine_sequential_from_arrays([_pack_baskets(dup_baskets)], min_support_count=3)
    assert res_dup["frequent_items"] == {1: 3, 2: 3}
    assert res_dup["frequent_pairs"] == {(1, 2): 3}

    print("[PASS] test_tiny.py: All 10-basket paper-verified checks passed (exact singles, pairs, rules, and split parity).")


if __name__ == "__main__":
    test_hand_made_10_baskets()
