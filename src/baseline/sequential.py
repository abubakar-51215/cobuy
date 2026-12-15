"""
Exact single-threaded sequential Apriori baseline (k = 2) for CoBuy.

Reads pre-built binary partition files (part_00.npz .. part_23.npz) so timing
is directly comparable against multi-threaded and distributed runs.
Computes exact frequent single items, exact frequent pairs, Apriori pruning
metrics, association rules (A -> B with support, confidence, lift), stage
timings, and optional cProfile hotspot breakdown.
"""

import argparse
import cProfile
import io
import json
import math
import pstats
import time
from collections import Counter
from itertools import combinations
from pathlib import Path
from typing import Dict, List, Tuple

import numpy as np

from config import (
    DEFAULT_BASKET_CAP,
    DEFAULT_SUPPORT_RATIO,
    PARTITIONS_DIR,
    RESULTS_DIR,
)
from src.common.env_check import detect_hardware
from src.common.io import (
    build_rules,
    list_partition_paths,
    load_partition,
    write_frequent_items_csv,
    write_frequent_pairs_csv,
    write_rules_csv,
)


def mine_sequential_from_arrays(
    partitions: List[Tuple[np.ndarray, np.ndarray]],
    support_ratio: float = DEFAULT_SUPPORT_RATIO,
    min_support_count: int = 0,
) -> Dict:
    """
    Core single-threaded Apriori (k = 2) engine operating on in-memory
    (items, offsets) partition arrays.

    Returns a dictionary containing frequent_items, frequent_pairs, rules,
    pruning statistics, and per-stage wall-clock timings.
    """
    timings: Dict[str, float] = {}

    total_baskets = sum(max(0, len(offsets) - 1) for _, offsets in partitions)
    if min_support_count > 0:
        min_count = int(min_support_count)
    else:
        min_count = max(2, int(math.ceil(support_ratio * total_baskets)))

    # Stage 1: Count single products across all baskets (items in each basket are distinct)
    t0 = time.perf_counter()
    single_counts: Counter = Counter()
    for items, _ in partitions:
        if len(items) == 0:
            continue
        uniq_ids, counts = np.unique(items, return_counts=True)
        for pid, cnt in zip(uniq_ids.tolist(), counts.tolist()):
            single_counts[pid] += cnt

    unique_products = len(single_counts)
    frequent_items = {pid: cnt for pid, cnt in single_counts.items() if cnt >= min_count}
    timings["count_singles"] = time.perf_counter() - t0

    # Stage 2: Count pairs among frequent items only (Apriori pruning)
    t0 = time.perf_counter()
    freq_list = sorted(frequent_items.keys())
    m = len(freq_list)
    id_to_idx = {pid: idx for idx, pid in enumerate(freq_list)}
    tri_size = m * (m - 1) // 2

    # Use compact triangular int32 array when it fits cleanly in memory; else dict
    use_triangular = tri_size > 0 and tri_size <= 50_000_000
    pair_checks = 0
    frequent_pairs: Dict[Tuple[int, int], int] = {}

    if m >= 2:
        if use_triangular:
            tri = np.zeros(tri_size, dtype=np.int32)
            # Row base offset for index i in strict upper triangle: i*(2*m - i - 1)//2 - (i + 1)
            row_bases = [i * (2 * m - i - 1) // 2 - (i + 1) for i in range(m)]
            for items, offsets in partitions:
                items_list = items.tolist()
                offsets_list = offsets.tolist()
                n_b = len(offsets_list) - 1
                for b_idx in range(n_b):
                    start = offsets_list[b_idx]
                    end = offsets_list[b_idx + 1]
                    if end - start < 2:
                        continue
                    f_idxs = []
                    for pos in range(start, end):
                        mapped = id_to_idx.get(items_list[pos])
                        if mapped is not None:
                            f_idxs.append(mapped)
                    k = len(f_idxs)
                    if k < 2:
                        continue
                    pair_checks += k * (k - 1) // 2
                    for a_pos in range(k - 1):
                        ia = f_idxs[a_pos]
                        base = row_bases[ia]
                        for b_pos in range(a_pos + 1, k):
                            tri[base + f_idxs[b_pos]] += 1

            nz_indices = np.nonzero(tri >= min_count)[0]
            if len(nz_indices) > 0:
                # Decode triangular index back to (i, j)
                row_starts = np.array([i * (2 * m - i - 1) // 2 for i in range(m)], dtype=np.int64)
                for flat_idx in nz_indices.tolist():
                    i = int(np.searchsorted(row_starts, flat_idx, side="right") - 1)
                    j = i + 1 + (flat_idx - int(row_starts[i]))
                    frequent_pairs[(freq_list[i], freq_list[j])] = int(tri[flat_idx])
        else:
            pair_counts: Counter = Counter()
            freq_set = set(freq_list)
            for items, offsets in partitions:
                items_list = items.tolist()
                offsets_list = offsets.tolist()
                for b_idx in range(len(offsets_list) - 1):
                    start = offsets_list[b_idx]
                    end = offsets_list[b_idx + 1]
                    if end - start < 2:
                        continue
                    f_items = [items_list[pos] for pos in range(start, end) if items_list[pos] in freq_set]
                    k = len(f_items)
                    if k >= 2:
                        pair_checks += k * (k - 1) // 2
                        pair_counts.update(combinations(f_items, 2))
            frequent_pairs = {pair: cnt for pair, cnt in pair_counts.items() if cnt >= min_count}

    timings["count_pairs"] = time.perf_counter() - t0

    # Stage 3: Build exact association rules
    t0 = time.perf_counter()
    rules = build_rules(frequent_items, frequent_pairs, total_baskets)
    timings["make_rules"] = time.perf_counter() - t0

    unpruned_pairs = unique_products * (unique_products - 1) // 2
    pruned_pairs = m * (m - 1) // 2
    reduction_pct = (1.0 - pruned_pairs / unpruned_pairs) * 100.0 if unpruned_pairs > 0 else 0.0

    return {
        "total_baskets": total_baskets,
        "min_support_count": min_count,
        "support_ratio": support_ratio,
        "unique_products": unique_products,
        "frequent_items_count": m,
        "frequent_pairs_count": len(frequent_pairs),
        "rules_count": len(rules),
        "pair_checks": pair_checks,
        "pruning": {
            "unpruned_pair_space": unpruned_pairs,
            "pruned_pair_space": pruned_pairs,
            "pair_space_reduction_pct": round(reduction_pct, 4),
        },
        "frequent_items": frequent_items,
        "frequent_pairs": frequent_pairs,
        "rules": rules,
        "timings": timings,
    }


def run_sequential(
    partitions_dir: Path,
    out_dir: Path,
    support_ratio: float = DEFAULT_SUPPORT_RATIO,
    min_support_count: int = 0,
    num_partitions: int = 0,
    basket_cap: int = DEFAULT_BASKET_CAP,
) -> Dict:
    t_all = time.perf_counter()

    # Load binary partitions
    t0 = time.perf_counter()
    paths = list_partition_paths(partitions_dir, limit=num_partitions)
    if not paths:
        raise FileNotFoundError(f"No part_*.npz files found in {partitions_dir}")
    partitions = [load_partition(p, basket_cap=basket_cap) for p in paths]
    t_load = time.perf_counter() - t0

    res = mine_sequential_from_arrays(
        partitions=partitions,
        support_ratio=support_ratio,
        min_support_count=min_support_count,
    )

    # Write canonical output files
    t0 = time.perf_counter()
    out_dir.mkdir(parents=True, exist_ok=True)
    write_frequent_items_csv(out_dir / "frequent_items.csv", res["frequent_items"])
    write_frequent_pairs_csv(out_dir / "frequent_pairs.csv", res["frequent_pairs"])
    write_rules_csv(out_dir / "rules.csv", res["rules"])
    t_write = time.perf_counter() - t0

    t_total = time.perf_counter() - t_all
    timings = {
        "load_partitions": round(t_load, 4),
        "count_singles": round(res["timings"]["count_singles"], 4),
        "count_pairs": round(res["timings"]["count_pairs"], 4),
        "make_rules": round(res["timings"]["make_rules"], 4),
        "write_output": round(t_write, 4),
        "total": round(t_total, 4),
    }

    serial_part = timings["make_rules"] + timings["write_output"]
    f_measured = serial_part / timings["total"] if timings["total"] > 0 else 0.0

    summary = {
        "mode": "sequential_python",
        "partitions_used": len(paths),
        "basket_cap": basket_cap,
        "total_baskets": res["total_baskets"],
        "support_ratio": support_ratio,
        "min_support_count": res["min_support_count"],
        "unique_products": res["unique_products"],
        "frequent_items_count": res["frequent_items_count"],
        "frequent_pairs_count": res["frequent_pairs_count"],
        "rules_count": res["rules_count"],
        "pair_checks": res["pair_checks"],
        "pruning": res["pruning"],
        "timings_sec": timings,
        "serial_fraction_measured": round(f_measured, 6),
        "hardware": detect_hardware(),
    }

    (out_dir / "run_log.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
    return summary


def main():
    ap = argparse.ArgumentParser(description="CoBuy exact single-threaded sequential baseline")
    ap.add_argument("--partitions-dir", default=str(PARTITIONS_DIR), help="Directory with part_*.npz")
    ap.add_argument("--out", default=str(RESULTS_DIR / "baseline_full"), help="Output directory")
    ap.add_argument("--support", type=float, default=DEFAULT_SUPPORT_RATIO, help="Relative support (default: 0.0001)")
    ap.add_argument("--min-count", type=int, default=0, help="Explicit integer support threshold (overrides --support)")
    ap.add_argument("--num-partitions", type=int, default=0, help="Limit number of partitions (0 = all 24)")
    ap.add_argument("--basket-cap", type=int, default=DEFAULT_BASKET_CAP, help="Optional max items per basket (0 = none)")
    ap.add_argument("--profile", action="store_true", help="Run with Python cProfile and save top 15 hotspots")
    args = ap.parse_args()

    prof = None
    if args.profile:
        prof = cProfile.Profile()
        prof.enable()

    summary = run_sequential(
        partitions_dir=Path(args.partitions_dir),
        out_dir=Path(args.out),
        support_ratio=args.support,
        min_support_count=args.min_count,
        num_partitions=args.num_partitions,
        basket_cap=args.basket_cap,
    )

    if prof is not None:
        prof.disable()
        buf = io.StringIO()
        pstats.Stats(prof, stream=buf).sort_stats("cumulative").print_stats(15)
        profile_text = buf.getvalue()
        (Path(args.out) / "cprofile_top15.txt").write_text(profile_text, encoding="utf-8")
    else:
        profile_text = ""

    t = summary["timings_sec"]
    pr = summary["pruning"]
    print("=== COBUY SEQUENTIAL BASELINE COMPLETE ===")
    print(f"Partitions used      : {summary['partitions_used']}")
    print(f"Total baskets        : {summary['total_baskets']:,}")
    print(f"Min support count    : {summary['min_support_count']:,} ({summary['support_ratio'] * 100:.3f}%)")
    print(f"Unique products (U)  : {summary['unique_products']:,}")
    print(f"Frequent items (m)   : {summary['frequent_items_count']:,}")
    print(f"Frequent pairs       : {summary['frequent_pairs_count']:,}")
    print(f"Rules generated      : {summary['rules_count']:,}")
    print(f"Pair checks done     : {summary['pair_checks']:,}")
    print(
        f"Apriori pruning      : {pr['unpruned_pair_space']:,} -> {pr['pruned_pair_space']:,} "
        f"({pr['pair_space_reduction_pct']:.4f}% eliminated)"
    )
    print("\n--- Stage Timings (seconds) ---")
    for k in ("load_partitions", "count_singles", "count_pairs", "make_rules", "write_output", "total"):
        pct = (t[k] / t["total"] * 100.0) if t["total"] > 0 else 0.0
        print(f"  {k:16s}: {t[k]:9.4f} s  ({pct:5.1f}%)")
    print(f"Measured serial f    : {summary['serial_fraction_measured']:.6f}")
    print(f"Outputs written to   : {args.out}")

    if profile_text:
        print("\n--- cProfile Top 15 (cumulative time) ---")
        print(profile_text)


if __name__ == "__main__":
    main()
