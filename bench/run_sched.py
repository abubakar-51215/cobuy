"""
Phase 2D — OpenMP Scheduling Strategy Comparison (bench/run_sched.py).

Compares genuine OpenMP loop schedules on all 9,242,653 real baskets:
  - schedule(static)
  - schedule(dynamic, 64)
  - schedule(dynamic, 1024)
  - schedule(guided, 64)

Evaluates TWO real orderings of the exact same 9.24M baskets:
  1. hash_partitioned : natural order from hash(user_session) mod 24
  2. skewed_clustered : same real baskets ordered by basket length so large
                        sessions (up to 868 items = 376,278 pairs) cluster
                        together, exposing static-schedule load imbalance.

Repeats each configuration 5 times, reports median compute + reduce time,
exact pair checks per thread, and Load Imbalance Factor (max_work / avg_work).
"""

import argparse
import csv
import json
import math
from pathlib import Path
from typing import List, Tuple

import numpy as np

from config import DEFAULT_BENCH_REPEATS, DEFAULT_SUPPORT_RATIO, PARTITIONS_DIR, RESULTS_DIR
from src.common.env_check import detect_hardware
from src.common.io import list_partition_paths, load_partition
from src.common.metrics import median_time
from src.kernel.wrapper import concat_partitions, count_pairs_native


def reorder_baskets_by_length(items: np.ndarray, offsets: np.ndarray) -> Tuple[np.ndarray, np.ndarray]:
    """Reorder CSR baskets by ascending basket length (same exact baskets, clustered skew)."""
    lengths = np.diff(offsets)
    order = np.argsort(lengths, kind="mergesort")
    sorted_lengths = lengths[order]

    new_offsets = np.empty(len(offsets), dtype=np.int64)
    new_offsets[0] = 0
    np.cumsum(sorted_lengths, out=new_offsets[1:])

    # Vectorized index scatter using starts + within-basket positions
    starts = offsets[:-1][order]
    total_items = int(new_offsets[-1])
    if total_items == 0:
        return np.empty(0, dtype=np.int32), new_offsets

    # Repeat each basket's start offset by its length and add local 0..len-1 offset
    basket_ids = np.repeat(np.arange(len(sorted_lengths), dtype=np.int64), sorted_lengths)
    local_pos = np.arange(total_items, dtype=np.int64) - np.repeat(new_offsets[:-1], sorted_lengths)
    src_indices = starts[basket_ids] + local_pos
    new_items = np.ascontiguousarray(items[src_indices], dtype=np.int32)
    return new_items, new_offsets


def run_benchmark(
    threads: int = 8,
    repeats: int = DEFAULT_BENCH_REPEATS,
    support_ratio: float = DEFAULT_SUPPORT_RATIO,
) -> None:
    paths = list_partition_paths(PARTITIONS_DIR)
    if not paths:
        raise FileNotFoundError(f"No partitions found in {PARTITIONS_DIR}")

    print(f"Loading {len(paths)} binary partitions...")
    partitions = [load_partition(p) for p in paths]
    all_items, all_offsets = concat_partitions(partitions)
    n_baskets = len(all_offsets) - 1
    min_count = max(2, int(math.ceil(support_ratio * n_baskets)))

    uniq_ids, counts = np.unique(all_items, return_counts=True)
    freq_ids = np.ascontiguousarray(uniq_ids[counts >= min_count], dtype=np.int32)
    print(f"Loaded {n_baskets:,} baskets | m = {len(freq_ids):,} frequent items | threads = {threads} | repeats = {repeats}")

    print("Building length-sorted (skew-clustered) view of the exact same baskets...")
    skew_items, skew_offsets = reorder_baskets_by_length(all_items, all_offsets)

    workloads = [
        ("hash_partitioned", all_items, all_offsets),
        ("skewed_clustered", skew_items, skew_offsets),
    ]
    strategies = [
        ("static", 0),
        ("dynamic", 64),
        ("dynamic", 1024),
        ("guided", 64),
    ]

    RESULTS_DIR.mkdir(parents=True, exist_ok=True)
    raw_csv = RESULTS_DIR / "bench_scheduling_raw.csv"
    sum_csv = RESULTS_DIR / "bench_scheduling_summary.csv"

    raw_rows = []
    summary_rows = []
    ref_tri = None

    for wl_name, w_items, w_offsets in workloads:
        print(f"\n=== Workload: {wl_name} (threads={threads}) ===")
        for sched, chunk in strategies:
            label = f"{sched}" if sched == "static" else f"{sched}({chunk})"
            comp_times: List[float] = []
            red_times: List[float] = []
            tot_times: List[float] = []
            last_work = None

            # Warm-up run (not recorded)
            tri, _, _, _ = count_pairs_native(w_items, w_offsets, freq_ids, threads, sched, max(1, chunk))
            if ref_tri is None:
                ref_tri = tri.copy()
            else:
                assert np.array_equal(tri, ref_tri), f"Exactness mismatch on {wl_name}/{label}!"

            for r in range(1, repeats + 1):
                tri, t_work, c_sec, r_sec = count_pairs_native(
                    w_items, w_offsets, freq_ids, threads, sched, max(1, chunk)
                )
                assert np.array_equal(tri, ref_tri), f"Exactness mismatch on {wl_name}/{label} run {r}!"
                tot = c_sec + r_sec
                comp_times.append(c_sec)
                red_times.append(r_sec)
                tot_times.append(tot)
                last_work = t_work.tolist()
                imbalance = float(np.max(t_work) / np.mean(t_work)) if np.mean(t_work) > 0 else 1.0
                raw_rows.append(
                    [wl_name, label, threads, r, round(c_sec, 6), round(r_sec, 6), round(tot, 6), round(imbalance, 4)]
                )

            med_c = median_time(comp_times)
            med_r = median_time(red_times)
            med_t = median_time(tot_times)
            arr_w = np.asarray(last_work, dtype=np.float64)
            imb = float(np.max(arr_w) / np.mean(arr_w)) if np.mean(arr_w) > 0 else 1.0
            summary_rows.append(
                {
                    "workload": wl_name,
                    "strategy": label,
                    "threads": threads,
                    "median_compute_s": round(med_c, 4),
                    "median_reduce_s": round(med_r, 4),
                    "median_total_s": round(med_t, 4),
                    "imbalance_max_over_avg": round(imb, 3),
                    "min_thread_pairs": int(np.min(arr_w)),
                    "max_thread_pairs": int(np.max(arr_w)),
                    "work_per_thread": last_work,
                }
            )
            print(
                f"  {label:14s} | compute={med_c:.4f} s | reduce={med_r:.4f} s | "
                f"total={med_t:.4f} s | imbalance={imb:.3f}x | "
                f"min/max={int(np.min(arr_w)):,}/{int(np.max(arr_w)):,}"
            )

    with raw_csv.open("w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["workload", "strategy", "threads", "run", "compute_s", "reduce_s", "total_s", "imbalance_ratio"])
        w.writerows(raw_rows)

    with sum_csv.open("w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(
            [
                "workload",
                "strategy",
                "threads",
                "median_compute_s",
                "median_reduce_s",
                "median_total_s",
                "imbalance_max_over_avg",
                "min_thread_pairs",
                "max_thread_pairs",
            ]
        )
        for row in summary_rows:
            w.writerow(
                [
                    row["workload"],
                    row["strategy"],
                    row["threads"],
                    row["median_compute_s"],
                    row["median_reduce_s"],
                    row["median_total_s"],
                    row["imbalance_max_over_avg"],
                    row["min_thread_pairs"],
                    row["max_thread_pairs"],
                ]
            )

    meta_out = RESULTS_DIR / "bench_scheduling_details.json"
    meta_out.write_text(
        json.dumps({"hardware": detect_hardware(), "summary": summary_rows}, indent=2),
        encoding="utf-8",
    )
    print(f"\n[OK] All runs verified 100% identical to exact triangular counts.")
    print(f"Saved: {raw_csv}, {sum_csv}, {meta_out}")


def main():
    ap = argparse.ArgumentParser(description="CoBuy Phase 2D OpenMP scheduling comparison")
    ap.add_argument("--threads", type=int, default=8)
    ap.add_argument("--repeats", type=int, default=DEFAULT_BENCH_REPEATS)
    args = ap.parse_args()
    run_benchmark(threads=args.threads, repeats=args.repeats)


if __name__ == "__main__":
    main()
