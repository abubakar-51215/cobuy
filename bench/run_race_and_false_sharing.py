"""
Phase 2E — Separate Demonstrations of Race Condition and False Sharing.

Experiment E3 (Race Condition):
  - Before: 8 OpenMP threads update ONE shared triangular count table without
    locks or atomics (count_pairs_racy_omp). Reports corrupted entries, lost
    updates, and frequent-pair mismatches against the exact baseline.
  - After:  Per-thread private triangular tables + parallel reduction
    (count_pairs_omp). Reports 0 corrupted entries and 0 lost updates.

Experiment E4 (False Sharing — Separate Performance Bug):
  - Before: Each thread writes to its own slot stats[tid] packed contiguously
    (8 bytes apart -> all threads collide on one 64-byte cache line). Output
    remains 100% exact (no race condition), but cache-line bouncing slows
    execution sharply.
  - After:  alignas(64) PaddedCounter puts each thread's slot on its own
    64-byte cache line, eliminating false sharing with identical exact output.
"""

import argparse
import csv
import json
import math
from pathlib import Path

import numpy as np

from config import DEFAULT_BENCH_REPEATS, DEFAULT_SUPPORT_RATIO, PARTITIONS_DIR, RESULTS_DIR
from src.common.env_check import detect_hardware
from src.common.io import list_partition_paths, load_partition
from src.common.metrics import median_time
from src.kernel.wrapper import (
    bench_false_sharing_native,
    concat_partitions,
    count_pairs_native,
    count_pairs_racy_native,
)


def run_experiments(repeats: int = DEFAULT_BENCH_REPEATS, support_ratio: float = DEFAULT_SUPPORT_RATIO) -> None:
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
    print(f"Loaded {n_baskets:,} baskets | m = {len(freq_ids):,} frequent items | min_count = {min_count:,}")

    RESULTS_DIR.mkdir(parents=True, exist_ok=True)

    # ------------------------------------------------------------------
    # PART 1: RACE CONDITION DEMO (8 threads, 5 runs)
    # ------------------------------------------------------------------
    print("\n=== EXPERIMENT E3: RACE CONDITION (Shared Table vs. Private Tables, 8 threads) ===")
    exact_tri, _, _, _ = count_pairs_native(all_items, all_offsets, freq_ids, num_threads=1, schedule="static")
    exact_total_updates = int(np.sum(exact_tri, dtype=np.int64))
    exact_freq_count = int(np.sum(exact_tri >= min_count))

    race_rows = []
    for mode in ("racy_shared_table", "fixed_private_tables"):
        for r in range(1, repeats + 1):
            if mode == "racy_shared_table":
                tri, sec = count_pairs_racy_native(all_items, all_offsets, freq_ids, num_threads=8)
            else:
                tri, _, c_sec, r_sec = count_pairs_native(
                    all_items, all_offsets, freq_ids, num_threads=8, schedule="dynamic", chunk_size=1024
                )
                sec = c_sec + r_sec

            diff = exact_tri.astype(np.int64) - tri.astype(np.int64)
            corrupted_entries = int(np.count_nonzero(diff))
            lost_updates = int(np.sum(diff))
            max_err = int(np.max(np.abs(diff)))
            freq_found = int(np.sum(tri >= min_count))
            missing_freq = exact_freq_count - freq_found

            race_rows.append(
                [
                    mode,
                    8,
                    r,
                    round(sec, 4),
                    exact_total_updates,
                    int(np.sum(tri, dtype=np.int64)),
                    lost_updates,
                    corrupted_entries,
                    max_err,
                    exact_freq_count,
                    freq_found,
                    missing_freq,
                ]
            )
            print(
                f"  [{mode:20s}] run {r}: time={sec:.4f} s | lost_updates={lost_updates:>7,} | "
                f"corrupted_pairs={corrupted_entries:>6,} | max_err={max_err:>4} | "
                f"freq_pairs={freq_found:,}/{exact_freq_count:,}"
            )

    race_csv = RESULTS_DIR / "bench_race_condition.csv"
    with race_csv.open("w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(
            [
                "mode",
                "threads",
                "run",
                "time_s",
                "exact_total_updates",
                "measured_total_updates",
                "lost_updates",
                "corrupted_pair_entries",
                "max_abs_error",
                "exact_frequent_pairs",
                "measured_frequent_pairs",
                "missing_frequent_pairs",
            ]
        )
        w.writerows(race_rows)

    # ------------------------------------------------------------------
    # PART 2: FALSE SHARING DEMO (unpadded stats[tid] vs. alignas(64))
    # ------------------------------------------------------------------
    print("\n=== EXPERIMENT E4: FALSE SHARING (Unpadded stats[tid] vs. alignas(64) Padded) ===")
    # Use 4 partitions (~1.54M baskets, ~6M pair-check writes per repeat x 3 repeats) for clean, crisp timing
    fs_items, fs_offsets = concat_partitions(partitions[:4])
    fs_repeats_inner = 3
    ref_fs_count = None

    fs_raw_rows = []
    fs_summary_rows = []

    for threads in (1, 2, 4, 8):
        unpad_times = []
        pad_times = []

        # Warm-up
        c0, _ = bench_false_sharing_native(fs_items, fs_offsets, freq_ids, threads, padded=False, repeats=1)
        c1, _ = bench_false_sharing_native(fs_items, fs_offsets, freq_ids, threads, padded=True, repeats=1)
        assert c0 == c1, f"False sharing demo count mismatch: {c0} vs {c1}"
        if ref_fs_count is None:
            ref_fs_count = c0
        else:
            assert c0 == ref_fs_count, f"Thread count {threads} mismatch: {c0} vs {ref_fs_count}"

        for r in range(1, repeats + 1):
            cu, tu = bench_false_sharing_native(
                fs_items, fs_offsets, freq_ids, threads, padded=False, repeats=fs_repeats_inner
            )
            cp, tp = bench_false_sharing_native(
                fs_items, fs_offsets, freq_ids, threads, padded=True, repeats=fs_repeats_inner
            )
            assert cu == ref_fs_count and cp == ref_fs_count
            unpad_times.append(tu)
            pad_times.append(tp)
            fs_raw_rows.append([threads, r, "unpadded", round(tu, 6), cu])
            fs_raw_rows.append([threads, r, "padded_64B", round(tp, 6), cp])

        med_u = median_time(unpad_times)
        med_p = median_time(pad_times)
        gain = med_u / med_p if med_p > 0 else 1.0
        fs_summary_rows.append(
            {
                "threads": threads,
                "unpadded_median_s": round(med_u, 4),
                "padded_64B_median_s": round(med_p, 4),
                "speedup_from_fix": round(gain, 2),
                "exact_pair_count": ref_fs_count,
                "output_identical": True,
            }
        )
        print(
            f"  threads={threads} | unpadded={med_u:.4f} s | alignas(64) padded={med_p:.4f} s | "
            f"fix speedup={gain:.2f}x | exact_count={ref_fs_count:,} (100% identical)"
        )

    fs_raw_csv = RESULTS_DIR / "bench_false_sharing_raw.csv"
    with fs_raw_csv.open("w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["threads", "run", "mode", "time_s", "exact_pair_count"])
        w.writerows(fs_raw_rows)

    fs_sum_csv = RESULTS_DIR / "bench_false_sharing_summary.csv"
    with fs_sum_csv.open("w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["threads", "unpadded_median_s", "padded_64B_median_s", "speedup_from_fix", "exact_pair_count", "output_identical"])
        for row in fs_summary_rows:
            w.writerow(
                [
                    row["threads"],
                    row["unpadded_median_s"],
                    row["padded_64B_median_s"],
                    row["speedup_from_fix"],
                    row["exact_pair_count"],
                    row["output_identical"],
                ]
            )

    (RESULTS_DIR / "bench_race_and_fs_summary.json").write_text(
        json.dumps({"hardware": detect_hardware(), "false_sharing": fs_summary_rows}, indent=2),
        encoding="utf-8",
    )
    print(f"\n[OK] Saved: {race_csv}, {fs_raw_csv}, {fs_sum_csv}")


def main():
    ap = argparse.ArgumentParser(description="CoBuy Phase 2E race condition and false sharing experiments")
    ap.add_argument("--repeats", type=int, default=DEFAULT_BENCH_REPEATS)
    args = ap.parse_args()
    run_experiments(repeats=args.repeats)


if __name__ == "__main__":
    main()
