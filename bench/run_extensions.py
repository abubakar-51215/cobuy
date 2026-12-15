"""
Phase 3E — High-Complexity Extensions Evaluation (bench/run_extensions.py).

Evaluates all three complexity extensions on the full 9,242,653 real baskets:
  1. PCY Hash-Bucket Filter (ON vs. OFF):
     Compares Pass-1 pair counting with and without a PCY hash-bucket bitmap
     (bucket memory, bucket pruning %, pair-update reduction %, runtime, exactness).
  2. Category-Level Market Basket Analysis (category_code):
     Maps product_id -> category_code (126 categories across 73,150 products),
     mines frequent category pairs and readable cross-category rules (e.g.,
     electronics.smartphone -> electronics.audio.headphone).
  3. Basket-Size Cap Skew Trade-off Analysis:
     Evaluates uncapped (exact, max=868) vs. cap=50 vs. cap=20 on the full
     9.24M baskets — measuring runtime savings vs. exact recall/precision impact.

Saves all raw CSVs and readable top category rules to results/.
"""

import csv
import json
import math
import time
from collections import Counter
from pathlib import Path

import numpy as np

from config import DEFAULT_SUPPORT_RATIO, PARTITIONS_DIR, RESULTS_DIR
from src.common.io import build_rules, list_partition_paths, load_partition
from src.common.metrics import median_time
from src.kernel.wrapper import (
    concat_partitions,
    count_pairs_native,
    count_pairs_pcy_native,
    decode_frequent_pairs_from_tri,
)


def run_pcy_comparison(all_items, all_offsets, freq_ids, min_count: int, threads: int = 8, repeats: int = 5):
    print("\n=== EXTENSION 1: PCY HASH-BUCKET FILTER (ON vs. OFF, 8 threads, 9.24M baskets) ===")
    m = len(freq_ids)
    dense_mb = (m * (m - 1) // 2) * 4 / (1024 * 1024)

    # Without PCY (baseline OpenMP)
    no_pcy_times = []
    ref_pairs = None
    for _ in range(repeats):
        tri, _, c_s, r_s = count_pairs_native(all_items, all_offsets, freq_ids, threads, "dynamic", 1024)
        no_pcy_times.append(c_s + r_s)
        if ref_pairs is None:
            ref_pairs = decode_frequent_pairs_from_tri(tri, freq_ids, min_count)
    t_no_pcy = median_time(no_pcy_times)

    rows = [
        {
            "mode": "without_pcy",
            "num_buckets": 0,
            "bucket_table_mb": 0.0,
            "dense_tri_mb": round(dense_mb, 2),
            "frequent_buckets": 0,
            "pairs_pruned_pct": 0.0,
            "bucket_pass_s": 0.0,
            "count_pass_s": round(t_no_pcy, 4),
            "total_s": round(t_no_pcy, 4),
            "frequent_pairs": len(ref_pairs),
            "exact_match": True,
        }
    ]
    print(f"  Without PCY          | total={t_no_pcy:.4f}s | dense_table={dense_mb:.1f} MB | pairs={len(ref_pairs):,}")

    for n_buckets in (200_000, 1_000_000, 2_000_000):
        b_times, c_times, tot_times = [], [], []
        last_stats = None
        for _ in range(repeats):
            tri_pcy, pcy_stats, b_s, c_s = count_pairs_pcy_native(
                all_items, all_offsets, freq_ids, min_count, n_buckets, threads
            )
            b_times.append(b_s)
            c_times.append(c_s)
            tot_times.append(b_s + c_s)
            last_stats = pcy_stats
            pcy_pairs = decode_frequent_pairs_from_tri(tri_pcy, freq_ids, min_count)
            assert pcy_pairs == ref_pairs, f"PCY exactness mismatch for buckets={n_buckets}!"

        pruned_pct = last_stats["pairs_pruned_by_pcy"] / max(1, last_stats["total_pairs_checked"]) * 100.0
        bucket_mb = n_buckets * 4 / (1024 * 1024)
        row = {
            "mode": f"pcy_{n_buckets // 1000}k_buckets",
            "num_buckets": n_buckets,
            "bucket_table_mb": round(bucket_mb, 2),
            "dense_tri_mb": round(dense_mb, 2),
            "frequent_buckets": last_stats["frequent_buckets"],
            "pairs_pruned_pct": round(pruned_pct, 2),
            "bucket_pass_s": round(median_time(b_times), 4),
            "count_pass_s": round(median_time(c_times), 4),
            "total_s": round(median_time(tot_times), 4),
            "frequent_pairs": len(ref_pairs),
            "exact_match": True,
        }
        rows.append(row)
        print(
            f"  PCY ({n_buckets:>9,} bkt) | bucket_mb={bucket_mb:4.1f} MB | "
            f"freq_bkts={last_stats['frequent_buckets']:>6,} | pruned={pruned_pct:5.2f}% | "
            f"total={row['total_s']:.4f}s (bkt={row['bucket_pass_s']:.3f}s + cnt={row['count_pass_s']:.3f}s) | EXACT"
        )

    out_csv = RESULTS_DIR / "ext_pcy_comparison.csv"
    with out_csv.open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
        w.writeheader()
        w.writerows(rows)
    return rows


def run_category_analysis(partitions, support_ratio: float = 0.001, threads: int = 8):
    print("\n=== EXTENSION 2: CATEGORY-LEVEL MARKET BASKET ANALYSIS (category_code) ===")
    t0 = time.perf_counter()
    cat_map_raw = json.loads((PARTITIONS_DIR / "product_categories.json").read_text(encoding="utf-8"))
    cat_names = sorted(set(cat_map_raw.values()))
    cat_to_id = {name: idx for idx, name in enumerate(cat_names)}

    # Build fast lookup arrays for product_id -> cat_id
    pid_keys = np.array(sorted(int(k) for k in cat_map_raw.keys()), dtype=np.int32)
    pid_cats = np.array([cat_to_id[cat_map_raw[str(k)]] for k in pid_keys.tolist()], dtype=np.int32)

    cat_items_list = []
    cat_offsets_list = [0]
    running = 0
    baskets_with_cat = 0
    baskets_ge2_cat = 0

    for items, offsets in partitions:
        # Map every item to its category ID (-1 if unmapped)
        pos = np.searchsorted(pid_keys, items)
        in_b = pos < len(pid_keys)
        matched = in_b & (pid_keys[np.minimum(pos, len(pid_keys) - 1)] == items)
        mapped = np.full(len(items), -1, dtype=np.int32)
        mapped[matched] = pid_cats[pos[matched]]

        offs = offsets.tolist()
        mlist = mapped.tolist()
        for b in range(len(offs) - 1):
            s = {c for c in mlist[offs[b] : offs[b + 1]] if c >= 0}
            if not s:
                continue
            baskets_with_cat += 1
            if len(s) >= 2:
                baskets_ge2_cat += 1
            sc = sorted(s)
            cat_items_list.extend(sc)
            running += len(sc)
            cat_offsets_list.append(running)

    c_items = np.array(cat_items_list, dtype=np.int32)
    c_offsets = np.array(cat_offsets_list, dtype=np.int64)
    min_c = max(2, int(math.ceil(support_ratio * baskets_with_cat)))

    uniq_c, cnt_c = np.unique(c_items, return_counts=True)
    freq_c_ids = np.ascontiguousarray(uniq_c[cnt_c >= min_c], dtype=np.int32)
    freq_c_map = {int(cid): int(cnt) for cid, cnt in zip(freq_c_ids.tolist(), cnt_c[cnt_c >= min_c].tolist())}

    tri_c, _, _, _ = count_pairs_native(c_items, c_offsets, freq_c_ids, threads, "dynamic", 1024)
    freq_c_pairs = decode_frequent_pairs_from_tri(tri_c, freq_c_ids, min_c)
    c_rules = build_rules(freq_c_map, freq_c_pairs, baskets_with_cat)
    elapsed = time.perf_counter() - t0

    # Save readable category rules sorted by lift * support and by support
    out_csv = RESULTS_DIR / "ext_category_rules.csv"
    with out_csv.open("w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["antecedent_category", "consequent_category", "support_count", "confidence", "lift"])
        for x, y, cnt, conf, lift in c_rules:
            w.writerow([cat_names[x], cat_names[y], cnt, f"{conf:.6f}", f"{lift:.4f}"])

    print(
        f"  Baskets with category: {baskets_with_cat:,} ({baskets_ge2_cat:,} with 2+ categories) | "
        f"Frequent categories={len(freq_c_ids)} | Frequent cat pairs={len(freq_c_pairs):,} | "
        f"Rules={len(c_rules):,} | Time={elapsed:.2f} s"
    )
    print("  Top 8 Category Rules (by support count):")
    for x, y, cnt, conf, lift in c_rules[:8]:
        print(f"    {cat_names[x]:35s} -> {cat_names[y]:35s} | cnt={cnt:>6,} | conf={conf:.3f} | lift={lift:.2f}")

    summary = {
        "baskets_with_category": baskets_with_cat,
        "baskets_ge2_categories": baskets_ge2_cat,
        "support_ratio": support_ratio,
        "min_support_count": min_c,
        "frequent_categories": len(freq_c_ids),
        "frequent_category_pairs": len(freq_c_pairs),
        "category_rules_count": len(c_rules),
        "runtime_s": round(elapsed, 3),
        "top_10_rules": [
            {
                "antecedent": cat_names[x],
                "consequent": cat_names[y],
                "support_count": cnt,
                "confidence": round(conf, 4),
                "lift": round(lift, 3),
            }
            for x, y, cnt, conf, lift in c_rules[:10]
        ],
    }
    (RESULTS_DIR / "ext_category_summary.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
    return summary


def run_basket_cap_study(paths, support_ratio: float = DEFAULT_SUPPORT_RATIO, threads: int = 8, repeats: int = 3):
    print("\n=== EXTENSION 3: BASKET-SIZE CAP SKEW ANALYSIS (Uncapped vs. Cap=50 vs. Cap=20) ===")
    ref_pairs = None
    rows = []

    for cap in (0, 50, 20):
        parts = [load_partition(p, basket_cap=cap) for p in paths]
        items, offsets = concat_partitions(parts)
        n_baskets = len(offsets) - 1
        min_c = max(2, int(math.ceil(support_ratio * n_baskets)))
        max_len = int(np.max(np.diff(offsets)))

        uniq_ids, cnts = np.unique(items, return_counts=True)
        freq_ids = np.ascontiguousarray(uniq_ids[cnts >= min_c], dtype=np.int32)

        times = []
        pair_checks = 0
        found_pairs = None
        for _ in range(repeats):
            tri, t_work, c_s, r_s = count_pairs_native(items, offsets, freq_ids, threads, "dynamic", 1024)
            times.append(c_s + r_s)
            pair_checks = int(np.sum(t_work))
            if found_pairs is None:
                found_pairs = set(decode_frequent_pairs_from_tri(tri, freq_ids, min_c).keys())

        if ref_pairs is None:
            ref_pairs = found_pairs

        overlap = len(ref_pairs & found_pairs)
        recall = overlap / len(ref_pairs) * 100.0 if ref_pairs else 100.0
        precision = overlap / len(found_pairs) * 100.0 if found_pairs else 100.0
        med_t = median_time(times)
        label = "none (exact)" if cap == 0 else f"cap={cap}"
        row = {
            "basket_cap": label,
            "max_basket_size": max_len,
            "frequent_items": len(freq_ids),
            "pair_checks": pair_checks,
            "frequent_pairs": len(found_pairs),
            "recall_vs_exact_pct": round(recall, 2),
            "precision_vs_exact_pct": round(precision, 2),
            "median_kernel_s": round(med_t, 4),
        }
        rows.append(row)
        print(
            f"  {label:14s} | max_len={max_len:3d} | pair_checks={pair_checks:>10,} | "
            f"pairs={len(found_pairs):,} | recall={recall:6.2f}% | kernel={med_t:.4f}s"
        )

    out_csv = RESULTS_DIR / "ext_basket_cap.csv"
    with out_csv.open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
        w.writeheader()
        w.writerows(rows)
    return rows


def main():
    paths = list_partition_paths(PARTITIONS_DIR)
    partitions = [load_partition(p) for p in paths]
    all_items, all_offsets = concat_partitions(partitions)
    n_baskets = len(all_offsets) - 1
    min_count = max(2, int(math.ceil(DEFAULT_SUPPORT_RATIO * n_baskets)))
    uniq_ids, counts = np.unique(all_items, return_counts=True)
    freq_ids = np.ascontiguousarray(uniq_ids[counts >= min_count], dtype=np.int32)

    run_pcy_comparison(all_items, all_offsets, freq_ids, min_count)
    run_category_analysis(partitions)
    run_basket_cap_study(paths)
    print("\n[OK] All Phase 3E complexity extensions complete!")


if __name__ == "__main__":
    main()
