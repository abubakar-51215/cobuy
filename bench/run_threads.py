"""
Phase 2F — Node-Level Thread Scaling Benchmark (1, 2, 4, 8 threads, 5 repeats)
and Publication-Grade Figure Generator (bench/run_threads.py).

Measures:
  - Kernel compute time, reduction time, and total kernel time (median of 5 runs)
  - True OpenMP parallel speedup S(p) = T_cpp(1) / T_cpp(p)
  - Efficiency vs. threads (S / p) and vs. physical cores (S / min(p, c))
  - Experimentally determined serial fraction (Karp-Flatt metric e)
  - End-to-end single-node pipeline time (load + singles + pairs + rules)

Also generates Part 2 figures in docs/figures/ directly from the measured CSVs:
  1. fig1_thread_scaling.png
  2. fig2_scheduling_comparison.png
  3. fig3_false_sharing_fix.png
"""

import argparse
import csv
import json
import math
import time
from pathlib import Path
from typing import Dict, List

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np

from config import (
    DEFAULT_BENCH_REPEATS,
    DEFAULT_SUPPORT_RATIO,
    DEFAULT_THREAD_COUNTS,
    PARTITIONS_DIR,
    PROJECT_ROOT,
    RESULTS_DIR,
)
from src.common.env_check import detect_hardware
from src.common.io import build_rules, list_partition_paths, load_partition
from src.common.metrics import amdahl_speedup, efficiency, karp_flatt, median_time, speedup
from src.kernel.wrapper import concat_partitions, count_pairs_native, decode_frequent_pairs_from_tri


def generate_part2_figures(
    thread_summary: List[Dict],
    phys_cores: int,
    figures_dir: Path,
) -> List[Path]:
    figures_dir.mkdir(parents=True, exist_ok=True)
    plt.rcParams.update(
        {
            "font.family": "serif",
            "font.size": 10,
            "axes.edgecolor": "#334155",
            "axes.grid": True,
            "grid.alpha": 0.3,
        }
    )
    created: List[Path] = []

    # ---- Figure 1: Thread Scaling Speedup & Compute/Reduce Breakdown ----
    threads = [r["threads"] for r in thread_summary]
    speedups = [r["kernel_speedup"] for r in thread_summary]
    comp_ms = [r["median_compute_s"] * 1000.0 for r in thread_summary]
    red_ms = [r["median_reduce_s"] * 1000.0 for r in thread_summary]
    amdahl_05 = [amdahl_speedup(0.05, min(t, phys_cores)) for t in threads]
    amdahl_10 = [amdahl_speedup(0.10, min(t, phys_cores)) for t in threads]

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(9.2, 3.6))
    ax1.plot(threads, speedups, "o-", linewidth=2.2, color="#0f172a", label="Measured OpenMP (dynamic 1024)")
    ax1.plot(threads, amdahl_05, "--^", linewidth=1.3, color="#2563eb", label=f"Amdahl f=0.05 (cap {phys_cores}C)")
    ax1.plot(threads, amdahl_10, ":s", linewidth=1.3, color="#d97706", label=f"Amdahl f=0.10 (cap {phys_cores}C)")
    ax1.axvline(phys_cores, color="#dc2626", linestyle="--", alpha=0.6, label=f"Physical cores ({phys_cores})")
    for x, y in zip(threads, speedups):
        ax1.annotate(f"{y:.2f}x", (x, y), textcoords="offset points", xytext=(0, 7), ha="center", fontsize=9)
    ax1.set_title("OpenMP Kernel Speedup (9.24M Baskets)")
    ax1.set_xlabel("Threads (p)")
    ax1.set_ylabel("Speedup S(p) = T(1) / T(p)")
    ax1.set_xticks(threads)
    ax1.set_ylim(0, max(speedups) + 1.0)
    ax1.legend(fontsize=8, loc="lower right")

    x_idx = np.arange(len(threads))
    ax2.bar(x_idx, comp_ms, width=0.55, color="#1d4ed8", label="Parallel pair counting")
    ax2.bar(x_idx, red_ms, width=0.55, bottom=comp_ms, color="#f59e0b", label="Private-table reduction")
    for i, (c, r) in enumerate(zip(comp_ms, red_ms)):
        ax2.text(i, c + r + 25, f"{(c + r) / 1000:.3f}s", ha="center", fontsize=8.5)
    ax2.set_title("Kernel Time Breakdown (Median of 5 Runs)")
    ax2.set_xlabel("Threads (p)")
    ax2.set_ylabel("Time (ms)")
    ax2.set_xticks(x_idx)
    ax2.set_xticklabels([str(t) for t in threads])
    ax2.set_ylim(0, max(c + r for c, r in zip(comp_ms, red_ms)) * 1.18)
    ax2.legend(fontsize=8)

    fig.tight_layout()
    f1 = figures_dir / "fig1_thread_scaling.png"
    fig.savefig(f1, dpi=220)
    plt.close(fig)
    created.append(f1)

    # ---- Figure 2: Scheduling Comparison (from Phase 2D CSV) ----
    sched_csv = RESULTS_DIR / "bench_scheduling_summary.csv"
    if sched_csv.exists():
        with sched_csv.open("r", encoding="utf-8") as f:
            srows = list(csv.DictReader(f))
        strats = []
        hash_t, skew_t, skew_imb = [], [], []
        by_wl = {}
        for r in srows:
            by_wl.setdefault(r["workload"], {})[r["strategy"]] = r
            if r["strategy"] not in strats:
                strats.append(r["strategy"])
        for st in strats:
            hash_t.append(float(by_wl["hash_partitioned"][st]["median_total_s"]))
            skew_t.append(float(by_wl["skewed_clustered"][st]["median_total_s"]))
            skew_imb.append(float(by_wl["skewed_clustered"][st]["imbalance_max_over_avg"]))

        fig, ax = plt.subplots(figsize=(6.8, 3.5))
        x = np.arange(len(strats))
        w = 0.36
        b1 = ax.bar(x - w / 2, hash_t, width=w, color="#2563eb", label="Hash-partitioned (natural)")
        b2 = ax.bar(x + w / 2, skew_t, width=w, color="#dc2626", label="Skew-clustered (size-ordered)")
        for rect, val in zip(b1, hash_t):
            ax.text(rect.get_x() + rect.get_width() / 2, val + 0.015, f"{val:.3f}s", ha="center", fontsize=8)
        for rect, val, imb in zip(b2, skew_t, skew_imb):
            ax.text(rect.get_x() + rect.get_width() / 2, val + 0.015, f"{val:.3f}s\n({imb:.2f}x)", ha="center", fontsize=7.8)
        ax.set_title("OpenMP Scheduling Comparison (8 Threads, 9.24M Baskets)")
        ax.set_ylabel("Median Kernel Time (s)")
        ax.set_xticks(x)
        ax.set_xticklabels(strats)
        ax.set_ylim(0, max(skew_t) * 1.25)
        ax.legend(fontsize=8.5)
        fig.tight_layout()
        f2 = figures_dir / "fig2_scheduling_comparison.png"
        fig.savefig(f2, dpi=220)
        plt.close(fig)
        created.append(f2)

    # ---- Figure 3: False Sharing Before vs. After (from Phase 2E CSV) ----
    fs_csv = RESULTS_DIR / "bench_false_sharing_summary.csv"
    if fs_csv.exists():
        with fs_csv.open("r", encoding="utf-8") as f:
            frows = list(csv.DictReader(f))
        t_list = [int(r["threads"]) for r in frows]
        unpad = [float(r["unpadded_median_s"]) * 1000.0 for r in frows]
        pad = [float(r["padded_64B_median_s"]) * 1000.0 for r in frows]
        gains = [float(r["speedup_from_fix"]) for r in frows]

        fig, ax = plt.subplots(figsize=(6.4, 3.4))
        x = np.arange(len(t_list))
        w = 0.36
        ax.bar(x - w / 2, unpad, width=w, color="#dc2626", label="Before: unpadded stats[tid] (false sharing)")
        ax.bar(x + w / 2, pad, width=w, color="#16a34a", label="After: alignas(64) padded slots")
        for i, (u, p, g) in enumerate(zip(unpad, pad, gains)):
            ax.text(i - w / 2, u + 3, f"{u:.0f}ms", ha="center", fontsize=8)
            ax.text(i + w / 2, p + 3, f"{p:.0f}ms\n({g:.2f}x)", ha="center", fontsize=8, fontweight="bold")
        ax.set_title("False Sharing Bottleneck Fix (Before vs. After, Exact Output)")
        ax.set_xlabel("Threads")
        ax.set_ylabel("Median Time (ms)")
        ax.set_xticks(x)
        ax.set_xticklabels([str(t) for t in t_list])
        ax.set_ylim(0, max(unpad) * 1.22)
        ax.legend(fontsize=8.3)
        fig.tight_layout()
        f3 = figures_dir / "fig3_false_sharing_fix.png"
        fig.savefig(f3, dpi=220)
        plt.close(fig)
        created.append(f3)

    return created


def run_thread_scaling(
    thread_counts=DEFAULT_THREAD_COUNTS,
    repeats: int = DEFAULT_BENCH_REPEATS,
    schedule: str = "dynamic",
    chunk_size: int = 1024,
    support_ratio: float = DEFAULT_SUPPORT_RATIO,
) -> None:
    hw = detect_hardware()
    phys_cores = int(hw["physical_cores"])
    paths = list_partition_paths(PARTITIONS_DIR)
    if not paths:
        raise FileNotFoundError(f"No partitions found in {PARTITIONS_DIR}")

    print(f"Hardware: {hw['cpu_model']} | Physical cores = {phys_cores} | Logical = {hw['logical_threads']}")
    t_load0 = time.perf_counter()
    partitions = [load_partition(p) for p in paths]
    all_items, all_offsets = concat_partitions(partitions)
    t_load = time.perf_counter() - t_load0

    n_baskets = len(all_offsets) - 1
    min_count = max(2, int(math.ceil(support_ratio * n_baskets)))

    t_sing0 = time.perf_counter()
    uniq_ids, counts = np.unique(all_items, return_counts=True)
    mask = counts >= min_count
    freq_ids = np.ascontiguousarray(uniq_ids[mask], dtype=np.int32)
    frequent_items = {int(pid): int(cnt) for pid, cnt in zip(freq_ids.tolist(), counts[mask].tolist())}
    t_singles = time.perf_counter() - t_sing0

    print(f"Loaded {n_baskets:,} baskets | m = {len(freq_ids):,} frequent items | schedule = {schedule}({chunk_size})")

    raw_rows = []
    summary_rows = []
    ref_tri = None
    t1_kernel = None
    t1_e2e = None

    for threads in thread_counts:
        comp_list: List[float] = []
        red_list: List[float] = []
        ktot_list: List[float] = []
        e2e_list: List[float] = []

        # Warm-up run
        tri, _, _, _ = count_pairs_native(all_items, all_offsets, freq_ids, threads, schedule, chunk_size)
        if ref_tri is None:
            ref_tri = tri.copy()
        else:
            assert np.array_equal(tri, ref_tri), f"Mismatch on warm-up threads={threads}"

        for r in range(1, repeats + 1):
            t_p0 = time.perf_counter()
            tri, t_work, c_sec, r_sec = count_pairs_native(
                all_items, all_offsets, freq_ids, threads, schedule, chunk_size
            )
            assert np.array_equal(tri, ref_tri), f"Mismatch on threads={threads} run {r}"
            fp = decode_frequent_pairs_from_tri(tri, freq_ids, min_count)
            _ = build_rules(frequent_items, fp, n_baskets)
            t_stage_pairs_rules = time.perf_counter() - t_p0
            e2e = t_load + t_singles + t_stage_pairs_rules
            ktot = c_sec + r_sec

            comp_list.append(c_sec)
            red_list.append(r_sec)
            ktot_list.append(ktot)
            e2e_list.append(e2e)
            raw_rows.append([threads, r, round(c_sec, 6), round(r_sec, 6), round(ktot, 6), round(e2e, 6)])

        med_c = median_time(comp_list)
        med_r = median_time(red_list)
        med_k = median_time(ktot_list)
        med_e2e = median_time(e2e_list)
        if t1_kernel is None:
            t1_kernel = med_k
            t1_e2e = med_e2e

        s_k = speedup(t1_kernel, med_k)
        s_e2e = speedup(t1_e2e, med_e2e)
        eff_thr = efficiency(s_k, threads) * 100.0
        eff_phys = efficiency(s_k, min(threads, phys_cores)) * 100.0
        kf = karp_flatt(s_k, threads) if threads > 1 else 0.0

        summary_rows.append(
            {
                "threads": threads,
                "physical_cores": phys_cores,
                "median_compute_s": round(med_c, 4),
                "median_reduce_s": round(med_r, 4),
                "median_kernel_s": round(med_k, 4),
                "kernel_speedup": round(s_k, 3),
                "efficiency_vs_threads_pct": round(eff_thr, 2),
                "efficiency_vs_phys_cores_pct": round(eff_phys, 2),
                "karp_flatt_e": round(kf, 4),
                "median_e2e_s": round(med_e2e, 4),
                "e2e_speedup": round(s_e2e, 3),
            }
        )
        print(
            f"  threads={threads} | compute={med_c:.4f}s | reduce={med_r:.4f}s | "
            f"kernel={med_k:.4f}s | S_kernel={s_k:.2f}x | eff(phys)={eff_phys:.1f}% | "
            f"Karp-Flatt e={kf:.4f} | e2e={med_e2e:.4f}s"
        )

    RESULTS_DIR.mkdir(parents=True, exist_ok=True)
    raw_csv = RESULTS_DIR / "bench_threads_raw.csv"
    with raw_csv.open("w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["threads", "run", "compute_s", "reduce_s", "kernel_total_s", "e2e_s"])
        w.writerows(raw_rows)

    sum_csv = RESULTS_DIR / "bench_threads_summary.csv"
    with sum_csv.open("w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(list(summary_rows[0].keys()))
        for r in summary_rows:
            w.writerow(list(r.values()))

    (RESULTS_DIR / "bench_threads_details.json").write_text(
        json.dumps(
            {
                "hardware": hw,
                "schedule": f"{schedule}({chunk_size})",
                "load_partitions_s": round(t_load, 4),
                "count_singles_s": round(t_singles, 4),
                "summary": summary_rows,
            },
            indent=2,
        ),
        encoding="utf-8",
    )

    figs = generate_part2_figures(summary_rows, phys_cores, PROJECT_ROOT / "docs" / "figures")
    print(f"\n[OK] Saved CSVs: {raw_csv}, {sum_csv}")
    print("[OK] Generated figures:", ", ".join(str(p) for p in figs))


def main():
    ap = argparse.ArgumentParser(description="CoBuy Phase 2F thread scaling benchmark and plotting")
    ap.add_argument("--repeats", type=int, default=DEFAULT_BENCH_REPEATS)
    ap.add_argument("--schedule", choices=["static", "dynamic", "guided"], default="dynamic")
    ap.add_argument("--chunk-size", type=int, default=1024)
    args = ap.parse_args()
    run_thread_scaling(repeats=args.repeats, schedule=args.schedule, chunk_size=args.chunk_size)


if __name__ == "__main__":
    main()
