"""Subprocess worker for the Web Dashboard Execution Lab (Sequential vs. OpenMP).

Runs in its own OS process so the user can cancel/kill a long-running job
instantly from the browser via POST /api/lab/stop.
"""
from __future__ import annotations

import argparse
import json
import math
import sys
import time
from collections import Counter
from pathlib import Path

import numpy as np

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

import config
from src.baseline.sequential import mine_sequential_from_arrays
from src.common.io import build_rules, list_partition_paths, load_partition
from src.kernel.wrapper import concat_partitions, count_pairs_native, decode_frequent_pairs_from_tri


def write_status(path: Path, payload: dict, critical: bool = False) -> None:
    raw = json.dumps(payload)
    for _ in range(8 if critical else 3):
        try:
            path.write_text(raw, encoding="utf-8")
            return
        except PermissionError:
            time.sleep(0.02)
    if critical:
        path.write_text(raw, encoding="utf-8")


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--mode", choices=["sequential", "openmp"], required=True)
    ap.add_argument("--num-partitions", type=int, default=4)
    ap.add_argument("--threads", type=int, default=8)
    ap.add_argument("--schedule", choices=["static", "dynamic", "guided"], default="dynamic")
    ap.add_argument("--status-file", type=Path, required=True)
    ap.add_argument("--result-file", type=Path, required=True)
    args = ap.parse_args()

    t_start = time.perf_counter()
    all_paths = list_partition_paths(config.PARTITIONS_DIR)
    chosen = all_paths[: max(1, min(args.num_partitions, len(all_paths)))]

    partitions = []
    total_baskets = 0
    total_items = 0
    t_load0 = time.perf_counter()
    for idx, p in enumerate(chosen):
        items, offsets = load_partition(p)
        partitions.append((items, offsets))
        total_baskets += max(0, len(offsets) - 1)
        total_items += len(items)
        write_status(
            args.status_file,
            {
                "stage": f"Loading binary partition P{idx:02d} ({idx + 1}/{len(chosen)})...",
                "progress_pct": int(5 + 20 * (idx + 1) / len(chosen)),
            },
        )
    load_s = time.perf_counter() - t_load0

    if args.mode == "sequential":
        write_status(
            args.status_file,
            {
                "stage": f"Running 1-thread Sequential Python Apriori on {total_baskets:,} baskets...",
                "progress_pct": 45,
            },
        )
        res = mine_sequential_from_arrays(partitions, support_ratio=config.DEFAULT_SUPPORT_RATIO)
        singles_s = float(res["timings"]["count_singles"])
        pairs_s = float(res["timings"]["count_pairs"])
        reduce_s = 0.0
        rules_s = float(res["timings"]["make_rules"])
        freq_items = res["frequent_items"]
        freq_pairs = res["frequent_pairs"]
        rules = res["rules"]
        pair_checks = int(res["pair_checks"])
        thread_work = [pair_checks]
    else:
        write_status(
            args.status_file,
            {
                "stage": f"Counting frequent single products ({len(chosen)} partitions)...",
                "progress_pct": 35,
            },
        )
        t0 = time.perf_counter()
        single_counts: Counter = Counter()
        for items, _ in partitions:
            if len(items):
                u, c = np.unique(items, return_counts=True)
                for pid, cnt in zip(u.tolist(), c.tolist()):
                    single_counts[pid] += cnt
        min_count = max(2, int(math.ceil(config.DEFAULT_SUPPORT_RATIO * total_baskets)))
        freq_items = {pid: cnt for pid, cnt in single_counts.items() if cnt >= min_count}
        singles_s = time.perf_counter() - t0

        write_status(
            args.status_file,
            {
                "stage": f"Running C++ OpenMP ({args.threads} threads, schedule={args.schedule})...",
                "progress_pct": 65,
            },
        )
        all_items, all_offsets = concat_partitions(partitions)
        freq_ids = np.array(sorted(freq_items.keys()), dtype=np.int32)
        tri, twork, comp_s, red_s = count_pairs_native(
            all_items,
            all_offsets,
            freq_ids,
            num_threads=args.threads,
            schedule=args.schedule,
            chunk_size=1024,
        )
        pairs_s = float(comp_s)
        reduce_s = float(red_s)
        thread_work = [int(x) for x in twork.tolist()]
        pair_checks = sum(thread_work)

        write_status(
            args.status_file,
            {"stage": "Extracting exact pairs & association rules...", "progress_pct": 90},
        )
        t_r0 = time.perf_counter()
        freq_pairs = decode_frequent_pairs_from_tri(tri, freq_ids, min_count)
        rules = build_rules(freq_items, freq_pairs, total_baskets)
        rules_s = time.perf_counter() - t_r0

    total_s = time.perf_counter() - t_start
    top_rules = [
        {
            "ant_id": int(ant),
            "cons_id": int(cons),
            "support": int(sup),
            "confidence": round(float(conf), 4),
            "lift": round(float(lift), 2),
        }
        for ant, cons, sup, conf, lift in sorted(rules, key=lambda r: (-r[4], -r[2]))[:10]
    ]

    out = {
        "mode": args.mode,
        "num_partitions": len(chosen),
        "total_baskets": total_baskets,
        "total_items": total_items,
        "threads": 1 if args.mode == "sequential" else args.threads,
        "schedule": "single-thread" if args.mode == "sequential" else args.schedule,
        "load_s": round(load_s, 3),
        "singles_s": round(singles_s, 3),
        "pairs_s": round(pairs_s, 3),
        "reduce_s": round(reduce_s, 3),
        "rules_s": round(rules_s, 3),
        "total_s": round(total_s, 3),
        "pair_checks": pair_checks,
        "freq_items": len(freq_items),
        "freq_pairs": len(freq_pairs),
        "rules_count": len(rules),
        "thread_work": thread_work,
        "top_rules": top_rules,
    }
    write_status(args.result_file, out, critical=True)
    write_status(args.status_file, {"stage": "Completed!", "progress_pct": 100})


if __name__ == "__main__":
    main()
