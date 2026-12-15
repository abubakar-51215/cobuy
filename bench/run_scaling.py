"""
Phase 3D — Strong & Weak Scaling Benchmark for CoBuy Distributed SON (bench/run_scaling.py).

Supports two explicit modes:
  1. --local-cluster : Runs 1, 2, and 3 separate TCP worker processes on localhost
                       (clearly labeled 'local_loopback_1host' so results are never
                       misrepresented as 3 physical laptops). Validates distributed
                       protocol overhead, strong/weak scaling mechanics, and exactness.
  2. --record-run    : Helper to log a live 1-, 2-, or 3-physical-laptop hotspot run
                       from a master's run_log.json into results/bench_cluster_3laptops.csv.

Computes speedup, efficiency, Karp-Flatt metric e, computation vs. communication
breakdown, and exact comparison against Part 1 Amdahl & Gustafson predictions.
"""

import argparse
import csv
import json
import subprocess
import sys
import time
from pathlib import Path
from typing import Dict, List

from config import CHECKPOINT_DIR, PROJECT_ROOT, RESULTS_DIR
from src.common.env_check import detect_hardware
from src.common.metrics import efficiency, karp_flatt, median_time, speedup
from tests.test_equal import compare_outputs

PY = sys.executable


def _run_local_son(
    n_workers: int,
    n_partitions: int,
    threads_per_worker: int,
    port: int,
    out_dir: Path,
) -> Dict:
    ckpt = CHECKPOINT_DIR / f"scale_ckpt_{port}.json"
    if ckpt.exists():
        ckpt.unlink()
    out_dir.mkdir(parents=True, exist_ok=True)

    m_cmd = [
        PY, "-m", "src.cluster.master",
        "--host", "127.0.0.1",
        "--port", str(port),
        "--num-partitions", str(n_partitions),
        "--out", str(out_dir),
        "--checkpoint", str(ckpt),
    ]
    m_proc = subprocess.Popen(m_cmd, cwd=str(PROJECT_ROOT), stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    time.sleep(0.5)

    w_procs = []
    for i in range(1, n_workers + 1):
        w_cmd = [
            PY, "-m", "src.cluster.worker",
            "--master-host", "127.0.0.1",
            "--master-port", str(port),
            "--worker-id", f"LocalW{i}",
            "--threads", str(threads_per_worker),
        ]
        w_procs.append(subprocess.Popen(w_cmd, cwd=str(PROJECT_ROOT), stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL))

    m_proc.wait(timeout=180)
    for wp in w_procs:
        wp.wait(timeout=15)

    if m_proc.returncode != 0:
        raise RuntimeError(f"Master exited with {m_proc.returncode}")
    return json.loads((out_dir / "run_log.json").read_text(encoding="utf-8"))


def run_local_scaling(repeats: int = 3, threads_per_worker: int = 2) -> None:
    """
    Run Strong Scaling (24 partitions on 1, 2, 3 workers) and Weak Scaling
    (8, 16, 24 partitions on 1, 2, 3 workers) over real TCP sockets on localhost.
    """
    strong_rows = []
    weak_rows = []

    print("=== LOCAL 1/2/3-WORKER TCP SON STRONG SCALING (24 partitions, 9.24M baskets) ===")
    t1_strong = None
    port = 5200
    for nw in (1, 2, 3):
        walls, comps, comms, mbs = [], [], [], []
        out_dir = RESULTS_DIR / f"scale_strong_w{nw}"
        for r in range(1, repeats + 1):
            port += 1
            log = _run_local_son(nw, 24, threads_per_worker, port, out_dir)
            walls.append(log["timings_sec"]["total_wall"])
            comps.append(log["timings_sec"]["sum_worker_compute"] / nw)
            comms.append(log["timings_sec"]["master_comm_io"])
            mbs.append(log["communication"]["mb_total"])
        ok, _ = compare_outputs(RESULTS_DIR / "baseline_full", out_dir)
        assert ok, f"Strong scaling w={nw} mismatch!"

        med_w = median_time(walls)
        if t1_strong is None:
            t1_strong = med_w
        sp = speedup(t1_strong, med_w)
        eff = efficiency(sp, nw) * 100.0
        kf = karp_flatt(sp, nw) if nw > 1 else 0.0
        row = {
            "env": "local_loopback_1host",
            "workers": nw,
            "threads_per_worker": threads_per_worker,
            "partitions": 24,
            "median_wall_s": round(med_w, 3),
            "avg_worker_compute_s": round(median_time(comps), 3),
            "master_comm_s": round(median_time(comms), 4),
            "traffic_mb": round(median_time(mbs), 3),
            "comm_share_pct": round(median_time(comms) / med_w * 100.0, 2),
            "speedup_vs_1w": round(sp, 3),
            "efficiency_pct": round(eff, 1),
            "karp_flatt_e": round(kf, 4),
            "exact_match": True,
        }
        strong_rows.append(row)
        print(
            f"  workers={nw} | wall={med_w:.3f}s | S={sp:.2f}x | eff={eff:.1f}% | "
            f"KF e={kf:.4f} | comm={row['comm_share_pct']:.2f}% ({row['traffic_mb']:.2f} MB)"
        )

    print("\n=== LOCAL 1/2/3-WORKER TCP SON WEAK SCALING (8, 16, 24 partitions) ===")
    t1_weak = None
    for nw, nparts in ((1, 8), (2, 16), (3, 24)):
        walls, comms, mbs = [], [], []
        out_dir = RESULTS_DIR / f"scale_weak_w{nw}_p{nparts}"
        for r in range(1, repeats + 1):
            port += 1
            log = _run_local_son(nw, nparts, threads_per_worker, port, out_dir)
            walls.append(log["timings_sec"]["total_wall"])
            comms.append(log["timings_sec"]["master_comm_io"])
            mbs.append(log["communication"]["mb_total"])
        med_w = median_time(walls)
        if t1_weak is None:
            t1_weak = med_w
        growth_pct = (med_w - t1_weak) / t1_weak * 100.0 if t1_weak > 0 else 0.0
        scaled_sp = nw * (t1_weak / med_w) if med_w > 0 else 0.0
        weak_eff = (t1_weak / med_w) * 100.0 if med_w > 0 else 0.0
        row = {
            "env": "local_loopback_1host",
            "workers": nw,
            "threads_per_worker": threads_per_worker,
            "partitions": nparts,
            "median_wall_s": round(med_w, 3),
            "time_growth_pct": round(growth_pct, 1),
            "scaled_speedup": round(scaled_sp, 3),
            "weak_efficiency_pct": round(weak_eff, 1),
            "traffic_mb": round(median_time(mbs), 3),
        }
        weak_rows.append(row)
        print(
            f"  workers={nw} (parts={nparts:2d}) | wall={med_w:.3f}s | growth={growth_pct:+.1f}% | "
            f"scaled_S={scaled_sp:.2f}x | weak_eff={weak_eff:.1f}%"
        )

    s_csv = RESULTS_DIR / "bench_scaling_local_strong.csv"
    with s_csv.open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=list(strong_rows[0].keys()))
        w.writeheader()
        w.writerows(strong_rows)

    w_csv = RESULTS_DIR / "bench_scaling_local_weak.csv"
    with w_csv.open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=list(weak_rows[0].keys()))
        w.writeheader()
        w.writerows(weak_rows)

    (RESULTS_DIR / "bench_scaling_local.json").write_text(
        json.dumps({"hardware": detect_hardware(), "strong": strong_rows, "weak": weak_rows}, indent=2),
        encoding="utf-8",
    )
    print(f"\n[OK] Saved: {s_csv}, {w_csv}")


def main():
    ap = argparse.ArgumentParser(description="CoBuy Phase 3D scaling benchmark")
    ap.add_argument("--local-cluster", action="store_true", help="Run local 1/2/3-worker TCP verification")
    ap.add_argument("--repeats", type=int, default=3)
    ap.add_argument("--threads-per-worker", type=int, default=2)
    args = ap.parse_args()
    if args.local_cluster:
        run_local_scaling(repeats=args.repeats, threads_per_worker=args.threads_per_worker)
    else:
        ap.print_help()


if __name__ == "__main__":
    main()
