"""
End-to-end distributed SON exactness and fault-tolerance test suite (tests/test_fault.py).

Runs 5 real scenarios over TCP sockets on all 24 real binary partitions (9.24M baskets)
and verifies 100% exact match against results/baseline_full:
  1. healthy_3workers     : Failure-free 3-worker SON baseline over TCP.
  2. fail_pass1           : Worker 3 crashes during Pass 1 (~25% progress).
  3. fail_pass2           : Worker 2 crashes during Pass 2 (~75% progress).
  4. late_duplicate       : Worker 3 pauses past the 6 s heartbeat timeout and sends
                            a late duplicate result (must be ignored, zero double-count).
  5. master_checkpoint    : Master is killed mid-run and restarted with --resume.

Saves real measured detection times, recovery overhead, and pass/fail flags to
results/bench_fault_tolerance.csv.
"""

import csv
import json
import subprocess
import sys
import time
from pathlib import Path
from typing import Dict, List

from config import CHECKPOINT_DIR, PARTITIONS_DIR, PROJECT_ROOT, RESULTS_DIR
from tests.test_equal import compare_outputs

PY = sys.executable


def _run_cluster_scenario(
    name: str,
    port: int,
    out_dir: Path,
    worker_args_list: List[List[str]],
    timeout_sec: float = 6.0,
    master_kill_after_s: float = 0.0,
) -> Dict:
    ckpt = CHECKPOINT_DIR / f"ckpt_{name}.json"
    if ckpt.exists():
        ckpt.unlink()
    out_dir.mkdir(parents=True, exist_ok=True)

    master_cmd = [
        PY, "-m", "src.cluster.master",
        "--host", "127.0.0.1",
        "--port", str(port),
        "--out", str(out_dir),
        "--timeout", str(timeout_sec),
        "--checkpoint", str(ckpt),
    ]

    t0 = time.perf_counter()
    m_proc = subprocess.Popen(master_cmd, cwd=str(PROJECT_ROOT), stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    time.sleep(0.6)

    w_procs = []
    for w_extra in worker_args_list:
        w_cmd = [
            PY, "-m", "src.cluster.worker",
            "--master-host", "127.0.0.1",
            "--master-port", str(port),
            "--threads", "2",
        ] + w_extra
        w_procs.append(subprocess.Popen(w_cmd, cwd=str(PROJECT_ROOT), stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True))

    if master_kill_after_s > 0:
        time.sleep(master_kill_after_s)
        m_proc.terminate()
        try:
            m_proc.wait(timeout=3)
        except subprocess.TimeoutExpired:
            m_proc.kill()
        for wp in w_procs:
            try:
                wp.wait(timeout=3)
            except subprocess.TimeoutExpired:
                wp.kill()

        # Restart master with --resume and fresh workers
        resume_cmd = master_cmd + ["--resume"]
        m_proc = subprocess.Popen(resume_cmd, cwd=str(PROJECT_ROOT), stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
        time.sleep(0.6)
        w_procs = []
        for idx in range(1, 4):
            w_cmd = [
                PY, "-m", "src.cluster.worker",
                "--master-host", "127.0.0.1",
                "--master-port", str(port),
                "--worker-id", f"W{idx}_resumed",
                "--threads", "2",
            ]
            w_procs.append(subprocess.Popen(w_cmd, cwd=str(PROJECT_ROOT), stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True))

    m_out, _ = m_proc.communicate(timeout=180)
    for wp in w_procs:
        try:
            wp.communicate(timeout=15)
        except subprocess.TimeoutExpired:
            wp.kill()

    wall_s = time.perf_counter() - t0
    if m_proc.returncode != 0:
        raise RuntimeError(f"Scenario {name} master failed (rc={m_proc.returncode}):\n{m_out}")

    ok, msg = compare_outputs(RESULTS_DIR / "baseline_full", out_dir)
    if not ok:
        raise AssertionError(f"Scenario {name} output mismatch: {msg}")

    run_log = json.loads((out_dir / "run_log.json").read_text(encoding="utf-8"))
    run_log["scenario_wall_s"] = round(wall_s, 4)
    run_log["exact_match_msg"] = msg
    return run_log


def main():
    ref_dir = RESULTS_DIR / "baseline_full"
    if not (ref_dir / "rules.csv").exists():
        raise FileNotFoundError("Run Phase 2B sequential baseline first (results/baseline_full missing).")

    scenarios = [
        (
            "healthy_3workers",
            5101,
            [
                ["--worker-id", "W1_Abubakar"],
                ["--worker-id", "W2_Ahmad"],
                ["--worker-id", "W3_Umer"],
            ],
            6.0,
            0.0,
        ),
        (
            "fail_pass1",
            5102,
            [
                ["--worker-id", "W1_Abubakar"],
                ["--worker-id", "W2_Ahmad"],
                ["--worker-id", "W3_Umer", "--fail-after-tasks", "3"],
            ],
            6.0,
            0.0,
        ),
        (
            "fail_pass2",
            5103,
            [
                ["--worker-id", "W1_Abubakar"],
                ["--worker-id", "W2_Ahmad", "--fail-after-tasks", "11"],
                ["--worker-id", "W3_Umer"],
            ],
            6.0,
            0.0,
        ),
        (
            "late_duplicate",
            5104,
            [
                ["--worker-id", "W1_Abubakar"],
                ["--worker-id", "W2_Ahmad"],
                ["--worker-id", "W3_Umer", "--delay-on-task", "2", "--delay-sec", "7.5"],
            ],
            6.0,
            0.0,
        ),
        (
            "master_checkpoint_resume",
            5105,
            [
                ["--worker-id", "W1_Abubakar"],
                ["--worker-id", "W2_Ahmad"],
                ["--worker-id", "W3_Umer"],
            ],
            6.0,
            3.5,
        ),
    ]

    results = []
    healthy_wall = None

    print("=== COBUY DISTRIBUTED SON & FAULT-TOLERANCE SUITE (9.24M BASKETS) ===")
    for name, port, w_args, timeout_s, kill_m_s in scenarios:
        print(f"\n--- Running scenario: {name} (port {port}) ---", flush=True)
        out_dir = RESULTS_DIR / f"fault_{name}"
        log = _run_cluster_scenario(name, port, out_dir, w_args, timeout_s, kill_m_s)
        wall = log["scenario_wall_s"]
        if healthy_wall is None:
            healthy_wall = wall
        overhead_pct = ((wall - healthy_wall) / healthy_wall * 100.0) if healthy_wall > 0 else 0.0
        n_fail = len(log["failures"])
        dups = log["duplicates_ignored"]
        det_s = log["failures"][0]["time_since_last_hb_s"] if log["failures"] else 0.0
        resumed = log.get("resumed_from_done_tasks", 0)

        row = {
            "scenario": name,
            "wall_s": round(wall, 3),
            "overhead_vs_healthy_pct": round(overhead_pct, 2),
            "failures_detected": n_fail,
            "detection_time_s": round(det_s, 3),
            "duplicates_ignored": dups,
            "resumed_done_tasks": resumed,
            "traffic_mb": log["communication"]["mb_total"],
            "comm_share_pct": log["communication"]["comm_share_pct"],
            "exact_match": True,
        }
        results.append(row)
        print(
            f"[PASS] {name:25s} | wall={wall:6.2f}s | overhead={overhead_pct:+6.1f}% | "
            f"failures={n_fail} | detect={det_s:.2f}s | dups_ignored={dups} | "
            f"resumed={resumed} | traffic={row['traffic_mb']:.2f} MB | {log['exact_match_msg']}"
        )

    csv_path = RESULTS_DIR / "bench_fault_tolerance.csv"
    with csv_path.open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=list(results[0].keys()))
        w.writeheader()
        w.writerows(results)
    (RESULTS_DIR / "bench_fault_tolerance.json").write_text(json.dumps(results, indent=2), encoding="utf-8")
    print(f"\n[ALL 5 SCENARIOS PASSED] Saved: {csv_path}")


if __name__ == "__main__":
    main()
