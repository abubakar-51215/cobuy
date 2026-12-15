"""
One-command live Fault Tolerance Demonstration script (demo_failure.py).

Starts the CoBuy Master + 3 Workers over TCP port 5000 on all 24 real binary
partitions, kills Worker 3 mid-run (at ~35% progress), shows live heartbeat
failure detection, task reassignment to surviving workers, and verifies that
the final output matches results/baseline_full byte-for-byte.

Usage:
  python demo_failure.py
"""

import json
import subprocess
import sys
import time
from pathlib import Path

from config import CHECKPOINT_DIR, PROJECT_ROOT, RESULTS_DIR
from tests.test_equal import compare_outputs

PY = sys.executable


def main():
    port = 5050
    out_dir = RESULTS_DIR / "demo_live_recovery"
    ckpt = CHECKPOINT_DIR / "demo_failure_ckpt.json"
    if ckpt.exists():
        ckpt.unlink()

    print("=" * 70)
    print("  COBUY LIVE FAULT-TOLERANCE DEMO (24 Partitions, 9.24M Baskets)")
    print("=" * 70)
    print("[Demo] Starting Master on 127.0.0.1:5050 + 3 Workers (W1, W2, W3)...")

    m_proc = subprocess.Popen(
        [
            PY, "-m", "src.cluster.master",
            "--host", "127.0.0.1",
            "--port", str(port),
            "--out", str(out_dir),
            "--checkpoint", str(ckpt),
        ],
        cwd=str(PROJECT_ROOT),
    )
    time.sleep(0.7)

    w1 = subprocess.Popen(
        [PY, "-m", "src.cluster.worker", "--master-host", "127.0.0.1", "--master-port", str(port),
         "--worker-id", "W1_Abubakar", "--threads", "2"],
        cwd=str(PROJECT_ROOT),
    )
    w2 = subprocess.Popen(
        [PY, "-m", "src.cluster.worker", "--master-host", "127.0.0.1", "--master-port", str(port),
         "--worker-id", "W2_Ahmad", "--threads", "2"],
        cwd=str(PROJECT_ROOT),
    )
    w3 = subprocess.Popen(
        [PY, "-m", "src.cluster.worker", "--master-host", "127.0.0.1", "--master-port", str(port),
         "--worker-id", "W3_Umer", "--threads", "2"],
        cwd=str(PROJECT_ROOT),
    )

    time.sleep(2.5)
    print("\n" + "!" * 70)
    print("[Demo] KILLING Worker W3_Umer LIVE (simulating laptop crash / disconnect)!")
    print("!" * 70 + "\n", flush=True)
    w3.kill()
    w3.wait()

    m_proc.wait()
    w1.wait(timeout=10)
    w2.wait(timeout=10)

    ok, msg = compare_outputs(RESULTS_DIR / "baseline_full", out_dir)
    log = json.loads((out_dir / "run_log.json").read_text(encoding="utf-8"))
    print("\n" + "=" * 70)
    print("  LIVE DEMO VERIFICATION RESULT")
    print("=" * 70)
    print(f"Total runtime      : {log['timings_sec']['total_wall']:.2f} s")
    print(f"Failures handled   : {len(log['failures'])} -> {log['failures']}")
    print(f"Worker task counts : { {k: v['tasks_completed'] for k, v in log['workers'].items()} }")
    print(f"Correctness check  : {'PASS' if ok else 'FAIL'} — {msg}")
    if not ok:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
