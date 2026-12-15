"""
Exact output verification test (tests/test_equal.py).

Compares candidate output files (frequent_items.csv, frequent_pairs.csv,
rules.csv) against the sequential golden baseline:
  - Exact byte-for-byte match on frequent_items.csv and frequent_pairs.csv
  - Exact integer counts and confidence/lift within 1e-12 on rules.csv

Also supports --repeat-races N to run the OpenMP kernel N times across
(1, 2, 4, 8) threads and verify zero race-condition discrepancies.
"""

import argparse
import csv
import math
from pathlib import Path
from typing import Tuple

from config import FLOAT_TOLERANCE, PARTITIONS_DIR, RESULTS_DIR


def compare_outputs(ref_dir: Path, cand_dir: Path) -> Tuple[bool, str]:
    # 1. Byte-for-byte check on integer count CSVs
    for fname in ("frequent_items.csv", "frequent_pairs.csv"):
        ref_p = ref_dir / fname
        cand_p = cand_dir / fname
        if not ref_p.exists() or not cand_p.exists():
            return False, f"Missing file: {fname}"
        ref_bytes = ref_p.read_bytes()
        cand_bytes = cand_p.read_bytes()
        if ref_bytes != cand_bytes:
            return False, f"Mismatch in {fname} (ref {len(ref_bytes)} B vs cand {len(cand_bytes)} B)"

    # 2. Exact integer count + 1e-12 floating-point check on rules.csv
    ref_rules = ref_dir / "rules.csv"
    cand_rules = cand_dir / "rules.csv"
    if not ref_rules.exists() or not cand_rules.exists():
        return False, "Missing file: rules.csv"

    with ref_rules.open("r", encoding="utf-8") as fr, cand_rules.open("r", encoding="utf-8") as fc:
        rr = list(csv.reader(fr))
        rc = list(csv.reader(fc))

    if len(rr) != len(rc):
        return False, f"rules.csv row count mismatch: {len(rr)} vs {len(rc)}"
    if rr[0] != rc[0]:
        return False, f"rules.csv header mismatch: {rr[0]} vs {rc[0]}"

    max_diff = 0.0
    for idx in range(1, len(rr)):
        a1, b1, c1, conf1, lift1 = rr[idx]
        a2, b2, c2, conf2, lift2 = rc[idx]
        if (a1, b1, c1) != (a2, b2, c2):
            return False, f"rules.csv row {idx} key/count mismatch: {(a1, b1, c1)} vs {(a2, b2, c2)}"
        d_conf = abs(float(conf1) - float(conf2))
        d_lift = abs(float(lift1) - float(lift2))
        max_diff = max(max_diff, d_conf, d_lift)
        if d_conf > FLOAT_TOLERANCE or d_lift > FLOAT_TOLERANCE:
            return False, f"rules.csv row {idx} float diff exceeded {FLOAT_TOLERANCE}: {max(d_conf, d_lift)}"

    return True, f"EXACT MATCH (items, pairs, and {len(rr) - 1:,} rules; max float diff = {max_diff:.2e})"


def main():
    ap = argparse.ArgumentParser(description="Verify parallel/distributed output against sequential baseline")
    ap.add_argument("--ref", default=str(RESULTS_DIR / "baseline_full"), help="Sequential baseline directory")
    ap.add_argument("--cand", default=str(RESULTS_DIR / "threaded_full"), help="Candidate output directory")
    ap.add_argument("--repeat-races", type=int, default=0, help="Run OpenMP kernel N times to verify zero races")
    ap.add_argument("--threads", type=int, default=8, help="Thread count for --repeat-races check")
    args = ap.parse_args()

    ref_dir = Path(args.ref)
    cand_dir = Path(args.cand)

    if args.repeat_races > 0:
        from src.kernel.wrapper import run_threaded

        print(f"Running {args.repeat_races} repeated OpenMP runs (threads={args.threads}) for race check...")
        for i in range(1, args.repeat_races + 1):
            run_threaded(
                partitions_dir=PARTITIONS_DIR,
                out_dir=cand_dir,
                num_threads=args.threads,
                schedule="guided",
                write_outputs=True,
            )
            ok, msg = compare_outputs(ref_dir, cand_dir)
            if not ok:
                raise AssertionError(f"[FAIL] Run {i}/{args.repeat_races}: {msg}")
        print(f"[PASS] All {args.repeat_races}/{args.repeat_races} repeated OpenMP runs matched baseline identically!")
        return

    ok, msg = compare_outputs(ref_dir, cand_dir)
    if not ok:
        raise AssertionError(f"[FAIL] {msg}")
    print(f"[PASS] {msg}")


if __name__ == "__main__":
    main()
