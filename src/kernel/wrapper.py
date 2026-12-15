"""
Python ctypes wrapper and shared-memory OpenMP runner for count_pairs.cpp.

Loads count_pairs.dll (Windows) or libcount_pairs.so (Linux), binds all native
OpenMP functions, and provides a full single-node multi-threaded mining runner
that reads the exact same 24 binary partitions as src/baseline/sequential.py.
"""

import argparse
import ctypes
import json
import math
import os
import platform
import shutil
import time
from collections import Counter
from pathlib import Path
from typing import Dict, List, Tuple

import numpy as np

from config import (
    DEFAULT_BASKET_CAP,
    DEFAULT_DYNAMIC_CHUNK,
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

SCHEDULE_MAP = {
    "static": 0,
    "dynamic": 1,
    "guided": 2,
}

_LIB_CACHE = None
_DLL_DIR_HANDLES = []


def load_kernel_library() -> ctypes.CDLL:
    """Load the compiled OpenMP shared library once and configure ctypes signatures."""
    global _LIB_CACHE
    if _LIB_CACHE is not None:
        return _LIB_CACHE

    kernel_dir = Path(__file__).resolve().parent
    is_windows = platform.system() == "Windows"
    lib_path = kernel_dir / ("count_pairs.dll" if is_windows else "libcount_pairs.so")
    if not lib_path.exists():
        hint = "src\\kernel\\build.bat" if is_windows else "src/kernel/build.sh"
        raise FileNotFoundError(f"Compiled OpenMP kernel not found: {lib_path}. Run {hint} first.")

    # On Windows, ensure MinGW-w64 runtime directory (libgomp-1.dll) is on the DLL search path
    if is_windows and hasattr(os, "add_dll_directory"):
        _DLL_DIR_HANDLES.append(os.add_dll_directory(str(kernel_dir)))
        gpp = shutil.which("g++")
        if gpp:
            _DLL_DIR_HANDLES.append(os.add_dll_directory(str(Path(gpp).parent)))

    lib = ctypes.CDLL(str(lib_path))

    c_i32_p = ctypes.POINTER(ctypes.c_int32)
    c_i64_p = ctypes.POINTER(ctypes.c_int64)
    c_dbl_p = ctypes.POINTER(ctypes.c_double)

    lib.count_pairs_omp.argtypes = [
        c_i32_p, c_i64_p, ctypes.c_int64,
        c_i32_p, ctypes.c_int32,
        ctypes.c_int32, ctypes.c_int32, ctypes.c_int32,
        c_i32_p, c_i64_p, c_dbl_p, c_dbl_p,
    ]
    lib.count_pairs_omp.restype = ctypes.c_int32

    lib.count_candidates_omp.argtypes = [
        c_i32_p, c_i64_p, ctypes.c_int64,
        c_i32_p, ctypes.c_int32,
        c_i32_p, ctypes.c_int32,
        ctypes.c_int32,
        c_i32_p, c_dbl_p,
    ]
    lib.count_candidates_omp.restype = ctypes.c_int32

    lib.count_pairs_racy_omp.argtypes = [
        c_i32_p, c_i64_p, ctypes.c_int64,
        c_i32_p, ctypes.c_int32,
        ctypes.c_int32,
        c_i32_p, c_dbl_p,
    ]
    lib.count_pairs_racy_omp.restype = ctypes.c_int32

    lib.bench_false_sharing_omp.argtypes = [
        c_i32_p, c_i64_p, ctypes.c_int64,
        c_i32_p, ctypes.c_int32,
        ctypes.c_int32, ctypes.c_int32, ctypes.c_int32,
        c_dbl_p,
    ]
    lib.bench_false_sharing_omp.restype = ctypes.c_int64

    lib.count_pairs_pcy_omp.argtypes = [
        c_i32_p, c_i64_p, ctypes.c_int64,
        c_i32_p, ctypes.c_int32,
        ctypes.c_int32, ctypes.c_int32, ctypes.c_int32,
        c_i32_p, c_i64_p, c_dbl_p, c_dbl_p,
    ]
    lib.count_pairs_pcy_omp.restype = ctypes.c_int32

    _LIB_CACHE = lib
    return lib


def concat_partitions(partitions: List[Tuple[np.ndarray, np.ndarray]]) -> Tuple[np.ndarray, np.ndarray]:
    """Combine multiple (items, offsets) partitions into one contiguous CSR view."""
    if len(partitions) == 1:
        return partitions[0]
    items_parts = []
    offsets_parts = [np.zeros(1, dtype=np.int64)]
    running = 0
    for items, offsets in partitions:
        if len(offsets) > 1:
            items_parts.append(items)
            offsets_parts.append(offsets[1:] + running)
            running += len(items)
    all_items = np.ascontiguousarray(np.concatenate(items_parts), dtype=np.int32) if items_parts else np.empty(0, dtype=np.int32)
    all_offsets = np.ascontiguousarray(np.concatenate(offsets_parts), dtype=np.int64)
    return all_items, all_offsets


def decode_frequent_pairs_from_tri(
    tri: np.ndarray,
    freq_ids: np.ndarray,
    min_count: int,
) -> Dict[Tuple[int, int], int]:
    """Extract all pairs with count >= min_count from a flat upper-triangular int32 array."""
    m = len(freq_ids)
    frequent_pairs: Dict[Tuple[int, int], int] = {}
    nz = np.nonzero(tri >= min_count)[0]
    if len(nz) == 0:
        return frequent_pairs
    i_arr = np.arange(m, dtype=np.int64)
    row_starts = i_arr * (2 * m - i_arr - 1) // 2
    rows = np.searchsorted(row_starts, nz, side="right") - 1
    cols = rows + 1 + (nz - row_starts[rows])
    counts = tri[nz]
    for i, j, cnt in zip(rows.tolist(), cols.tolist(), counts.tolist()):
        frequent_pairs[(int(freq_ids[i]), int(freq_ids[j]))] = int(cnt)
    return frequent_pairs


def count_pairs_native(
    items: np.ndarray,
    offsets: np.ndarray,
    freq_ids: np.ndarray,
    num_threads: int = 4,
    schedule: str = "guided",
    chunk_size: int = DEFAULT_DYNAMIC_CHUNK,
) -> Tuple[np.ndarray, np.ndarray, float, float]:
    """Call C++ count_pairs_omp and return (tri, thread_work, compute_sec, reduce_sec)."""
    lib = load_kernel_library()
    items = np.ascontiguousarray(items, dtype=np.int32)
    offsets = np.ascontiguousarray(offsets, dtype=np.int64)
    freq_ids = np.ascontiguousarray(freq_ids, dtype=np.int32)
    n_baskets = max(0, len(offsets) - 1)
    m = len(freq_ids)
    tri_size = m * (m - 1) // 2
    out_tri = np.zeros(tri_size, dtype=np.int32)
    thread_work = np.zeros(max(1, num_threads), dtype=np.int64)
    comp_sec = ctypes.c_double(0.0)
    red_sec = ctypes.c_double(0.0)

    sched_code = SCHEDULE_MAP.get(schedule.lower(), 2)
    lib.count_pairs_omp(
        items.ctypes.data_as(ctypes.POINTER(ctypes.c_int32)),
        offsets.ctypes.data_as(ctypes.POINTER(ctypes.c_int64)),
        ctypes.c_int64(n_baskets),
        freq_ids.ctypes.data_as(ctypes.POINTER(ctypes.c_int32)),
        ctypes.c_int32(m),
        ctypes.c_int32(num_threads),
        ctypes.c_int32(sched_code),
        ctypes.c_int32(chunk_size),
        out_tri.ctypes.data_as(ctypes.POINTER(ctypes.c_int32)),
        thread_work.ctypes.data_as(ctypes.POINTER(ctypes.c_int64)),
        ctypes.byref(comp_sec),
        ctypes.byref(red_sec),
    )
    return out_tri, thread_work, comp_sec.value, red_sec.value


def count_candidates_native(
    items: np.ndarray,
    offsets: np.ndarray,
    cand_pairs: List[Tuple[int, int]],
    num_threads: int = 4,
) -> Tuple[np.ndarray, float]:
    """Call C++ count_candidates_omp for SON Pass 2 exact counting of candidate pairs."""
    if not cand_pairs:
        return np.empty(0, dtype=np.int32), 0.0
    lib = load_kernel_library()
    items = np.ascontiguousarray(items, dtype=np.int32)
    offsets = np.ascontiguousarray(offsets, dtype=np.int64)
    n_baskets = max(0, len(offsets) - 1)

    cand_item_set = sorted({pid for pair in cand_pairs for pid in pair})
    cand_items = np.ascontiguousarray(cand_item_set, dtype=np.int32)
    id_to_idx = {pid: idx for idx, pid in enumerate(cand_item_set)}
    m_cand = len(cand_items)
    tri_size = m_cand * (m_cand - 1) // 2

    pair_to_cid = np.full(tri_size, -1, dtype=np.int32)
    for cid, (a, b) in enumerate(cand_pairs):
        ia, ib = id_to_idx[a], id_to_idx[b]
        if ia > ib:
            ia, ib = ib, ia
        flat = ia * (2 * m_cand - ia - 1) // 2 + (ib - ia - 1)
        pair_to_cid[flat] = cid

    out_counts = np.zeros(len(cand_pairs), dtype=np.int32)
    comp_sec = ctypes.c_double(0.0)
    lib.count_candidates_omp(
        items.ctypes.data_as(ctypes.POINTER(ctypes.c_int32)),
        offsets.ctypes.data_as(ctypes.POINTER(ctypes.c_int64)),
        ctypes.c_int64(n_baskets),
        cand_items.ctypes.data_as(ctypes.POINTER(ctypes.c_int32)),
        ctypes.c_int32(m_cand),
        pair_to_cid.ctypes.data_as(ctypes.POINTER(ctypes.c_int32)),
        ctypes.c_int32(len(cand_pairs)),
        ctypes.c_int32(num_threads),
        out_counts.ctypes.data_as(ctypes.POINTER(ctypes.c_int32)),
        ctypes.byref(comp_sec),
    )
    return out_counts, comp_sec.value


def count_pairs_racy_native(
    items: np.ndarray,
    offsets: np.ndarray,
    freq_ids: np.ndarray,
    num_threads: int = 8,
) -> Tuple[np.ndarray, float]:
    """Call C++ deliberate race-condition kernel (Phase 2E)."""
    lib = load_kernel_library()
    items = np.ascontiguousarray(items, dtype=np.int32)
    offsets = np.ascontiguousarray(offsets, dtype=np.int64)
    freq_ids = np.ascontiguousarray(freq_ids, dtype=np.int32)
    n_baskets = max(0, len(offsets) - 1)
    m = len(freq_ids)
    out_tri = np.zeros(m * (m - 1) // 2, dtype=np.int32)
    comp_sec = ctypes.c_double(0.0)
    lib.count_pairs_racy_omp(
        items.ctypes.data_as(ctypes.POINTER(ctypes.c_int32)),
        offsets.ctypes.data_as(ctypes.POINTER(ctypes.c_int64)),
        ctypes.c_int64(n_baskets),
        freq_ids.ctypes.data_as(ctypes.POINTER(ctypes.c_int32)),
        ctypes.c_int32(m),
        ctypes.c_int32(num_threads),
        out_tri.ctypes.data_as(ctypes.POINTER(ctypes.c_int32)),
        ctypes.byref(comp_sec),
    )
    return out_tri, comp_sec.value


def bench_false_sharing_native(
    items: np.ndarray,
    offsets: np.ndarray,
    freq_ids: np.ndarray,
    num_threads: int = 4,
    padded: bool = False,
    repeats: int = 5,
) -> Tuple[int, float]:
    """Call C++ false-sharing benchmark (Phase 2E)."""
    lib = load_kernel_library()
    items = np.ascontiguousarray(items, dtype=np.int32)
    offsets = np.ascontiguousarray(offsets, dtype=np.int64)
    freq_ids = np.ascontiguousarray(freq_ids, dtype=np.int32)
    n_baskets = max(0, len(offsets) - 1)
    elapsed = ctypes.c_double(0.0)
    total_pairs = lib.bench_false_sharing_omp(
        items.ctypes.data_as(ctypes.POINTER(ctypes.c_int32)),
        offsets.ctypes.data_as(ctypes.POINTER(ctypes.c_int64)),
        ctypes.c_int64(n_baskets),
        freq_ids.ctypes.data_as(ctypes.POINTER(ctypes.c_int32)),
        ctypes.c_int32(len(freq_ids)),
        ctypes.c_int32(num_threads),
        ctypes.c_int32(1 if padded else 0),
        ctypes.c_int32(repeats),
        ctypes.byref(elapsed),
    )
    return int(total_pairs), elapsed.value


def count_pairs_pcy_native(
    items: np.ndarray,
    offsets: np.ndarray,
    freq_ids: np.ndarray,
    min_count: int,
    num_buckets: int = 2_000_000,
    num_threads: int = 4,
) -> Tuple[np.ndarray, Dict[str, int], float, float]:
    """Call C++ PCY Pass-1 hash-bucket filter + exact counting kernel."""
    lib = load_kernel_library()
    items = np.ascontiguousarray(items, dtype=np.int32)
    offsets = np.ascontiguousarray(offsets, dtype=np.int64)
    freq_ids = np.ascontiguousarray(freq_ids, dtype=np.int32)
    n_baskets = max(0, len(offsets) - 1)
    m = len(freq_ids)
    out_tri = np.zeros(m * (m - 1) // 2, dtype=np.int32)
    stats_arr = np.zeros(3, dtype=np.int64)
    bucket_sec = ctypes.c_double(0.0)
    count_sec = ctypes.c_double(0.0)
    lib.count_pairs_pcy_omp(
        items.ctypes.data_as(ctypes.POINTER(ctypes.c_int32)),
        offsets.ctypes.data_as(ctypes.POINTER(ctypes.c_int64)),
        ctypes.c_int64(n_baskets),
        freq_ids.ctypes.data_as(ctypes.POINTER(ctypes.c_int32)),
        ctypes.c_int32(m),
        ctypes.c_int32(min_count),
        ctypes.c_int32(num_buckets),
        ctypes.c_int32(num_threads),
        out_tri.ctypes.data_as(ctypes.POINTER(ctypes.c_int32)),
        stats_arr.ctypes.data_as(ctypes.POINTER(ctypes.c_int64)),
        ctypes.byref(bucket_sec),
        ctypes.byref(count_sec),
    )
    pcy_stats = {
        "total_pairs_checked": int(stats_arr[0]),
        "pairs_pruned_by_pcy": int(stats_arr[1]),
        "frequent_buckets": int(stats_arr[2]),
        "num_buckets": int(num_buckets),
    }
    return out_tri, pcy_stats, bucket_sec.value, count_sec.value


def run_threaded(
    partitions_dir: Path,
    out_dir: Path,
    num_threads: int = 4,
    schedule: str = "guided",
    chunk_size: int = DEFAULT_DYNAMIC_CHUNK,
    support_ratio: float = DEFAULT_SUPPORT_RATIO,
    min_support_count: int = 0,
    num_partitions: int = 0,
    basket_cap: int = DEFAULT_BASKET_CAP,
    write_outputs: bool = True,
) -> Dict:
    t_all = time.perf_counter()

    # Load binary partitions
    t0 = time.perf_counter()
    paths = list_partition_paths(partitions_dir, limit=num_partitions)
    if not paths:
        raise FileNotFoundError(f"No part_*.npz files found in {partitions_dir}")
    partitions = [load_partition(p, basket_cap=basket_cap) for p in paths]
    all_items, all_offsets = concat_partitions(partitions)
    t_load = time.perf_counter() - t0

    total_baskets = max(0, len(all_offsets) - 1)
    min_count = int(min_support_count) if min_support_count > 0 else max(2, int(math.ceil(support_ratio * total_baskets)))

    # Stage 1: Count singles
    t0 = time.perf_counter()
    uniq_ids, counts = np.unique(all_items, return_counts=True)
    mask = counts >= min_count
    freq_ids = np.ascontiguousarray(uniq_ids[mask], dtype=np.int32)
    freq_counts = counts[mask]
    frequent_items = {int(pid): int(cnt) for pid, cnt in zip(freq_ids.tolist(), freq_counts.tolist())}
    t_singles = time.perf_counter() - t0

    # Stage 2: OpenMP C++ pair counting hotspot
    t0 = time.perf_counter()
    tri, thread_work, kernel_comp_sec, kernel_red_sec = count_pairs_native(
        items=all_items,
        offsets=all_offsets,
        freq_ids=freq_ids,
        num_threads=num_threads,
        schedule=schedule,
        chunk_size=chunk_size,
    )
    frequent_pairs = decode_frequent_pairs_from_tri(tri, freq_ids, min_count)
    t_pairs_total = time.perf_counter() - t0

    # Stage 3: Build rules
    t0 = time.perf_counter()
    rules = build_rules(frequent_items, frequent_pairs, total_baskets)
    t_rules = time.perf_counter() - t0

    # Stage 4: Write canonical outputs
    t_write = 0.0
    if write_outputs:
        t0 = time.perf_counter()
        out_dir.mkdir(parents=True, exist_ok=True)
        write_frequent_items_csv(out_dir / "frequent_items.csv", frequent_items)
        write_frequent_pairs_csv(out_dir / "frequent_pairs.csv", frequent_pairs)
        write_rules_csv(out_dir / "rules.csv", rules)
        t_write = time.perf_counter() - t0

    t_total = time.perf_counter() - t_all
    summary = {
        "mode": "openmp_cpp",
        "num_threads": num_threads,
        "schedule": schedule,
        "chunk_size": chunk_size,
        "partitions_used": len(paths),
        "basket_cap": basket_cap,
        "total_baskets": total_baskets,
        "support_ratio": support_ratio,
        "min_support_count": min_count,
        "frequent_items_count": len(frequent_items),
        "frequent_pairs_count": len(frequent_pairs),
        "rules_count": len(rules),
        "pair_checks_total": int(np.sum(thread_work)),
        "pair_checks_per_thread": [int(x) for x in thread_work.tolist()],
        "timings_sec": {
            "load_partitions": round(t_load, 4),
            "count_singles": round(t_singles, 4),
            "kernel_compute": round(kernel_comp_sec, 4),
            "kernel_reduce": round(kernel_red_sec, 4),
            "count_pairs_total": round(t_pairs_total, 4),
            "make_rules": round(t_rules, 4),
            "write_output": round(t_write, 4),
            "total": round(t_total, 4),
        },
        "hardware": detect_hardware(),
    }
    if write_outputs:
        (out_dir / "run_log.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
    return summary


def main():
    ap = argparse.ArgumentParser(description="CoBuy C++ OpenMP shared-memory runner")
    ap.add_argument("--partitions-dir", default=str(PARTITIONS_DIR))
    ap.add_argument("--out", default=str(RESULTS_DIR / "threaded_full"))
    ap.add_argument("--threads", type=int, default=4)
    ap.add_argument("--schedule", choices=["static", "dynamic", "guided"], default="guided")
    ap.add_argument("--chunk-size", type=int, default=DEFAULT_DYNAMIC_CHUNK)
    ap.add_argument("--support", type=float, default=DEFAULT_SUPPORT_RATIO)
    ap.add_argument("--num-partitions", type=int, default=0)
    ap.add_argument("--basket-cap", type=int, default=DEFAULT_BASKET_CAP)
    args = ap.parse_args()

    s = run_threaded(
        partitions_dir=Path(args.partitions_dir),
        out_dir=Path(args.out),
        num_threads=args.threads,
        schedule=args.schedule,
        chunk_size=args.chunk_size,
        support_ratio=args.support,
        num_partitions=args.num_partitions,
        basket_cap=args.basket_cap,
    )
    t = s["timings_sec"]
    print(f"=== COBUY OPENMP RUN COMPLETE (threads={s['num_threads']}, schedule={s['schedule']}) ===")
    print(f"Frequent items / pairs / rules : {s['frequent_items_count']:,} / {s['frequent_pairs_count']:,} / {s['rules_count']:,}")
    print(f"Total pair checks              : {s['pair_checks_total']:,}")
    print(f"Kernel compute / reduce        : {t['kernel_compute']:.4f} s / {t['kernel_reduce']:.4f} s")
    print(f"Total wall-clock time          : {t['total']:.4f} s")
    print(f"Work per thread                : {s['pair_checks_per_thread']}")


if __name__ == "__main__":
    main()
