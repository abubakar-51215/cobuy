"""
Streaming CSV-to-binary-partition preprocessor for CoBuy.

Converts 2019-Oct.csv (42.4M rows, 5.28 GB) into 24 deterministic binary
partition files (part_00.npz .. part_23.npz) in two low-memory stages:
  Stage 1: Stream CSV in chunks, deterministically hash each user_session with
           64-bit blake2b, and spill (session_hash64, product_id) records into
           24 partition temp files (peak RAM < 500 MB).
  Stage 2: Sort and deduplicate each partition in vectorized NumPy to build
           CSR-style (items, offsets) arrays where every basket contains sorted
           distinct product IDs.

Also extracts product_id -> category_code mapping and exact basket-size skew
statistics (mean, median, p90, p99, max, total pair work) for downstream runs.
"""

import argparse
import csv
import hashlib
import json
import time
from collections import Counter
from pathlib import Path
from typing import Dict, List

import numpy as np
import pandas as pd

from config import (
    DEFAULT_CSV_PATH,
    DEFAULT_EVENTS,
    NUM_PARTITIONS,
    PARTITIONS_DIR,
    RESULTS_DIR,
)
from src.common.basket import compute_basket_stats
from src.common.env_check import detect_hardware

RECORD_DTYPE = np.dtype([("sid", "<u8"), ("pid", "<i4")])


def _hash_unique_sessions(unique_sessions: np.ndarray) -> np.ndarray:
    """Deterministically hash unique session strings to unsigned 64-bit integers."""
    blake2b = hashlib.blake2b
    from_bytes = int.from_bytes
    hashes = np.fromiter(
        (
            from_bytes(blake2b(str(s).encode("utf-8"), digest_size=8).digest(), "little")
            for s in unique_sessions
        ),
        dtype=np.uint64,
        count=len(unique_sessions),
    )
    return hashes


def build_partitions(
    csv_path: Path,
    out_dir: Path,
    events: List[str],
    num_partitions: int = NUM_PARTITIONS,
    chunk_size: int = 2_000_000,
    max_rows: int = 0,
) -> Dict:
    t_start = time.perf_counter()
    out_dir.mkdir(parents=True, exist_ok=True)
    RESULTS_DIR.mkdir(parents=True, exist_ok=True)

    # Clean stale temp or partition files
    for old in list(out_dir.glob("part_*.tmp")) + list(out_dir.glob("part_*.npz")):
        old.unlink()

    tmp_paths = [out_dir / f"part_{i:02d}.tmp" for i in range(num_partitions)]
    tmp_files = [p.open("wb") for p in tmp_paths]

    total_rows = 0
    selected_rows = 0
    event_counts: Counter = Counter()
    product_categories: Dict[int, str] = {}
    unique_products_set = set()

    t_stage1_start = time.perf_counter()
    try:
        read_kwargs = dict(
            usecols=["event_type", "product_id", "category_code", "user_session"],
            dtype={
                "event_type": "category",
                "product_id": "int32",
                "category_code": "string",
                "user_session": "string",
            },
            chunksize=chunk_size,
        )
        if max_rows > 0:
            read_kwargs["nrows"] = max_rows

        reader = pd.read_csv(csv_path, **read_kwargs)
        for chunk_idx, df in enumerate(reader, start=1):
            n_chunk = len(df)
            total_rows += n_chunk

            # Track exact event distribution across the file
            vc = df["event_type"].value_counts(dropna=False)
            for ev, cnt in vc.items():
                event_counts[str(ev)] += int(cnt)

            # Collect product_id -> category_code mapping (non-null only)
            cat_df = df[["product_id", "category_code"]].dropna(subset=["category_code"])
            if len(cat_df) > 0:
                cat_dedup = cat_df.drop_duplicates(subset=["product_id"])
                for pid, ccode in zip(
                    cat_dedup["product_id"].to_numpy(),
                    cat_dedup["category_code"].to_numpy(),
                ):
                    pid_i = int(pid)
                    if pid_i not in product_categories:
                        product_categories[pid_i] = str(ccode)

            # Filter selected event types and non-empty sessions
            filtered = df[df["event_type"].isin(events)].dropna(subset=["user_session"])
            if len(filtered) == 0:
                continue

            selected_rows += len(filtered)
            pids = filtered["product_id"].to_numpy(dtype=np.int32, copy=False)
            unique_products_set.update(np.unique(pids).tolist())

            # Factorize within chunk so we hash only unique session strings
            codes, uniques = pd.factorize(filtered["user_session"], sort=False)
            uniq_hashes = _hash_unique_sessions(uniques.to_numpy())
            sids = uniq_hashes[codes]
            part_ids = (sids % np.uint64(num_partitions)).astype(np.int32)

            # Group by partition ID and spill compact 12-byte records
            order = np.argsort(part_ids, kind="mergesort")
            sids_sorted = sids[order]
            pids_sorted = pids[order]
            pids_part_sorted = part_ids[order]
            bounds = np.searchsorted(pids_part_sorted, np.arange(num_partitions + 1))

            for p in range(num_partitions):
                lo = int(bounds[p])
                hi = int(bounds[p + 1])
                if hi > lo:
                    rec = np.empty(hi - lo, dtype=RECORD_DTYPE)
                    rec["sid"] = sids_sorted[lo:hi]
                    rec["pid"] = pids_sorted[lo:hi]
                    rec.tofile(tmp_files[p])

            if chunk_idx % 5 == 0:
                elapsed = time.perf_counter() - t_stage1_start
                print(
                    f"  [Stage 1] Processed {total_rows:>11,} rows "
                    f"({selected_rows:>10,} selected) in {elapsed:6.1f} s",
                    flush=True,
                )
    finally:
        for fh in tmp_files:
            fh.close()

    t_stage1 = time.perf_counter() - t_stage1_start
    print(f"  [Stage 1] Done: {total_rows:,} total rows, {selected_rows:,} selected in {t_stage1:.2f} s", flush=True)

    # Stage 2: Convert each temp file into sorted, deduplicated binary CSR partition
    t_stage2_start = time.perf_counter()
    all_lengths: List[np.ndarray] = []
    partition_summaries = []
    total_disk_bytes = 0

    for p in range(num_partitions):
        tmp_p = tmp_paths[p]
        arr = np.fromfile(tmp_p, dtype=RECORD_DTYPE)
        tmp_p.unlink()

        if len(arr) == 0:
            items = np.empty(0, dtype=np.int32)
            offsets = np.zeros(1, dtype=np.int64)
            lengths = np.empty(0, dtype=np.int64)
        else:
            arr.sort(order=("sid", "pid"))
            keep = np.empty(len(arr), dtype=bool)
            keep[0] = True
            keep[1:] = (arr["sid"][1:] != arr["sid"][:-1]) | (arr["pid"][1:] != arr["pid"][:-1])
            arr = arr[keep]

            change = np.nonzero(arr["sid"][1:] != arr["sid"][:-1])[0] + 1
            offsets = np.empty(len(change) + 2, dtype=np.int64)
            offsets[0] = 0
            offsets[1:-1] = change
            offsets[-1] = len(arr)
            items = np.ascontiguousarray(arr["pid"], dtype=np.int32)
            lengths = np.diff(offsets)

        out_p = out_dir / f"part_{p:02d}.npz"
        np.savez(out_p, items=items, offsets=offsets)
        part_bytes = out_p.stat().st_size
        total_disk_bytes += part_bytes

        p_stats = compute_basket_stats(lengths)
        p_stats["partition_id"] = p
        p_stats["file"] = out_p.name
        p_stats["size_bytes"] = part_bytes
        partition_summaries.append(p_stats)
        if len(lengths) > 0:
            all_lengths.append(lengths)

    t_stage2 = time.perf_counter() - t_stage2_start
    t_total = time.perf_counter() - t_start

    global_lengths = np.concatenate(all_lengths) if all_lengths else np.empty(0, dtype=np.int64)
    global_stats = compute_basket_stats(global_lengths)

    # Save product -> category_code mapping for category-level analysis
    cat_path = out_dir / "product_categories.json"
    cat_path.write_text(json.dumps(product_categories), encoding="utf-8")

    # Sort partition IDs by descending pair work (largest-first scheduling order)
    largest_first_order = [
        p["partition_id"]
        for p in sorted(partition_summaries, key=lambda d: (-d["total_pair_work"], d["partition_id"]))
    ]

    metadata = {
        "csv_path": str(csv_path),
        "csv_size_bytes": csv_path.stat().st_size,
        "total_csv_rows": total_rows,
        "event_counts": dict(event_counts),
        "selected_events": list(events),
        "selected_rows": selected_rows,
        "unique_products_in_baskets": len(unique_products_set),
        "products_with_category": len(product_categories),
        "unique_categories": len(set(product_categories.values())),
        "num_partitions": num_partitions,
        "total_partition_bytes": total_disk_bytes,
        "largest_first_order": largest_first_order,
        "timing_seconds": {
            "stage1_stream_hash": round(t_stage1, 3),
            "stage2_sort_dedup": round(t_stage2, 3),
            "total_preprocessing": round(t_total, 3),
        },
        "global_basket_stats": global_stats,
        "partitions": partition_summaries,
        "hardware": detect_hardware(),
    }

    meta_path = out_dir / "metadata.json"
    meta_path.write_text(json.dumps(metadata, indent=2), encoding="utf-8")

    # Save raw CSV summary in results/ for reporting and plots
    csv_out = RESULTS_DIR / "preprocessing_stats.csv"
    with csv_out.open("w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(
            [
                "partition_id",
                "num_baskets",
                "baskets_ge2",
                "pct_ge2",
                "total_items",
                "mean_size",
                "median_size",
                "p90_size",
                "p99_size",
                "max_size",
                "total_pair_work",
                "size_bytes",
            ]
        )
        for p in partition_summaries:
            w.writerow(
                [
                    p["partition_id"],
                    p["num_baskets"],
                    p["baskets_ge2"],
                    p["pct_ge2"],
                    p["total_items"],
                    p["mean"],
                    p["median"],
                    p["p90"],
                    p["p99"],
                    p["max"],
                    p["total_pair_work"],
                    p["size_bytes"],
                ]
            )

    return metadata


def main():
    ap = argparse.ArgumentParser(description="Build 24 deterministic binary partitions from 2019-Oct.csv")
    ap.add_argument("--csv", default=str(DEFAULT_CSV_PATH), help="Path to 2019-Oct.csv")
    ap.add_argument("--out", default=str(PARTITIONS_DIR), help="Output directory for partitions")
    ap.add_argument(
        "--events",
        default=",".join(DEFAULT_EVENTS),
        help="Comma-separated event types (default: view)",
    )
    ap.add_argument("--partitions", type=int, default=NUM_PARTITIONS, help="Number of partitions (default: 24)")
    ap.add_argument("--chunk-size", type=int, default=2_000_000, help="Rows per CSV chunk")
    ap.add_argument("--max-rows", type=int, default=0, help="Optional row cap for quick tests (0 = full file)")
    args = ap.parse_args()

    csv_path = Path(args.csv)
    if not csv_path.exists():
        raise FileNotFoundError(f"Dataset CSV not found: {csv_path}")

    events = [e.strip() for e in args.events.split(",") if e.strip()]
    print(f"=== COBUY PREPROCESSING ({csv_path.name}) ===")
    print(f"Events: {events} | Partitions: {args.partitions} | Chunk size: {args.chunk_size:,}")

    meta = build_partitions(
        csv_path=csv_path,
        out_dir=Path(args.out),
        events=events,
        num_partitions=args.partitions,
        chunk_size=args.chunk_size,
        max_rows=args.max_rows,
    )

    gs = meta["global_basket_stats"]
    ts = meta["timing_seconds"]
    print("\n=== PREPROCESSING COMPLETE ===")
    print(f"Total CSV rows         : {meta['total_csv_rows']:,}")
    print(f"Event breakdown        : {meta['event_counts']}")
    print(f"Selected rows ({','.join(events)}) : {meta['selected_rows']:,}")
    print(f"Unique products        : {meta['unique_products_in_baskets']:,}")
    print(f"Mapped categories      : {meta['unique_categories']:,} ({meta['products_with_category']:,} products)")
    print(f"Total baskets          : {gs['num_baskets']:,}")
    print(f"Baskets with >=2 items : {gs['baskets_ge2']:,} ({gs['pct_ge2']}%)")
    print(
        f"Basket size mean/med   : {gs['mean']:.2f} / {gs['median']:.0f} "
        f"| p90/p99/max: {gs['p90']:.0f} / {gs['p99']:.0f} / {gs['max']}"
    )
    print(f"Total raw pair checks  : {gs['total_pair_work']:,}")
    print(f"Partition disk size    : {meta['total_partition_bytes'] / (1024**2):.1f} MB (24 files)")
    print(
        f"Preprocessing time     : {ts['total_preprocessing']:.2f} s "
        f"(Stage 1: {ts['stage1_stream_hash']:.2f} s, Stage 2: {ts['stage2_sort_dedup']:.2f} s)"
    )


if __name__ == "__main__":
    main()
