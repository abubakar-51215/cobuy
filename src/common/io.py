"""
I/O helpers for CoBuy binary partitions and canonical CSV result files.
"""

import csv
import json
from pathlib import Path
from typing import Dict, Iterable, List, Tuple

import numpy as np


def load_partition(part_path: Path, basket_cap: int = 0) -> Tuple[np.ndarray, np.ndarray]:
    """
    Load one binary partition (.npz) returning (items, offsets):
      - items:   int32 array of distinct sorted product IDs concatenated across baskets
      - offsets: int64 array of length (n_baskets + 1); basket i is items[offsets[i]:offsets[i+1]]

    If basket_cap > 0, each basket is deterministically capped to its first basket_cap
    sorted product IDs (applied identically in sequential and parallel runs when enabled).
    """
    with np.load(part_path) as data:
        items = np.ascontiguousarray(data["items"], dtype=np.int32)
        offsets = np.ascontiguousarray(data["offsets"], dtype=np.int64)

    if basket_cap > 0 and len(offsets) > 1:
        lengths = np.diff(offsets)
        if np.any(lengths > basket_cap):
            capped_slices = []
            new_offsets = np.empty(len(offsets), dtype=np.int64)
            new_offsets[0] = 0
            pos = 0
            for i in range(len(lengths)):
                start = offsets[i]
                take = min(int(lengths[i]), basket_cap)
                capped_slices.append(items[start : start + take])
                pos += take
                new_offsets[i + 1] = pos
            items = np.ascontiguousarray(np.concatenate(capped_slices), dtype=np.int32)
            offsets = new_offsets

    return items, offsets


def list_partition_paths(partitions_dir: Path, limit: int = 0) -> List[Path]:
    """Return sorted partition paths (part_00.npz .. part_23.npz)."""
    paths = sorted(Path(partitions_dir).glob("part_*.npz"))
    if limit > 0:
        paths = paths[:limit]
    return paths


def load_metadata(partitions_dir: Path) -> Dict:
    meta_path = Path(partitions_dir) / "metadata.json"
    return json.loads(meta_path.read_text(encoding="utf-8"))


def write_frequent_items_csv(out_path: Path, frequent_items: Dict[int, int]) -> None:
    """Write frequent single items in canonical order (count desc, product_id asc)."""
    out_path.parent.mkdir(parents=True, exist_ok=True)
    rows = sorted(frequent_items.items(), key=lambda kv: (-kv[1], kv[0]))
    with out_path.open("w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["product_id", "support_count"])
        for pid, cnt in rows:
            w.writerow([int(pid), int(cnt)])


def write_frequent_pairs_csv(out_path: Path, frequent_pairs: Dict[Tuple[int, int], int]) -> None:
    """Write frequent pairs in canonical order (count desc, item_a asc, item_b asc)."""
    out_path.parent.mkdir(parents=True, exist_ok=True)
    rows = sorted(frequent_pairs.items(), key=lambda kv: (-kv[1], kv[0][0], kv[0][1]))
    with out_path.open("w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["item_a", "item_b", "support_count"])
        for (a, b), cnt in rows:
            w.writerow([int(a), int(b), int(cnt)])


def write_rules_csv(
    out_path: Path,
    rules: Iterable[Tuple[int, int, int, float, float]],
) -> None:
    """Write association rules (A -> B) in canonical order."""
    out_path.parent.mkdir(parents=True, exist_ok=True)
    sorted_rules = sorted(rules, key=lambda r: (-r[2], r[0], r[1]))
    with out_path.open("w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["antecedent", "consequent", "support_count", "confidence", "lift"])
        for x, y, cnt, conf, lift in sorted_rules:
            w.writerow([int(x), int(y), int(cnt), f"{conf:.12f}", f"{lift:.12f}"])


def build_rules(
    single_counts: Dict[int, int],
    frequent_pairs: Dict[Tuple[int, int], int],
    total_baskets: int,
) -> List[Tuple[int, int, int, float, float]]:
    """Compute exact association rules (A -> B and B -> A) from exact integer counts."""
    rules: List[Tuple[int, int, int, float, float]] = []
    if total_baskets <= 0:
        return rules
    for (a, b), cnt in frequent_pairs.items():
        for x, y in ((a, b), (b, a)):
            conf = cnt / single_counts[x]
            lift = conf / (single_counts[y] / total_baskets)
            rules.append((x, y, cnt, conf, lift))
    rules.sort(key=lambda r: (-r[2], r[0], r[1]))
    return rules
