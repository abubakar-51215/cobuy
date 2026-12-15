"""
Basket distribution and skew calculation utilities.
"""

from typing import Dict

import numpy as np


def compute_basket_stats(lengths: np.ndarray) -> Dict[str, float]:
    """
    Compute exact basket-size skew metrics (mean, median, p90, p99, max)
    and exact total pair work sum(k * (k - 1) / 2).
    """
    n = int(len(lengths))
    if n == 0:
        return {
            "num_baskets": 0,
            "baskets_ge2": 0,
            "pct_ge2": 0.0,
            "total_items": 0,
            "mean": 0.0,
            "median": 0.0,
            "p90": 0.0,
            "p99": 0.0,
            "max": 0,
            "total_pair_work": 0,
        }

    lengths_i64 = np.asarray(lengths, dtype=np.int64)
    ge2 = int(np.sum(lengths_i64 >= 2))
    pair_work = int(np.sum(lengths_i64 * (lengths_i64 - 1) // 2))
    return {
        "num_baskets": n,
        "baskets_ge2": ge2,
        "pct_ge2": round(ge2 / n * 100.0, 2),
        "total_items": int(np.sum(lengths_i64)),
        "mean": round(float(np.mean(lengths_i64)), 4),
        "median": round(float(np.median(lengths_i64)), 2),
        "p90": round(float(np.percentile(lengths_i64, 90)), 2),
        "p99": round(float(np.percentile(lengths_i64, 99)), 2),
        "max": int(np.max(lengths_i64)),
        "total_pair_work": pair_work,
    }
