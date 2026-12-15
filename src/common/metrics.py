"""
Parallel performance metrics: speedup, efficiency, Amdahl, Gustafson, Karp-Flatt.
"""

from typing import Sequence

import numpy as np


def median_time(samples: Sequence[float]) -> float:
    return float(np.median(np.asarray(samples, dtype=np.float64)))


def speedup(t_base: float, t_parallel: float) -> float:
    return t_base / t_parallel if t_parallel > 0 else 0.0


def efficiency(s: float, p: int) -> float:
    return s / p if p > 0 else 0.0


def amdahl_speedup(f: float, p: int) -> float:
    return 1.0 / (f + (1.0 - f) / p)


def gustafson_speedup(f: float, p: int) -> float:
    return p - f * (p - 1)


def karp_flatt(s: float, p: int) -> float:
    """Experimentally determined serial fraction e = (1/S - 1/p) / (1 - 1/p)."""
    if p <= 1 or s <= 0:
        return 0.0
    return (1.0 / s - 1.0 / p) / (1.0 - 1.0 / p)
