"""
Central configuration for CoBuy (CS-426 Parallel and Distributed Computing).
Paths, thresholds, cluster ports, and timeouts are read from here or overridden
via command-line flags / environment variables.
"""

import os
from pathlib import Path

# Project directories
PROJECT_ROOT = Path(__file__).resolve().parent
DATA_DIR = PROJECT_ROOT / "data"
PARTITIONS_DIR = DATA_DIR / "partitions"
RESULTS_DIR = PROJECT_ROOT / "results"
CHECKPOINT_DIR = PROJECT_ROOT / "checkpoints"

# Default raw CSV path (can be overridden via --csv or COBUY_CSV_PATH)
DEFAULT_CSV_PATH = Path(
    os.environ.get(
        "COBUY_CSV_PATH",
        r"D:\PDC Project\Project_Files_and_Archive\Prototype_and_Data\2019-Oct.csv\2019-Oct.csv",
    )
)

# Dataset and mining parameters (locked from Part 1 profiling)
NUM_PARTITIONS = 24
DEFAULT_EVENTS = ("view",)          # Selected after Part 1 profiling (cart+purchase had 8.3% >=2-item baskets)
DEFAULT_SUPPORT_RATIO = 0.0001      # 0.01% of baskets
MAX_ITEMSET_SIZE = 2                # k = 2 (singles and pairs)
DEFAULT_BASKET_CAP = 0              # 0 means no cap (exact); >0 caps basket length for skew experiments
FLOAT_TOLERANCE = 1e-12             # Numerical tolerance for confidence and lift comparison

# Shared-memory defaults (runtime core count is detected dynamically)
DEFAULT_THREAD_COUNTS = (1, 2, 4, 8)
DEFAULT_BENCH_REPEATS = 5
DEFAULT_DYNAMIC_CHUNK = 64

# Distributed cluster defaults (TCP sockets, JSON protocol)
DEFAULT_MASTER_HOST = "0.0.0.0"
DEFAULT_MASTER_PORT = 5000
HEARTBEAT_INTERVAL_SEC = 2.0
WORKER_TIMEOUT_SEC = 6.0
SOCKET_TIMEOUT_SEC = 10.0
