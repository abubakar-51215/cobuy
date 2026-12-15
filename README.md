# CoBuy — Scalable and Fault-Tolerant Market Basket Analysis

**Course:** CS-426 Parallel and Distributed Computing (BSCS-VII), Air University Multan Campus  
**Instructor:** Sir Kashif  
**Domain:** Domain A — Retail / POS Analytics (Frequent Itemsets & Association Rules)

---

## 1. Problem Statement

CoBuy mines all frequent single products, frequent product pairs (`k = 2`), and association rules (`A -> B` with support, confidence, and lift) from the **REES46 eCommerce Behavior Dataset (`2019-Oct.csv`, 42,448,764 events, 5.28 GB)**.

Processing tens of millions of sparse, heavily skewed shopping sessions on a single thread is slow, and any crash loses all progress. CoBuy solves this across three layers:

1. **Shared-Memory Parallelism (Intra-Node):** A native C++ OpenMP kernel compiled to a shared library (`.dll` / `.so`) and called from Python via `ctypes`. Eliminates Python GIL contention and supports genuine `static`, `dynamic`, and `guided` OpenMP scheduling.
2. **Distributed Execution (Inter-Node):** A custom Python TCP master-worker cluster (port 5000, length-prefixed JSON messages) running the exact two-pass **SON** algorithm over **24 deterministic partitions** with dynamic pull scheduling (largest partitions first).
3. **Fault Tolerance:** Worker heartbeats (every 2 s, 6 s timeout), automatic reassignment of running tasks from crashed workers, idempotent first-result-wins aggregation, and master checkpointing with `--resume`.

---

## 2. Team & Three-Laptop Commodity Cluster

All three members contribute code from their own Git accounts and run benchmarks on their own laptops. Because the three laptops have different CPU speeds and core counts (14 physical cores / 28 logical threads total), dynamic task pulling naturally balances work across the heterogeneous cluster.

| Node Role | Member | Roll No. | Hardware Specs | Primary Module Ownership |
| :--- | :--- | :--- | :--- | :--- |
| **Master + Worker** | Abubakar | 233534 | Intel Core i5-1145G7 (4C / 8T), 16 GB RAM, Windows 11 Pro, MinGW-w64 `g++ 16.2.0` | C++ OpenMP kernel, scheduling, race & false-sharing analysis, thread benchmarks |
| **Worker** | Muhammad Ahmad Ijaz | 233566 | MECHREVO — AMD Ryzen 5 7430U (6C / 12T), 16 GB RAM, 256 GB SSD, Windows 11 (64-bit) | Data preprocessing, sequential baseline, correctness tests, scaling evaluation |
| **Worker** | Muhammad Umer | 233538 | Dell Latitude 7400 — Intel Core i7 8th Gen (4C / 8T), 16 GB RAM, 512 GB SSD *(OS verified via `env_check.py`)* | TCP master-worker protocol, heartbeats, task reassignment, checkpointing, failure demo |

---

## 3. Repository Structure

```text
cobuy/
├── README.md                 Setup, run commands, and architecture guide
├── CHANGELOG_DESIGN.md       Recorded design updates and complexity extensions
├── requirements.txt          Pinned Python dependencies
├── config.py                 Shared paths, thresholds, ports, and timeouts
├── data/                     (git-ignored) raw CSV and 24 binary partition files
├── src/
│   ├── common/               env_check.py, io.py, basket.py, metrics.py, protocol.py
│   ├── preprocess/           make_partitions.py (streaming CSV -> 24 .npz partitions)
│   ├── baseline/             sequential.py (single-threaded reference baseline)
│   ├── kernel/               count_pairs.cpp, build.bat, build.sh, wrapper.py (OpenMP)
│   └── cluster/              master.py, worker.py, tasks.py, checkpoint.py (TCP SON)
├── tests/                    test_tiny.py, test_equal.py, test_fault.py
├── bench/                    run_threads.py, run_sched.py, run_scaling.py, run_fault.py
├── results/                  Raw CSV timing logs, environment snapshots, comparison logs
└── docs/                     VIVA.md, report sources, figures
```

---

## 4. Dataset Facts (Measured on Full `2019-Oct.csv`)

- **Source:** [REES46 eCommerce behavior data from multi category store (Kaggle)](https://www.kaggle.com/datasets/mkechinov/ecommerce-behavior-data-from-multi-category-store)
- **File:** `2019-Oct.csv` — **42,448,764 rows**, **5.279 GB** (`view`: 40,779,399 | `cart`: 926,516 | `purchase`: 742,849)
- **Baskets (`view`):** **9,242,653** sessions (`4,618,984` or **49.97%** contain $\ge 2$ items)
- **Sparsity & Skew:** **166,794** unique products ($\binom{166,794}{2} \approx 13.91\text{ billion}$ unpruned pairs); basket size mean **3.01**, median **1**, p90 **7**, p99 **20**, **max 868** (376,278 pair updates in a single basket); **108,229,135** total raw pair checks
- **Binary Partitions:** 24 deterministic `.npz` files (`blake2b` 64-bit session hash `mod 24`) totaling **176.5 MB** (30x smaller than CSV), plus `product_categories.json` (126 categories across 73,150 products)

---

## 5. Setup & Reproducible Commands

### Step 1: Clone and install Python dependencies (all 3 laptops)
```bash
git clone https://github.com/abubakar-51215/cobuy.git
cd cobuy
pip install -r requirements.txt
```

### Step 2: Detect local hardware & compiler (all 3 laptops)
```bash
python -m src.common.env_check
```
This saves a hardware snapshot to `results/env_<Hostname>.json`.

### Step 3: Build binary partitions once (Master laptop, then copy `data/partitions/` to Workers)
```bash
python -m src.preprocess.make_partitions --csv "path/to/2019-Oct.csv"
```
Copies of `data/partitions/` (~179 MB total) are placed locally on all three laptops so raw event data never travels over Wi-Fi during timed runs.

### Step 4: Run correctness unit test & sequential baseline (Phase 2B)
```bash
python -m tests.test_tiny
python -m src.baseline.sequential --support 0.0001 --out results/baseline_full --profile
```

### Step 5: Build & verify C++ OpenMP shared-memory kernel (Phase 2C)
Windows:
```bat
src\kernel\build.bat
```
Linux:
```bash
bash src/kernel/build.sh
```
Run threaded kernel and verify exact match against the sequential baseline:
```bash
python -m src.kernel.wrapper --threads 8 --schedule guided --out results/threaded_full
python -m tests.test_equal --ref results/baseline_full --cand results/threaded_full
```

*(Commands for scheduling/race/false-sharing benchmarks, distributed cluster, failure demo, and GUI are added as each phase completes.)*

---

## 6. Fair Timing & Verification Policy

- One-time CSV preprocessing is timed and reported separately (`results/preprocessing_stats.csv`).
- The sequential baseline (`T1`), multi-threaded OpenMP runs, and distributed 3-laptop runs all read the **exact same 24 binary partition files**.
- Every benchmark repeats at least **5 times** and reports the **median**.
- Parallel and distributed outputs must match the sequential baseline with **100% identical integer counts** and confidence/lift within `1e-12`.
