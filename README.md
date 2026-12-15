# CoBuy — Scalable and Fault-Tolerant Market Basket Analysis

**Course:** CS-426 Parallel and Distributed Computing (BSCS-VII), Air University Multan Campus  
**Instructor:** Sir Kashif  
**Domain:** Domain A — Retail / POS Analytics (Frequent Itemsets & Association Rules)

---

## 1. Overview

CoBuy mines exact frequent single items, frequent product pairs (`k = 2`), and association rules (`A -> B` with support, confidence, and lift) from the **REES46 eCommerce Behavior Dataset (`2019-Oct.csv`, 42,448,764 events, 5.28 GB)**.

- **Shared-Memory Parallelism:** Native C++17 OpenMP kernel (`src/kernel/count_pairs.cpp`) compiled into a shared library (`count_pairs.dll` / `libcount_pairs.so`) and invoked via Python `ctypes` with genuine `static`, `dynamic`, and `guided` scheduling, per-thread private triangular tables + parallel reduction, and `alignas(64)` false-sharing elimination.
- **Distributed Two-Pass SON:** Custom Python TCP Master-Worker (`src/cluster/`, port 5000, length-prefixed JSON) over **24 deterministic partitions** (`blake2b` 64-bit session hash `mod 24`) with dynamic largest-partition-first scheduling.
- **Fault Tolerance:** Background worker heartbeats (every 2 s, 6 s timeout), automatic task reassignment on crash-stop failure, first-result-wins duplicate suppression, and atomic Master checkpointing with `--resume`.
- **Complexity Extensions & Interactive Web Dashboard:** PCY Pass-1 hash-bucket filter, category-level market basket rules (`category_code`), basket-size cap skew analysis, and a clean 6-page browser-based Web Dashboard (`src/web/server.py`, plus optional desktop Tkinter launcher `src/gui/app.py`).

---

## 2. Team & Three-Laptop Commodity Cluster (14 Physical Cores Total)

| Node Role | Member | Roll No. | Hardware Specs | Owned Modules |
| :--- | :--- | :--- | :--- | :--- |
| **Master + Worker** | Abubakar | 233534 | Intel Core i5-1145G7 (4C / 8T), 16 GB RAM, Windows 11 Pro, MinGW-w64 `g++ 16.2.0` | `src/kernel/`, `bench/run_sched.py`, `run_race_and_false_sharing.py`, `run_threads.py`, `src/web/`, `src/gui/` |
| **Worker 2** | Muhammad Ahmad Ijaz | 233566 | MECHREVO AMD Ryzen 5 7430U (6C / 12T), 16 GB RAM, 256 GB SSD, Windows 11 (64-bit) | `src/preprocess/`, `src/common/`, `src/baseline/`, `tests/test_tiny.py`, `test_equal.py`, `bench/run_scaling.py`, `run_extensions.py` |
| **Worker 3** | Muhammad Umer | 233538 | Dell Latitude 7400 Intel Core i7 8th Gen (4C / 8T), 16 GB RAM, 512 GB SSD, Windows 11 Pro | `src/common/protocol.py`, `src/cluster/`, `tests/test_fault.py`, `demo_failure.py`, `bench/net_probe.py`, `docs/NETWORK_SETUP.md` |

---

## 3. Complete Reproducible Commands

### Setup (All 3 Laptops)
```bash
git clone https://github.com/abubakar-51215/cobuy.git
cd cobuy
pip install -r requirements.txt
python -m src.common.env_check
```
Build the native C++ OpenMP library:
- Windows: `src\kernel\build.bat`
- Linux: `bash src/kernel/build.sh`

### Phase 2 — Preprocessing, Baseline, Shared-Memory & Benchmarks
```bash
# 1. One-time CSV -> 24 binary partitions (Master laptop; copy data/partitions/ to workers)
python -m src.preprocess.make_partitions --csv "path/to/2019-Oct.csv"

# 2. Paper-verified 10-basket test & full 9.24M-basket sequential baseline
python -m tests.test_tiny
python -m src.baseline.sequential --support 0.0001 --out results/baseline_full --profile

# 3. OpenMP threaded run & exactness check (plus 20-run race stress test)
python -m src.kernel.wrapper --threads 8 --schedule dynamic --chunk-size 1024 --out results/threaded_full
python -m tests.test_equal --ref results/baseline_full --cand results/threaded_full
python -m tests.test_equal --ref results/baseline_full --cand results/threaded_full --repeat-races 20 --threads 8

# 4. Scheduling comparison, race & false-sharing demos, and 5-run thread scaling + figures
python -m bench.run_sched --threads 8 --repeats 5
python -m bench.run_race_and_false_sharing --repeats 5
python -m bench.run_threads --repeats 5 --schedule dynamic --chunk-size 1024
```

### Phase 3 — Distributed SON, Fault Tolerance, Extensions & Live GUI
```bash
# 5. End-to-end 5-scenario distributed SON & fault-tolerance suite
python -m tests.test_fault

# 6. One-command live worker-kill failure demo
python demo_failure.py

# 7. Network latency/bandwidth probe, local scaling, complexity extensions & Part 3 figures
python -m bench.net_probe --self-test
python -m bench.run_scaling --local-cluster --repeats 3 --threads-per-worker 2
python -m bench.run_extensions
python -m bench.make_part3_figures

# 8. Launch the Interactive Multi-Page Web Dashboard (opens http://127.0.0.1:8080 in your browser)
python -m src.web.server

# (Optional) Desktop Tkinter launcher:
# python -m src.gui.app
```

For connecting all three physical laptops over a Windows 11 Mobile Hotspot / Wi-Fi router, follow **[docs/NETWORK_SETUP.md](docs/NETWORK_SETUP.md)**.  
For the 5-to-7 minute presentation runbook and 45 individual viva Q&As, see **[docs/DEMO_SCRIPT.md](docs/DEMO_SCRIPT.md)** and **[docs/VIVA.md](docs/VIVA.md)**.

---

## 4. Key Verified Measurements (Full 42,448,764-Row Dataset)

- **Apriori Pruning:** `13,910,035,821` unpruned pairs $\rightarrow$ `10,353,525` (**99.9256%** eliminated; `4,551` frequent items, `3,356` pairs, `6,712` rules).
- **OpenMP Kernel Scaling (i5-1145G7, 4C/8T):** `6.301 s` (1T) $\rightarrow$ `1.648 s` (4T, `3.82x`) $\rightarrow$ `1.111 s` (8T, `5.67x`); `20/20` runs byte-for-byte identical.
- **Scheduling under Clustered Skew:** `static` = `0.838 s` (`6.52x` imbalance) vs. `dynamic(1024)` = `0.323 s` (`1.095x` imbalance, **2.59x faster**).
- **Race Condition vs. False Sharing:** Shared-table race lost `5,502–6,659` updates/run $\rightarrow$ `0` with private tables; `alignas(64)` false-sharing fix delivered **2.16x** speedup (`80 ms -> 37 ms`) with identical counts.
- **Fault Tolerance & Traffic:** Total cluster traffic = **3.84 MB**; all 5 scenarios (Pass-1 crash, Pass-2 crash, >6s late duplicate, Master `--resume`) achieved **100% exact match (`max float diff = 0.00e+00`)**.
- **Complexity Extensions:** PCY 2M buckets pruned **31.04%** of pair updates (exact); category analysis found **54** readable rules (`apparel.shoes.keds -> apparel.shoes`, lift **11.90**); `cap=50` gave `99.37%` recall (`11.6%` faster).
