# CoBuy — Parallel and Distributed Market Basket Analysis

**Course:** CS-426 Parallel and Distributed Computing (BSCS-VII)  
**University:** Air University, Multan Campus  
**Instructor:** Sir Kashif  
**Domain:** Retail / POS Analytics (Frequent Itemsets & Association Rules, `k = 2`)  
**Languages & Frameworks:** C++17 (OpenMP) and C# (.NET 10, TCP Sockets, ASP.NET Core)

---

## What This Project Does

CoBuy analyses the public **REES46 eCommerce Behavior Dataset (`2019-Oct.csv`, 42,448,764 events, 5.28 GB, 9 columns)** to find which products shoppers regularly view and buy together, producing exact frequent single items, frequent product pairs, and association rules (`A -> B` with support, confidence, and lift).

On raw transaction logs of this size, counting pairs naively explodes across 166,794 products (~13.91 billion possible pairs), baskets are heavily skewed (median size 1, p99 size 20, max size 868), and a single-machine crash loses all progress. CoBuy solves this using a three-layer architecture built completely in **C++17** and **C# (.NET 10)**:

1. **Data Partitioning (`cpp/src/preprocess.cpp`):** Streams the 5.28 GB CSV once in ~128 seconds, profiles all 9 columns (`$229.96M` purchase revenue across 3.02M shoppers), and hashes sessions via deterministic 64-bit FNV-1a (`fnv1a_64(user_session) % 24`) into **24 binary `.bin` shards** (`176.5 MB` total).
2. **Shared-Memory Parallelism (`cpp/src/count_pairs.cpp` -> `count_pairs.dll`):** Uses OpenMP inside each laptop (`static`, `dynamic`, and `guided` scheduling), per-thread private upper-triangular tables + parallel reduction (zero locks, zero race conditions), `alignas(64)` cache-line padding to eliminate false sharing, and a PCY 2M-bucket Pass-1 filter.
3. **Distributed Execution & Fault Tolerance (`csharp/CoBuy.Cluster`):** Runs the exact two-pass **SON** algorithm across three Windows 11 laptops over TCP port `5000`, calling `count_pairs.dll` from C# via `[DllImport]` P/Invoke. The Master dynamically assigns the 24 shards largest-first, monitors workers with 2 s / 6 s heartbeats, automatically reassigns tasks if a laptop disconnects or crashes, drops late duplicate results (first-result-wins), and writes atomic checkpoints for `--resume`.
4. **Web Interface (`csharp/CoBuy.Web`):** A lightweight ASP.NET Core dashboard (`http://127.0.0.1:8080`) for inspecting all 9 dataset columns, running C++ Sequential vs. OpenMP side by side, launching the 3-node cluster with live worker-kill recovery, and searching enriched product and category rules.

![CoBuy Association Rules Dashboard](docs/screenshots/cobuy_web_rules.png)

---

## Team Roles & Three-Laptop Cluster (14 Physical Cores Total)

| Role in Cluster | Member | Roll No. | Laptop Specs | What They Built |
| :--- | :--- | :--- | :--- | :--- |
| **Master + Worker 1** | **Abubakar** | `233534` | Intel Core i5-1145G7 (4C / 8T), 16 GB RAM, Windows 11 Pro | C++17 OpenMP DLL (`count_pairs.cpp`), OpenMP runner & benchmarks (`openmp_runner.cpp`), scheduling, race & false-sharing experiments, C# ASP.NET Core Web UI (`csharp/CoBuy.Web/`). |
| **Worker 2** | **Muhammad Ahmad Ijaz** | `233566` | MECHREVO AMD Ryzen 5 7430U (6C / 12T), 16 GB RAM, 256 GB SSD, Windows 11 | Binary shard format & verifier (`cobuy_common.hpp`), 9-column streaming C++ preprocessor (`preprocess.cpp`), C++ sequential baseline (`sequential.cpp`), correctness tests, PCY, category rules & scaling evaluation. |
| **Worker 3** | **Muhammad Umer** | `233538` | Dell Latitude 7400 Intel Core i7 8th Gen (4C / 8T), 16 GB RAM, 512 GB SSD, Windows 11 Pro | C# common library & P/Invoke bridge (`CoBuy.Common`), TCP SON Master & Worker (`CoBuy.Cluster`), heartbeats, task reassignment, atomic checkpoints, 5-scenario fault suite, network probe & hotspot deployment scripts (`scripts/`). |

*(Note: Design adjustments from Part 1—including switching host orchestration to C++17 + C# .NET and assigning Abubakar as Master—are recorded with measurements in [CHANGELOG_DESIGN.md](CHANGELOG_DESIGN.md).)*

---

## Repository Structure

```text
cobuy/
  build.bat / build.sh             One-command build for C++17 OpenMP + C# .NET 10
  CHANGELOG_DESIGN.md              Documented changes from Part 1 with evidence
  CONTRIBUTION_STATEMENT.md        Signed member ownership & acknowledgements
  cpp/
    include/cobuy_common.hpp       Binary .bin shard I/O, FNV-1a hash, rules, verifier
    src/preprocess.cpp             Streaming 9-column CSV profiler & 24-shard builder
    src/sequential.cpp             Exact single-threaded C++17 Apriori baseline
    src/count_pairs.cpp            OpenMP shared library (count_pairs.dll / .so)
    src/openmp_runner.cpp          OpenMP runner, correctness checks & Part 2/PCY benchmarks
  csharp/
    CoBuy.sln                      .NET 10 solution
    CoBuy.Common/                  Binary reader, P/Invoke NativeKernel, TCP framing, verifier
    CoBuy.Cluster/                 TCP Master, Worker, TaskManager, Fault & Scaling benchmarks
    CoBuy.Web/                     ASP.NET Core dashboard + minimal 6-page frontend
  scripts/                         One-click .bat scripts for firewall, Master, Workers & Web UI
  results/                         Verified raw timing CSVs & JSON summaries
  docs/                            Part 2 & Part 3 PDF/Word reports, figures, viva & demo guides
```

---

## How to Build & Run (Step by Step)

### Prerequisites (Install on All 3 Laptops)
- **MinGW-w64 `g++`** (with OpenMP support)
- **`.NET SDK 10`** (verify with `dotnet --version`)

### Step 1 — Clone and Build (All 3 Laptops)
```bat
git clone https://github.com/abubakar-51215/cobuy.git
cd cobuy
build.bat
```
Verify runtime hardware detection (cores, RAM, OS, and `count_pairs.dll` loading):
```bat
csharp\dist\cluster\CoBuy.Cluster.exe env-check
```

### Step 2 — Preprocess the Dataset Once (Laptop 1 — Abubakar)
Download `2019-Oct.csv` from the Kaggle REES46 dataset, then build the 24 binary shards:
```bat
cpp\bin\preprocess.exe --csv "D:\path\to\2019-Oct.csv"
```
Copy the generated `data\partitions_bin\` folder (`176.5 MB`, 24 `.bin` files) onto Ahmad's and Umer's laptops so raw 5.28 GB data never crosses Wi-Fi.

### Step 3 — Run Part 2 Verification & OpenMP Benchmarks (Single Node)
```bat
REM Hand-calculated 10-basket test, C++ sequential baseline, OpenMP 8T, and 20x race check
cpp\bin\openmp_runner.exe --test-tiny
cpp\bin\sequential.exe --out results\baseline_full
cpp\bin\openmp_runner.exe --threads 8 --schedule dynamic --chunk 1024 --out results\threaded_full
cpp\bin\openmp_runner.exe --test-equal --ref results\baseline_full --cand results\threaded_full --repeat-races 20 --threads 8

REM 5-run median thread scaling, scheduling, race/false sharing, and PCY/category/cap extensions
cpp\bin\openmp_runner.exe --bench-threads --repeats 5 --phys-cores 4
cpp\bin\openmp_runner.exe --bench-sched --threads 8 --repeats 5
cpp\bin\openmp_runner.exe --bench-race-fs --repeats 5
cpp\bin\openmp_runner.exe --bench-extensions
```

### Step 4 — Run Part 3 Fault-Tolerance, Scaling & Web Dashboard
```bat
REM Network probe, all 5 live fault-tolerance scenarios, and 5-repeat scaling
csharp\dist\cluster\CoBuy.Cluster.exe net-probe
csharp\dist\cluster\CoBuy.Cluster.exe test-fault
csharp\dist\cluster\CoBuy.Cluster.exe bench-scaling --repeats 5 --threads 2

REM Launch the interactive C# Web Dashboard (opens http://127.0.0.1:8080)
scripts\run_web.bat
```

### Step 5 — Running Across All Three Physical Laptops (Hotspot / LAN)
Plug all three laptops into AC power and set Windows Power Mode to **Best performance**.
1. **Wi-Fi Network Probe ($\alpha$ latency & $\beta$ bandwidth):**
   - Abubakar: `scripts\run_net_probe_wifi.bat server`
   - Ahmad or Umer: `scripts\run_net_probe_wifi.bat client 192.168.137.1`
2. **Multi-Run Strong & Weak Scaling (workers stay connected across all 5 repeats; results append to `results\physical_runs.csv`):**
   - **1 Laptop (5 runs):** `scripts\run_master.bat 1laptop 5 24`
   - **2 Laptops (5 runs):** `scripts\run_master.bat 2laptops 5 24` + Ahmad runs `scripts\run_worker_ahmad.bat 192.168.137.1`
   - **3 Laptops (5 runs):** `scripts\run_master.bat 3laptops 5 24` + Ahmad + Umer (`scripts\run_worker_umer.bat 192.168.137.1`)
   - **Weak Scaling (8 / 16 / 24 shards):** `scripts\run_master.bat weak_1laptop 5 8`, `weak_2laptops 5 16`, `weak_3laptops 5 24`
3. **Fault-Tolerance Demo:** Run `scripts\run_master.bat fault_ctrlc 1 24` with all 3 laptops and press `Ctrl+C` (or turn Wi-Fi off) on Umer's laptop mid-run.
4. **Summarize Physical Runs for Table 5:**
   ```bat
   csharp\dist\cluster\CoBuy.Cluster.exe summarize-physical
   ```
   Full step-by-step details are in [docs/NETWORK_SETUP.md](docs/NETWORK_SETUP.md).

---

## Verified Experimental Highlights

| Experiment | Measured Result | Verification |
| :--- | :--- | :--- |
| **Apriori Pruning (Full 42.45M Rows)** | `13.91B` possible pairs -> `10.35M` (`99.9256%` eliminated) | `4,551` items, `3,356` pairs, `6,712` rules |
| **C++17 OpenMP Scaling (4C / 8T, 9-run pinned)** | Canonical `T1 = 3.183 s` med (`3.108 s` min, 2.4% spread via Win32 `SetThreadAffinityMask`) -> OpenMP 8T **`1.210 s` med (`2.63x` med / `2.60x` min E2E vs. `T1`)**; pair kernel **`3.82x` (`95.5%` of 4C, `KF(p=8)=0.156`)** | `20/20` runs exact (`0.00e+00` diff) |
| **Scheduling Under Clustered Skew** | `static`: `0.276 s` (`6.52x` imbalance) vs `dynamic(1024)`: `0.069 s` (`1.36x`, `3.99x` faster) | Identical counts |
| **Race Condition vs. False Sharing** | Unprotected shared table lost `649–864` updates/run (`0` with private tables); tight-loop false-sharing micro-benchmark: `1.01x` at 1T -> `1.43x` at 4T -> `1.97x` at 8T with `alignas(64)` | Exact match |
| **Single-Host Loopback Scaling (1–3W x 1T, 5 runs)** | Strong (24 shards): `6.96 s` (1W) -> `4.34 s` (2W, `1.60x`) -> `3.18 s` (3W, `2.19x`, `73.1%` eff, `KF = 0.184`, uncapped comm `3.6%`); Weak (8/16/24 shards): `2.83 s -> 3.13 s -> 3.21 s` (`+13.7%` growth, `87.9%` eff). *(Physical 3-laptop T4/T5 pending hotspot run.)* | All exact (`0.00E+000`); raw CSV saved |
| **C# Fault Tolerance (6 Scenarios x 5 Runs, 3W x 1T)** | Mid-compute crash: 25% (`+20.6%`), 50% (`+0.83 s / +9.7%`), 75% (`-0.2%`); >5.5 s silent pause (`detect 5.554 s med / 5.585 s max`, **`dup=1` on 5/5 runs**); Master `--resume` (`+2.0%`, `14` tasks restored, workers auto-reconnected) | All 30/30 runs `EXACT MATCH (0.00E+000)` |
| **Complexity Extensions** | PCY 2M buckets pruned `31%` (exact); `54` category rules (`shoes.keds -> shoes`, lift `11.90x`); `cap=50` gave `99%` recall | Verified against baseline |

| OpenMP Thread Scaling | Live Fault-Tolerance Recovery | Distributed Scaling |
| :---: | :---: | :---: |
| ![Thread Scaling](docs/figures/fig1_thread_scaling.png) | ![Fault Tolerance](docs/figures/fig4_fault_tolerance.png) | ![Cluster Scaling](docs/figures/fig6_cluster_scaling.png) |

---

## Documentation & Defence Guides

- **Part 2 Progress Report (max 4 pages):** [docs/CoBuy_CCP_Part2_Progress_Report.pdf](docs/CoBuy_CCP_Part2_Progress_Report.pdf)
- **Part 3 Final Report (max 12 pages):** [docs/CoBuy_CCP_Part3_Final_Report.pdf](docs/CoBuy_CCP_Part3_Final_Report.pdf)
- **Three-Laptop Network Setup:** [docs/NETWORK_SETUP.md](docs/NETWORK_SETUP.md)
- **Live 5–7 Minute Demo Runbook:** [docs/DEMO_SCRIPT.md](docs/DEMO_SCRIPT.md)
- **Individual Viva Notes (50 Q&A):** [docs/VIVA.md](docs/VIVA.md)
- **Member Contribution Statement:** [CONTRIBUTION_STATEMENT.md](CONTRIBUTION_STATEMENT.md)
