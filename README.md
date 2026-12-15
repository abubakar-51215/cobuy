# CoBuy — Scalable and Fault-Tolerant Market Basket Analysis (C++17 + C# .NET)

**Course:** CS-426 Parallel and Distributed Computing (BSCS-VII), Air University Multan Campus  
**Instructor:** Sir Kashif  
**Domain:** Domain A — Retail / POS Analytics (Frequent Itemsets & Association Rules)  
**Stack:** **100% Pure C++17 (OpenMP) + C# .NET 10** (Zero Python dependencies)

---

## 1. Overview

CoBuy mines exact frequent single items, frequent product pairs (`k = 2`), and association rules (`A -> B` with support, confidence, and lift) from the **REES46 eCommerce Behavior Dataset (`2019-Oct.csv`, 42,448,764 events, 5.28 GB, all 9 columns)**.

- **C++17 Streaming Preprocessor & Baseline (`cpp/src/preprocess.cpp`, `sequential.cpp`):** Streams all 42.45M rows in ~128 s into **24 binary `.bin` shards** via deterministic 64-bit FNV-1a hashing (`fnv1a_64(user_session) % 24`), profiles all 9 columns, and computes the exact single-threaded C++ baseline (`4,551` items, `3,356` pairs, `6,712` rules).
- **C++17 Shared-Memory OpenMP Kernel (`cpp/src/count_pairs.cpp` -> `cpp/bin/count_pairs.dll`):** Genuine OpenMP `#pragma omp for schedule(static|dynamic|guided)`, per-thread private triangular tables + parallel reduction, race-condition demo, `alignas(64)` false-sharing elimination, and PCY Pass-1 hash filtering.
- **C# .NET 10 Distributed SON Cluster (`csharp/CoBuy.Cluster` + `CoBuy.Common`):** Custom TCP Master-Worker (`System.Net.Sockets`, port 5000, length-prefixed JSON), invoking `count_pairs.dll` via `[DllImport]` P/Invoke, with background heartbeats (`2 s` / `6 s`), largest-partition-first dynamic scheduling, first-result-wins duplicate suppression, and atomic Master checkpointing (`--resume`).
- **C# ASP.NET Core Web Dashboard (`csharp/CoBuy.Web`):** Clean 6-page browser dashboard (`http://127.0.0.1:8080`) with 9-column dataset explorer, live killable C++ Sequential vs OpenMP Execution Lab, live 3-Node SON cluster with 24-partition allocation grid, brand/category/price-enriched rules explorer, benchmarks, and 45 viva notes.

---

## 2. Team & Three-Laptop Cluster (14 Physical Cores Total)

| Node Role | Member | Roll No. | Hardware Specs | Owned Modules |
| :--- | :--- | :--- | :--- | :--- |
| **Master + Worker 1** | Abubakar | 233534 | Intel Core i5-1145G7 (4C / 8T), 16 GB RAM, Win 11 Pro, MinGW-w64 `g++ 16.2.0`, `.NET 10` | `cpp/src/count_pairs.cpp`, `cpp/src/openmp_runner.cpp`, `csharp/CoBuy.Web/` |
| **Worker 2** | Muhammad Ahmad Ijaz | 233566 | MECHREVO AMD Ryzen 5 7430U (6C / 12T), 16 GB RAM, 256 GB SSD, Win 11 (64-bit) | `cpp/include/cobuy_common.hpp`, `cpp/src/preprocess.cpp`, `cpp/src/sequential.cpp`, scaling & PCY analysis |
| **Worker 3** | Muhammad Umer | 233538 | Dell Latitude 7400 Intel Core i7 8th Gen (4C / 8T), 16 GB RAM, 512 GB SSD, Win 11 Pro | `csharp/CoBuy.Common/`, `csharp/CoBuy.Cluster/`, `scripts/`, `docs/NETWORK_SETUP.md` |

---

## 3. Build & Run Instructions (Zero Python Required)

### Prerequisites (All 3 Laptops)
- **MinGW-w64 `g++`** (with OpenMP support)
- **`.NET SDK 10+`** (`dotnet --version`)

### Step 1 — Build Everything in One Command
```bat
build.bat
```
*(Linux/macOS: `bash build.sh`)*  
This builds `cpp\bin\count_pairs.dll`, `preprocess.exe`, `sequential.exe`, `openmp_runner.exe`, and `csharp\CoBuy.sln` (`CoBuy.Cluster.exe` + `CoBuy.Web.exe`).

### Step 2 — Part 2: Preprocessing, Sequential Baseline, OpenMP & Benchmarks (C++17)
```bat
REM 1. One-time CSV -> 24 binary .bin shards + 9-column dataset profile (copy data\partitions_bin\ to all 3 laptops)
cpp\bin\preprocess.exe --csv "path\to\2019-Oct.csv"

REM 2. Paper-verified 10-basket test, C++ sequential baseline, C++ OpenMP 8T, and 20-run race stress test
cpp\bin\openmp_runner.exe --test-tiny
cpp\bin\sequential.exe --out results\baseline_full
cpp\bin\openmp_runner.exe --threads 8 --schedule dynamic --chunk 1024 --out results\threaded_full
cpp\bin\openmp_runner.exe --test-equal --ref results\baseline_full --cand results\threaded_full --repeat-races 20 --threads 8

REM 3. Thread scaling (1/2/4/8T x 5), scheduling (static/dynamic/guided), race & false-sharing, PCY/category/cap
cpp\bin\openmp_runner.exe --bench-threads --repeats 5 --phys-cores 4
cpp\bin\openmp_runner.exe --bench-sched --threads 8 --repeats 5
cpp\bin\openmp_runner.exe --bench-race-fs --repeats 5
cpp\bin\openmp_runner.exe --bench-extensions
```

### Step 3 — Part 3: Distributed SON, Fault Tolerance, Scaling & Web UI (C# .NET 10)
```bat
REM 4. TCP latency/bandwidth probe, 5-scenario fault-tolerance suite, strong/weak scaling & live crash demo
csharp\dist\cluster\CoBuy.Cluster.exe net-probe
csharp\dist\cluster\CoBuy.Cluster.exe test-fault
csharp\dist\cluster\CoBuy.Cluster.exe bench-scaling --repeats 3 --threads 2
csharp\dist\cluster\CoBuy.Cluster.exe demo-failure

REM 5. Launch C# ASP.NET Core Web Dashboard (opens http://127.0.0.1:8080)
scripts\run_web.bat
```

### Step 4 — Running on All Three Physical Laptops (Hotspot / LAN)
1. **Abubakar (Master):** Run `scripts\setup_firewall.bat` (as Admin once), then `scripts\run_master.bat`.
2. **Ahmad (Worker 2):** Run `scripts\run_worker_ahmad.bat <Master_IP>`.
3. **Umer (Worker 3):** Run `scripts\run_worker_umer.bat <Master_IP>` (press `Ctrl+C` mid-run for live failure recovery demo).

See **[docs/NETWORK_SETUP.md](docs/NETWORK_SETUP.md)**, **[docs/DEMO_SCRIPT.md](docs/DEMO_SCRIPT.md)**, **[docs/VIVA.md](docs/VIVA.md)**, and **[CONTRIBUTION_STATEMENT.md](CONTRIBUTION_STATEMENT.md)**.
