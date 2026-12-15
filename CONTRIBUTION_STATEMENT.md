# CoBuy — Team Contribution Statement

**Course:** CS-426 Parallel and Distributed Computing (BSCS-VII), Air University Multan Campus  
**Project Title:** CoBuy — Scalable and Fault-Tolerant Market Basket Analysis on a Commodity Three-Laptop Cluster  
**Instructor:** Sir Kashif  
**Implementation Stack:** Pure C++17 (OpenMP) + C# (.NET 10)  

---

## Member Responsibilities & Verified Deliverables

| Team Member | Roll No. | Cluster Node & Hardware | Owned Modules & Technical Deliverables | Report & Viva Ownership |
| :--- | :--- | :--- | :--- | :--- |
| **Abubakar** | `233534` | **Master + Worker 1**<br>Intel Core i5-1145G7 (4C / 8T), 16 GB RAM, Windows 11 Pro, MinGW-w64 `g++ 16.2.0`, `.NET 10` | Native C++17 OpenMP shared library (`cpp/src/count_pairs.cpp`); OpenMP runner & Part 2 benchmarks (`cpp/src/openmp_runner.cpp`: thread scaling, `static/dynamic/guided` scheduling, race condition & `alignas(64)` false sharing); ASP.NET Core Web Dashboard (`csharp/CoBuy.Web/`). | Shared-memory OpenMP architecture, thread scaling & false-sharing analysis, live demo lead (Master node). |
| **Muhammad Ahmad Ijaz** | `233566` | **Worker 2**<br>MECHREVO AMD Ryzen 5 7430U (6C / 12T), 16 GB RAM, 256 GB SSD, Windows 11 (64-bit) | C++17 binary shard format & verifier (`cpp/include/cobuy_common.hpp`); streaming 9-column CSV preprocessor (`cpp/src/preprocess.cpp`); exact single-threaded C++ baseline (`cpp/src/sequential.cpp`); PCY, category-level rules, basket-cap skew & scaling analysis. | Problem analysis, dataset profiling, correctness proof, Amdahl/Gustafson/Karp-Flatt evaluation, complexity extensions. |
| **Muhammad Umer** | `233538` | **Worker 3**<br>Dell Latitude 7400 Intel Core i7 8th Gen (4C / 8T), 16 GB RAM, 512 GB SSD, Windows 11 Pro | C# common library & P/Invoke bridge (`csharp/CoBuy.Common/`); distributed TCP SON Master & Worker (`csharp/CoBuy.Cluster/TaskManager.cs`, `MasterNode.cs`, `WorkerNode.cs`, `Benchmarks.cs`); heartbeat monitor, reassignment, idempotency, `--resume` checkpoints, 3-laptop deployment scripts (`scripts/`). | Distributed architecture, TCP protocol, failure detection & recovery, communication cost model, live worker crash demo. |

---

## Declaration & Acknowledgements

1. **Equal Understanding:** All three members contributed to architecture design, implementation, verification, and documentation, and each member is prepared for individual oral defence (viva) on both their owned components and the full integrated system.
2. **Reproducibility:** Every table and graph in the reports is generated directly from scripts/binaries in this repository (`build.bat`, `scripts/run_all_benchmarks.bat`). Physical 3-laptop hotspot slots in Part 3 Report Table 5 are kept explicitly marked for execution on the three physical laptops without fabricated values.
3. **Dataset & Toolchains:** Public REES46 eCommerce Behavior Dataset (`2019-Oct.csv`, Kaggle), MinGW-w64 `g++` (C++17 + OpenMP), and Microsoft `.NET` (C# / ASP.NET Core).

| Member Name | Roll No. | Signature | Date |
| :--- | :--- | :--- | :--- |
| Abubakar | 233534 | ________________________ | 2026-12-__ |
| Muhammad Ahmad Ijaz | 233566 | ________________________ | 2026-12-__ |
| Muhammad Umer | 233538 | ________________________ | 2026-12-__ |
