# CoBuy — Team Contribution Statement

**Course:** CS-426 Parallel and Distributed Computing (BSCS-VII), Air University Multan Campus  
**Project Title:** CoBuy — Scalable and Fault-Tolerant Market Basket Analysis on a Commodity Three-Laptop Cluster  
**Instructor:** Sir Kashif  
**Submission:** Complex Computing Problem (CCP), Parts 1, 2, and 3  

---

## Member Responsibilities & Verified Deliverables

| Team Member | Roll No. | Cluster Node & Hardware | Owned Modules & Technical Deliverables | Report & Viva Ownership |
| :--- | :--- | :--- | :--- | :--- |
| **Abubakar** | `233534` | **Master + Worker 1**<br>Intel Core i5-1145G7 (4C / 8T), 16 GB RAM, Windows 11 Pro, MinGW-w64 `g++ 16.2.0` | Native C++17 OpenMP kernel (`src/kernel/count_pairs.cpp`, `build.bat`, `build.sh`, `wrapper.py`); scheduling comparison (`bench/run_sched.py`); race-condition and `alignas(64)` false-sharing experiments (`bench/run_race_and_false_sharing.py`); thread scaling (`bench/run_threads.py`); web dashboard (`src/web/`). | Shared-memory design & implementation, thread scaling analysis, live demo lead (Master node). |
| **Muhammad Ahmad Ijaz** | `233566` | **Worker 2**<br>MECHREVO AMD Ryzen 5 7430U (6C / 12T), 16 GB RAM, 256 GB SSD, Windows 11 (64-bit) | 24-partition deterministic preprocessing (`src/preprocess/make_partitions.py`, `dataset_profile.py`); shared utilities (`src/common/`); sequential baseline (`src/baseline/sequential.py`); exactness verification (`tests/test_tiny.py`, `tests/test_equal.py`); scaling & complexity extensions (`bench/run_scaling.py`, `bench/run_extensions.py`, `bench/make_part3_figures.py`). | Problem analysis, dataset profiling, correctness proof, Amdahl/Gustafson/Karp-Flatt evaluation, PCY & category analysis. |
| **Muhammad Umer** | `233538` | **Worker 3**<br>Dell Latitude 7400 Intel Core i7 8th Gen (4C / 8T), 16 GB RAM, 512 GB SSD, Windows 11 Pro | TCP framing protocol (`src/common/protocol.py`); distributed SON cluster (`src/cluster/tasks.py`, `checkpoint.py`, `master.py`, `worker.py`); heartbeat monitor, task reassignment, first-result-wins idempotency, and `--resume` checkpointing; 5-scenario fault-tolerance suite (`tests/test_fault.py`), live crash demo (`demo_failure.py`), network probe (`bench/net_probe.py`), and hotspot setup guide (`docs/NETWORK_SETUP.md`). | Distributed architecture, failure model & recovery protocol, communication measurement, live worker crash demo. |

---

## Declaration & Acknowledgements

1. **Equal Understanding:** All three members participated in architecture design, testing, and report review, and each member is prepared for individual oral defence (viva) on both their owned modules and the integrated system.
2. **Reproducibility:** Every table and plot in the Part 1, Part 2, and Part 3 reports is generated directly from scripts included in this repository. Physical 3-laptop hotspot slots in Part 3 Report Table 5 are kept explicitly marked for execution on the live 3-laptop hotspot cluster without fabricated entries.
3. **Dataset & Libraries:** Uses the public REES46 eCommerce Behavior Dataset (`2019-Oct.csv`, Kaggle), Python 3, NumPy, pandas, matplotlib, python-docx, and MinGW-w64 `g++` with OpenMP.

| Member Name | Roll No. | Signature | Date |
| :--- | :--- | :--- | :--- |
| Abubakar | 233534 | ________________________ | 2026-12-__ |
| Muhammad Ahmad Ijaz | 233566 | ________________________ | 2026-12-__ |
| Muhammad Umer | 233538 | ________________________ | 2026-12-__ |
