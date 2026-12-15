# CoBuy — Design Change Log (`CHANGELOG_DESIGN.md`)

Per CS-426 CCP General Rules, all design confirmations and deviations from the submitted Part 1 Design Report are documented below with technical justification and experimental evidence.

---

## Note 1: Basket Event Selection (`view` Confirmed from Part 1 Final Report)
- **Part 1 Rule:** Use `cart + purchase` events by default; if fewer than 20% of baskets have $\ge 2$ products, switch to `view`.
- **Confirmation:** Profiling `2019-Oct.csv` during Part 1 showed `cart + purchase` had only **8.3%** multi-item baskets (`0` frequent pairs at `s = 0.01%`), so the final Part 1 report already adopted `view` events (**49.97%** multi-item baskets across **9,242,653** baskets, **4,551** frequent items, **3,356** frequent pairs, **6,712** rules). This is recorded here as a confirmation rather than a post-Part-1 deviation.
- **Impact:** Applied identically to preprocessing, sequential baseline, OpenMP engine, and distributed SON cluster.

## Change 2: Full Shift from Python Host Layer to Pure C++17 + C# (.NET 10)
- **Part 1 Plan:** Use Python 3.11 + NumPy + pandas for preprocessing, sequential baseline, and TCP sockets, with a C++ OpenMP DLL called via `ctypes`.
- **Reason for Change:** All three team members studied **C++** and **C#** in CS-426 Parallel and Distributed Computing (not Python). Implementing the entire system in **C++17 + OpenMP** and **C# .NET 10** ensures every student can defend every line of code during the individual viva and eliminates Python interpreter and GIL overhead.
- **Technical Architecture:**
  - **C++17 + OpenMP (`cpp/`):** Streaming 9-column preprocessor (`preprocess.cpp` -> 24 binary `.bin` shards using deterministic 64-bit FNV-1a session hashing `mod 24`), exact single-threaded baseline (`sequential.cpp`), native OpenMP shared library (`count_pairs.dll`), and single-node OpenMP benchmark/test runner (`openmp_runner.cpp`).
  - **C# .NET 10 (`csharp/`):** Distributed two-pass SON Master & Worker over `System.Net.Sockets` TCP (`CoBuy.Cluster`), calling `count_pairs.dll` via `[DllImport]` P/Invoke (`CoBuy.Common`), plus a 6-page ASP.NET Core Web Dashboard (`CoBuy.Web`).
- **Evidence (comparing historical prototype timings prior to C++17/C# migration against the current pure C++17 + C# system):**
  - Preprocessing 5.28 GB (`42,448,764` rows) accelerated from `588.45 s` *(historical Python prototype)* to **`127.91 s` (C++17 — 4.6x faster)** while producing the exact same `9,242,653` baskets, `4,551` frequent items, `3,356` pairs, and `6,712` rules.
  - Sequential baseline accelerated from `75.90 s` *(historical Python prototype)* to **`2.33 s` (C++17 — 32.5x faster)**, making single-node scaling comparisons between sequential and 1–8T OpenMP completely free of language-gap artifacts.
  - Distributed 3-worker TCP SON accelerated from `7.68 s` *(historical Python prototype)* to **`2.99 s` (C# .NET + C++ OpenMP DLL — 2.6x faster)** with `0.00` verification diff.

## Change 3: Cluster Master Role Assignment & Actual Hardware Core Count
- **Part 1 Plan:** Laptop A (Ahmad) as Master + Worker, Laptop B (Abubakar) as Worker; performance model assumed `p = 12` physical cores (`3 x 4`).
- **Reason for Change:** Abubakar's laptop (`233534`, Intel Core i5-1145G7, 4C/8T, 16 GB RAM, Windows 11 Pro) hosts the 5.28 GB dataset, MinGW-w64 `g++ 16.2.0`, and `.NET SDK`, and serves as the Windows 11 Mobile Hotspot AP during demos. Assigning Abubakar as Master + Worker 1 (4C/8T), Ahmad (`233566`, Ryzen 5 7430U, 6C/12T) as Worker 2, and Umer (`233538`, Intel i7 8th Gen, 4C/8T) as Worker 3 gives **14 physical cores / 28 logical threads** across the 3-laptop cluster. Runtime hardware detection (`GetLogicalProcessorInformationEx` in `sysinfo.hpp`, exposed via `cobuy_physical_cores()`) reports actual physical cores on each machine without hard-coding.

## Change 4: Complexity Extensions Added (Instructor Feedback)
- Added **PCY Pass-1 hash-bucket filtering** (`2,000,000` buckets in `count_pairs.cpp`, pruning `31.0%` of pair updates with `100%` exact match), **Category-level association rules** (`54` cross-category rules across `126` categories), and **Basket-size cap skew analysis** (`cap=50` retains `99.1%` recall; `cap=20` retains `91.2%` recall).

## Change 5: Correctness, Fairness, & Overhead Refinements (Post-Review Audit)
- **Fair Baseline & Parallel Singles Counting:** Both `sequential.cpp` and `count_pairs.cpp` now share the exact same `OpenHashCounter` and `gather_frequent` / `add_basket_pairs` helpers, and Pass-1 single-item counting was parallelized via per-thread open-addressing hash tables (`count_singles_omp`), improving 8-thread end-to-end speedup over the sequential baseline from `1.09x` to **`3.14x`** (`2.333 s -> 0.744 s`, `78.4%` efficiency vs. 4 physical cores).
- **Atomic Master Barrier & Checkpoint Locking:** `MasterNode.HandleClient` now holds `_aggLock` across `MarkTaskDone`, Pass-1/Pass-2 count aggregation, Pass-1->Pass-2 barrier transition, and checkpoint writes (strict lock order `_aggLock -> _tm._lock -> _ckptLock`), eliminating a subtle concurrency window where Pass 2 could start before a concurrent Pass 1 result was merged.
- **Accurate Communication & Detection Latency Timers:** `Protocol.RecvJson` now starts its timer *after* receiving the 4-byte length header (excluding idle wait for worker compute or barrier polling), and workers report active network I/O (`comm_s`), bringing measured communication share to an accurate **3.6%–5.5%** (well under Target T8 `< 15%`). Failure detection now logs `detection_latency_s = detected_at - crash_at` (`< 0.31 s` on TCP disconnect; `6.24 s` on silent heartbeat pause).
- **Reduced Coordination Overhead & Worker Auto-Reconnect:** Reduced barrier `WAIT` backoff from `120 ms` to `15 ms`, added `--checkpoint-mode pass|task` (default `pass` to avoid 48 disk writes per run; `task` for mid-pass `--resume` durability), and added a `60 s` automatic reconnect loop in `WorkerNode.cs` so workers resume seamlessly after a Master restart without manual intervention.
