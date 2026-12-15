# CoBuy — Design Change Log (`CHANGELOG_DESIGN.md`)

Per CS-426 CCP General Rules, all deviations from the submitted Part 1 Design Report are documented below with technical justification and experimental evidence.

---

## Change 1: Basket Event Selection (`cart + purchase` -> `view`)
- **Part 1 Rule:** Use `cart + purchase` events by default; if fewer than 20% of baskets have $\ge 2$ products, switch to `view`.
- **Evidence:** Profiling `2019-Oct.csv` showed `cart + purchase` had only **8.3%** multi-item baskets (`0` frequent pairs at `s = 0.01%`), whereas `view` events yielded **49.97%** multi-item baskets across **9,242,653** baskets (**108.23M** raw pair operations, **4,551** frequent items, **3,356** frequent pairs, **6,712** rules).
- **Impact:** Applied identically to preprocessing, sequential baseline, OpenMP engine, and distributed SON cluster.

## Change 2: Full Shift from Python Host Layer to Pure C++17 + C# (.NET 10)
- **Part 1 Plan:** Use Python 3.11 + NumPy + pandas for preprocessing, sequential baseline, and TCP sockets, with a C++ OpenMP DLL called via `ctypes`.
- **Reason for Change:** All three team members studied **C++** and **C#** in CS-426 Parallel and Distributed Computing (not Python). Implementing the entire system in **C++17 + OpenMP** and **C# .NET 10** ensures every student can defend every line of code during the individual viva and eliminates Python interpreter and GIL overhead.
- **Technical Architecture:**
  - **C++17 + OpenMP (`cpp/`):** Streaming 9-column preprocessor (`preprocess.cpp` -> 24 binary `.bin` shards using deterministic 64-bit FNV-1a session hashing `mod 24`), exact single-threaded baseline (`sequential.cpp`), native OpenMP shared library (`count_pairs.dll`), and single-node OpenMP benchmark/test runner (`openmp_runner.cpp`).
  - **C# .NET 10 (`csharp/`):** Distributed two-pass SON Master & Worker over `System.Net.Sockets` TCP (`CoBuy.Cluster`), calling `count_pairs.dll` via `[DllImport]` P/Invoke (`CoBuy.Common`), plus a clean 6-page ASP.NET Core Web Dashboard (`CoBuy.Web`).
- **Evidence:**
  - Preprocessing 5.28 GB (`42,448,764` rows) accelerated from `588.45 s` (Python) to **`127.91 s` (C++17 — 4.6x faster)** while producing the exact same `9,242,653` baskets, `4,551` frequent items, `3,356` pairs, and `6,712` rules.
  - Sequential baseline accelerated from `75.90 s` (Python) to **`2.29 s` (C++17 — 33x faster)**, making single-node scaling comparisons between `1T` and `8T` C++ completely free of language-gap artifacts.
  - Distributed 3-worker TCP SON accelerated from `7.68 s` (Python) to **`3.84 s` (C# .NET + C++ OpenMP DLL — 2.0x faster)** with `0.00` verification diff.

## Change 3: Cluster Master Role Assignment
- **Part 1 Plan:** Laptop A (Ahmad) as Master + Worker, Laptop B (Abubakar) as Worker.
- **Reason for Change:** Abubakar's laptop (`233534`, Intel Core i5-1145G7, 4C/8T, 16 GB RAM, Windows 11 Pro) hosts the 5.28 GB dataset, MinGW-w64 `g++ 16.2.0`, and `.NET SDK`, and serves as the Windows 11 Mobile Hotspot AP during demos. Assigning Abubakar as Master + Worker 1, Ahmad (`233566`, Ryzen 5 7430U, 6C/12T) as Worker 2, and Umer (`233538`, Intel i7 8th Gen, 4C/8T) as Worker 3 keeps total cluster compute at **14 physical cores** while simplifying live hotspot orchestration.

## Change 4: Complexity Extensions Added (Instructor Feedback)
- Added **PCY Pass-1 hash-bucket filtering** (`2,000,000` buckets in `count_pairs.cpp`, pruning `31%` of pair updates with `100%` exact match), **Category-level association rules** (`54` cross-category rules across `126` categories), and **Basket-size cap skew analysis** (`cap=50` vs `cap=20` recall/speed trade-off).
