# CoBuy — Live Demonstration Script (5 to 7 Minutes)

## Before the Instructor Arrives (2 Minutes Prep)
1. Ensure all 3 laptops have built `build.bat` and hold `data\partitions_bin\part_00.bin .. part_23.bin`.
2. Connect all 3 laptops on Abubakar's Windows 11 Mobile Hotspot (`scripts\setup_firewall.bat` already applied).
3. On Abubakar's laptop, start the C# ASP.NET Core Web Dashboard: `scripts\run_web.bat` (`http://127.0.0.1:8080`).

---

## Minute-by-Minute Live Demo Plan

- **0:00 – 1:00 | Problem & Dataset (Ahmad — 233566):**
  - Open **Overview** & **Dataset** tabs on `http://127.0.0.1:8080`.
  - Show all **9 columns** of `2019-Oct.csv` (`42,448,764` rows, `5.28 GB`, `$229.96M` purchase revenue), explain pair explosion (`13.91B` possible pairs -> `99.93%` Apriori pruning), and show how `fnv1a_64(user_session) % 24` creates 24 balanced `.bin` shards in C++17.

- **1:00 – 2:30 | Shared-Memory C++17 OpenMP (Abubakar — 233534):**
  - Open **Sequential vs OpenMP** tab.
  - Run **C++ Sequential (1T)** vs **C++ OpenMP (8T, dynamic)** live on 4 shards -> show exact match + 8 balanced CPU thread bars.
  - Open **Benchmarks & Viva -> Part 2: OpenMP** -> highlight canonical `T1 = 1.87 s` (AC + Best performance), `4.01x` pair-kernel speedup (`1.79 s -> 0.446 s`) / `2.36x` E2E speedup (`0.793 s`, T2 honestly NOT MET end-to-end), `3.99x` scheduling win under clustered skew (`dynamic(1024)` `0.069 s` vs `static` `0.276 s`), Race Condition (`649–864` lost updates -> `0`), and `alignas(64)` False Sharing fix (`1.97x` at 8T).

- **2:30 – 5:00 | Distributed 3-Laptop C# SON Cluster & Live Crash Recovery (Umer — 233538):**
  - Open **3-Node Cluster** tab (or run `scripts\run_master.bat` + `run_worker_ahmad.bat` + `run_worker_umer.bat`).
  - Show all **24 partition tiles (`P00`–`P23`)** dynamically pulled across Abubakar, Ahmad, and Umer via C# TCP sockets calling `count_pairs.dll` via `[DllImport]` P/Invoke.
  - **Kill Worker 3 (Umer) live mid-run** (click `Kill Worker 3` or press `Ctrl+C` on Umer's laptop).
  - Point out: Master detects crash, reassigns Umer's partitions (dashed border), finishes Pass 1 & Pass 2, and prints **`EXACT MATCH (items, pairs, and 6,712 rules; max float diff = 0.00E+000)`**.

- **5:00 – 6:30 | Enriched Rules, Extensions & Scaling Evaluation (All 3 Members):**
  - Open **Rules** tab -> show brand/category/price-enriched product rules (`Apple`, `Samsung`) and `54` cross-category rules (`apparel.shoes.keds -> apparel.shoes`, lift `11.90x`).
  - Open **Benchmarks -> Part 3: Cluster & PCY** -> show PCY (`31%` pruning, exact), Strong/Weak scaling + Karp-Flatt, and answer instructor questions.
