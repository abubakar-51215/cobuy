# CoBuy — 5-to-7 Minute Live Demonstration Runbook

## Laptop Roles During the Demo
- **Abubakar (233534) — Master + Worker 1 (Main Screen / Projector):** Runs GUI / Master, explains OpenMP kernel & scaling, verifies exact output.
- **Muhammad Ahmad Ijaz (233566) — Worker 2:** Explains dataset (`42.4M` rows, `9.24M` baskets, skew), sequential baseline, Apriori pruning (`99.93%`), and scaling/Karp-Flatt results.
- **Muhammad Umer (233538) — Worker 3:** Connects Worker 3 over hotspot, kills Worker 3 live (`Ctrl+C`) during the fault-tolerance demo, explains heartbeats, task reassignment, idempotency, and master checkpointing.

---

## Minute-by-Minute Script (6 Minutes)

### Minute 0:00–1:00 — Problem & Dataset Proof (Ahmad)
1. Show `results/preprocessing_stats.csv` and `results/baseline_full/run_log.json`:
   - Real REES46 dataset: **42,448,764 rows (5.28 GB)** -> **9,242,653 view baskets** -> **24 binary partitions (176.5 MB)**.
   - Point out sparsity & skew: 166,794 products (13.91 billion unpruned pairs -> 99.93% eliminated by Apriori), max basket = **868 items** (376,278 pairs in one session).
2. Run quick paper-verified test:
   ```powershell
   python -m tests.test_tiny
   ```

### Minute 1:00–2:30 — Shared-Memory OpenMP & Fixes (Abubakar)
1. Show `src/kernel/count_pairs.cpp` (`#pragma omp parallel for schedule(dynamic, chunk_size)`, private tables + reduction, `alignas(64)`).
2. Show the three charts in GUI Tab 3 (`python -m src.gui.app`):
   - **Fig 1:** OpenMP kernel speedup `1 -> 2 -> 4 -> 8` threads + reduction time breakdown.
   - **Fig 2:** Scheduling comparison — `static` collapses to `6.52x` imbalance under clustered skew, `dynamic(1024)` achieves `2.59x` speedup & `1.09x` balance.
   - **Fig 3:** Race condition (`5,500–6,650` lost updates -> `0`) vs. False sharing (`alignas(64)` -> **2.16x** faster with exact output).

### Minute 2:30–5:00 — Live 3-Laptop Distributed Run + Live Worker Kill (Umer + Abubakar)
1. In **GUI Tab 1** (or terminal), start **Master** on Abubakar (`0.0.0.0:5000`) and connect **W1_Abubakar**, **W2_Ahmad**, **W3_Umer**.
   - *(Backup if hotspot has interference: switch GUI dropdown to **Local 3-Worker Demo** or run `python demo_failure.py`!)*
2. Watch Pass 1 progress bar climbing and all 3 workers showing `ALIVE`.
3. Around 30–40% progress, **Umer presses `Ctrl+C`** (or Abubakar clicks **Kill Worker 3 Live**).
4. Point out on screen:
   - Master detects failure (`socket_closed` or `heartbeat_timeout > 6s`).
   - Master re-queues W3's `RUNNING` task back to `PENDING`.
   - W1 & W2 automatically finish all remaining Pass 1 + Pass 2 tasks.
   - Green badge lights up: **`DONE — 100% EXACT MATCH! (max float diff = 0.00e+00)`**.

### Minute 5:00–6:00 — Rules Explorer & Complexity Extensions (All)
1. Switch to **GUI Tab 2 (Rules Explorer)** to show readable **Category-Level Rules** (e.g., smartphones -> headphones/cases) and **6,712 exact Product-Level Rules**.
2. Briefly show PCY hash-bucket pruning results and Basket-Cap skew trade-off table, then open for individual viva questions.
