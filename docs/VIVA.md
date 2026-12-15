# CoBuy — Individual Viva Preparation Pack (45 Questions & Model Answers)

Each member must be able to explain the full C++17 + C# .NET architecture and defend their owned modules with real measured numbers.

---

## Part A — Muhammad Ahmad Ijaz (233566): Data, C++ Baseline, Correctness & Scaling (15 Q&A)

1. **Why did you switch from `cart + purchase` baskets to `view` baskets?**  
   In Part 1 we set an objective workload rule: if fewer than 20% of `cart + purchase` baskets contain 2+ items, switch to `view`. Profiling `2019-Oct.csv` gave only 8.3% multi-item baskets and 0 frequent pairs for `cart + purchase`, whereas `view` gave 49.97% multi-item baskets across 9,242,653 baskets and 3,356 frequent pairs (6,712 rules) at s = 0.01%.

2. **Why is this dataset computationally complex?**  
   Three measured reasons: (a) Pair explosion — 166,794 unique products create 13.91 billion possible pairs (~55.6 GB dense); Apriori pruning removes 99.9256% of them. (b) Skew — median basket size is 1, p99 is 20, max is 868 (376,278 pair updates in one session). (c) Sparsity — 108.23M raw pair operations yield only 3,356 frequent pairs.

3. **Why did you use deterministic 64-bit FNV-1a hashing instead of `std::hash` or `string.GetHashCode()`?**  
   `string.GetHashCode()` in .NET is randomized per process for HashDoS protection, and `std::hash` varies across compilers/platforms. Implementing the exact same 64-bit FNV-1a hash modulo 24 in both `cpp/include/cobuy_common.hpp` and `csharp/CoBuy.Common/PartitionReader.cs` guarantees identical shard placement across all 3 laptops.

4. **Why do both the sequential baseline and parallel/distributed runs read the 24 binary `.bin` shards instead of raw CSV?**  
   To ensure a fair speedup comparison. Parsing 5.28 GB of text CSV is a one-time preprocessing step (`cpp/src/preprocess.cpp`, 127.91 s in C++17). Reading the same 24 compact binary `.bin` files (`COBY` header + `int64` offsets + `int32` items, 176.5 MB total) isolates true parallel speedup.

5. **How do you prove the OpenMP and C# distributed outputs are 100% exact?**  
   First, `openmp_runner.exe --test-tiny` verifies exact counts, confidence, and lift on 10 hand-calculated baskets. Second, `--test-equal` and `RulesAndVerifier.CompareOutputDirs` verify byte-for-byte identity on `frequent_items.csv` and `frequent_pairs.csv` and 1e-12 floating-point tolerance on `rules.csv` against `results/baseline_full/` (0.00e+00 max diff across 20/20 repeated runs and all 5 fault scenarios).

6. **Why does the two-pass SON algorithm never miss a globally frequent pair?**  
   If a pair has global count >= s across N baskets, it cannot have local count < floor(s * N_i / N) in every partition i; otherwise summing all 24 partitions would be strictly less than s. Therefore every globally frequent pair is found in Pass 1 by at least one partition, and Pass 2 computes exact global counts to drop false positives.

7. **Why did you shift from the Part 1 Python host plan to pure C++17 + C# (.NET 10)?**  
   Our team studied C++ and C# in CS-426, not Python. Shifting preprocessing, sequential baseline, and OpenMP to C++17 and the distributed cluster and web dashboard to C# .NET 10 eliminated Python interpreter/GIL overhead (preprocessing dropped from 588 s to 127.9 s, sequential baseline from 75.9 s to canonical T1 = 1.87 s on AC/Best performance, and 3-worker loopback cluster from 7.68 s to 2.41–3.39 s) while letting every member explain every line of code. Recorded in `CHANGELOG_DESIGN.md`.

8. **What is the difference between Amdahl's Law and Gustafson's Law?**  
   Amdahl's Law models strong scaling (fixed dataset size; serial fraction f caps speedup at 1/f). Gustafson's Law models weak scaling (work grows proportionally with processors; scaled speedup grows linearly as p - f*(p-1)).

9. **What does the Karp-Flatt metric e tell you?**  
   e = (1/S - 1/p) / (1 - 1/p) measures the experimentally observed serial fraction. Constant e indicates an inherent serial bottleneck; rising e indicates growing parallel overhead (reduction, memory bandwidth, cache contention, or network synchronization).

10. **Why did you limit scope to pairs (k = 2) instead of triples (k = 3)?**  
    Counting pairs across 9.24M baskets already requires 36.4M frequent-pair updates and 39.5 MB per thread for the upper-triangular table. Keeping k = 2 bounds memory cleanly for 16 GB student laptops while generating 6,712 exact association rules.

11. **What happens when you apply a basket-size cap (cap = 50 or cap = 20)?**  
    Capping extreme sessions trims skew (max basket drops from 868 to 50 or 20), achieving ~99% pair recall at cap=50 and ~91% at cap=20. Because capping drops rare pairs in huge sessions, we keep uncapped (exact) as the default and apply any cap identically to sequential and parallel runs.

12. **How are all 9 columns of `2019-Oct.csv` utilized?**  
    `event_time` drives daily (Oct 1-31) and 24-hour peaks; `event_type` drives the view/cart/purchase funnel and basket selection; `product_id` is the core Apriori/SON item key; `category_id` preserves numeric taxonomy; `category_code` produces 54 cross-category rules; `brand` and `price` compute $229.96M purchase revenue, price tiers, and enrich all 6,712 product rules; `user_id` measures 3.02M unique shoppers; `user_session` groups baskets and hashes into 24 shards.

13. **Why did you add category-level rules alongside product-level rules?**  
    Individual product IDs are sparse across 166,794 items, so cross-category behaviour is often clearer at the `category_code` level (126 categories -> 54 rules, e.g., `apparel.shoes.keds -> apparel.shoes` with lift 11.90x).

14. **How does the binary `.bin` shard format work?**  
    Each `part_XX.bin` starts with a 4-byte magic (`COBY`), 8-byte `num_baskets`, and 8-byte `num_items`, followed by contiguous CSR arrays (`int64 offsets[num_baskets+1]` and `int32 items[num_items]`). Both C++ (`ifstream::read`) and C# (`BinaryReader`) load all 24 shards in ~0.1 s.

15. **What is the biggest remaining bottleneck in single-node end-to-end execution?**  
    Once OpenMP accelerates pair counting from 1.79 s (1T) down to 0.446 s (8T, 4.01x kernel speedup), the remaining serial overhead (0.091 s shard loading + 0.183 s single-item counting whose final merge is serial + decode/rules) totals ~0.35 s, capping 8-thread end-to-end speedup vs. canonical T1 (1.87 s) at 2.36x median / 2.60x min (so T2 is NOT MET end-to-end).

---

## Part B — Abubakar (233534): C++17 OpenMP Kernel, Concurrency & Web UI (15 Q&A)

1. **Why did you compile the OpenMP kernel as a shared library (`count_pairs.dll`)?**  
   Building `cpp/src/count_pairs.cpp` with `g++ -O3 -std=c++17 -fopenmp -shared` exports a clean `extern "C"` ABI that is linked directly by `cpp/src/openmp_runner.exe` AND called from our C# distributed workers via `[DllImport("count_pairs")]` P/Invoke — so single-node and distributed execution share the exact same high-performance OpenMP code.

2. **How does the upper-triangular pair array work and how much memory does it use?**  
   For m = 4,551 frequent items, every unordered pair (i < j) maps to flat index `i*(2*m - i - 1)/2 + (j - i - 1)`. Total size is `4,551 * 4,550 / 2 = 10,353,525` `int32` counters = 39.5 MB per thread (~316 MB for 8 threads, well within 16 GB RAM).

3. **How do you check whether an item in a basket is frequent inside C++?**  
   `freq_ids` is sorted ascending, so each basket item is looked up via a tight register-friendly binary search (`binary_search_id`, <= 13 comparisons for m = 4,551) with zero hash-table overhead.

4. **How did you eliminate race conditions without slowing down the inner loop with locks?**  
   Each OpenMP thread allocates its own private triangular array `priv[tid]` (`#pragma omp parallel` with `omp_get_thread_num()`). Threads update `priv[tid]` with zero locks or atomics, followed by a parallel `schedule(static)` reduction loop that sums all thread tables into `out_tri`.

5. **What happened in your Race Condition demo (`count_pairs_racy_omp`)?**  
   When 8 threads incremented one shared `out_tri` array without protection, concurrent read-modify-write updates collided and lost 649–864 updates per run across 403–512 mismatched cells. Replacing it with private tables + reduction produced 0 lost updates across 20/20 repeated runs.

6. **How is False Sharing different from a Race Condition?**  
   A race condition occurs when multiple threads write the same memory address unsafely, producing wrong answers. False sharing occurs when different threads write separate variables (`stats[tid]`) that happen to sit on the same 64-byte CPU cache line — the answer stays 100% exact, but cache-coherency ping-pong slows execution down.

7. **How did you fix False Sharing in C++17?**  
   We defined `struct alignas(64) PaddedCounter { volatile int64_t value; };` so every thread's counter occupies its own 64-byte cache line. Both versions produced the exact same pair count while padded slots eliminated cross-core cache invalidations.

8. **Compare OpenMP `static`, `dynamic`, and `guided` scheduling from your measurements.**  
   On hash-partitioned baskets, work is already spread randomly so `static` (0.057 s, 1.02x imbalance) and `dynamic(1024)` (0.054 s, 1.05x) are close. Under clustered skew (heavy baskets grouped together), `static` suffers 6.52x thread imbalance (0.276 s), whereas `dynamic(1024)` balances work to 1.36x imbalance in 0.069 s — 3.99x faster.

9. **Why did `guided(64)` behave like `static` under front-loaded clustered skew?**  
   OpenMP `guided` starts with huge chunks (~N / (2*T)) and shrinks them exponentially. When the heaviest baskets sit at index 0, Thread 0 gets a giant chunk full of heavy baskets before smaller chunks are ever handed out, causing 6.52x imbalance.

10. **What thread scaling did you observe on 1, 2, 4, and 8 threads (AC + Best performance, 9 repeats, CPU-2 pinned), and why is T2 NOT MET end-to-end?**  
    Our i5-1145G7 has 4 physical cores (8 logical threads). Kernel time dropped from 1.79 s (1T) -> 0.993 s (2T, 1.80x, KF=0.112) -> 0.593 s (4T, 3.01x, KF=0.110) -> 0.446 s (8T, 4.01x, KF(p=8)=0.142). End-to-end vs. canonical T1 (1.87 s med / 1.78 s min), 8 threads reach 0.793 s med (2.36x, 59.0% of 4C) and 0.684 s min (2.60x, 65.0% of 4C). Because T2 requires >= 3.0x and >= 70% vs. sequential baseline, T2 is honestly reported as **NOT MET (E2E 2.36x)**, with the 4.01x kernel speedup noted separately.

11. **How does the PCY Pass-1 hash filter work in `count_pairs_pcy_omp`?**  
    Pass A hashes every frequent-item pair `(i, j)` into 2,000,000 integer buckets (7.63 MB), then converts frequent buckets (`count >= min_count`) into a compact bitset. Pass B skips any pair whose bucket bit is 0, pruning ~31% of pair updates while maintaining 100% exact frequent pairs (3,356 pairs).

12. **How does C# call your C++ OpenMP DLL safely without memory leaks?**  
    `CoBuy.Common/NativeKernel.cs` registers a `NativeLibrary.SetDllImportResolver` pointing to `cpp/bin/count_pairs.dll` and invokes `[DllImport("count_pairs", CallingConvention = CallingConvention.Cdecl)]` passing pinned managed arrays (`int[]`, `long[]`) directly to C++. No unmanaged heap memory is returned across the boundary.

13. **How does the C# ASP.NET Core Web Dashboard stay responsive and allow killing long runs?**  
    `csharp/CoBuy.Web/Program.cs` spawns `cpp/bin/sequential.exe`, `openmp_runner.exe`, and `CoBuy.Cluster.exe` as child OS processes (`System.Diagnostics.Process`). Clicking Stop/Kill calls `Process.Kill(entireProcessTree: true)` so any active process terminates immediately.

14. **Why did you copy MinGW runtime DLLs (`libgomp-1.dll`, `libstdc++-6.dll`) into `cpp/bin/`?**  
    So `count_pairs.dll` and the C++ executables run cleanly via C# P/Invoke and on teammates' Windows 11 laptops without requiring MinGW PATH configuration.

15. **How does your Pass 2 C++ kernel (`count_candidates_omp`) avoid scanning all 10.35M pairs?**  
    It builds a compact CSR adjacency list over only the global SON Pass 1 candidate pairs (~3,500 pairs) and marks present candidate items per basket in a thread-local byte array, counting exact global frequencies in milliseconds.

---

## Part C — Muhammad Umer (233538): C# Distributed SON Cluster, TCP Protocol & Fault Tolerance (15 Q&A)

1. **Why did you build a custom C# TCP Master-Worker instead of using standard MPI?**  
   In standard MPI, if one worker process dies or a laptop loses Wi-Fi, the entire MPI communicator aborts (`MPI_ABORT`), violating the CCP fault-tolerance requirement. Custom C# `TcpListener`/`TcpClient` sockets isolate each worker connection so a crash triggers automatic task reassignment instead of job failure.

2. **Describe your TCP message framing protocol (`CoBuy.Common/Protocol.cs`).**  
   Every message uses a 4-byte big-endian length header (`BinaryPrimitives.WriteInt32BigEndian`) followed by a UTF-8 JSON payload. This prevents TCP stream fragmentation/coalescing bugs and lets us measure exact bytes transferred and serialization/network time per message.

3. **What are all the message types in CoBuy's protocol?**  
   `REGISTER` / `ACK`, `HEARTBEAT` / `HB_ACK`, `GET_TASK`, `TASK`, `WAIT`, `CANDIDATES`, `RESULT` / `RES_ACK`, `NEXT_JOB`, and `SHUTDOWN` (plus legacy `DONE`).

4. **How does Master schedule the 24 partitions to minimize stragglers?**  
   `TaskManager.GetNextTask` uses dynamic pull-based scheduling sorted by partition `total_pair_work` descending (largest-partition-first). Faster laptops (like Ahmad's 6-core Ryzen 5) naturally pull more shards than slower laptops, preventing tail stragglers.

5. **Why are there 24 partitions for 3 laptops instead of 3 partitions?**  
   With 3 partitions, killing 1 worker loses 33% of work and leaves 2 laptops waiting on 1 giant shard. With 24 partitions (~8 shards per laptop), killing 1 worker loses at most 1/24 (4.2%) of in-flight work, and remaining workers dynamically absorb the rest.

6. **How does failure detection work in `MasterNode.cs` and `WorkerNode.cs`?**  
   Two mechanisms work together: (a) immediate TCP socket disconnect detection in `HandleClient`'s `finally` block (< 1 ms on crash/Ctrl+C), and (b) a dedicated background heartbeat TCP stream sending `HEARTBEAT` every 2.0 s with a 5.5 s watchdog timeout (polled every 100 ms) in `TaskManager.CheckTimeouts` for silent hangs or Wi-Fi drops.

7. **What happens to in-flight tasks when a worker dies?**  
   `TaskManager.MarkWorkerDead` marks the worker `Alive = false`, scans all tasks with `State == "RUNNING"` and `WorkerId == deadWorker`, resets them to `State = "PENDING"`, and clears `WorkerId`. The next surviving worker calling `GET_TASK` pulls and recomputes them.

8. **What happens if a paused worker wakes up after 5.5 seconds and sends a late duplicate result?**  
   `TaskManager.MarkTaskDone` enforces **first-result-wins idempotency**: if `task.State == "DONE"`, it increments `DuplicatesIgnored`, returns `false`, and `MasterNode` does NOT add the duplicate counts into `_globalSingleCounts`/`_globalPairCounts`. Verified in Scenario 5 (`late_duplicate_gt5_5s`: `5.551 s` median / `5.602 s` max detection latency, **`dup = 1` on 5/5 runs**, `exact_match = True`).

9. **How does Master checkpointing and `--resume` work?**  
   After every accepted `RESULT`, `MasterNode.SaveCheckpoint` writes done task IDs, Pass 1 candidate unions, and Pass 2 partial global sums to a `.tmp` file under `_ckptLock` and atomically replaces the checkpoint file (`File.Move(..., overwrite: true)`). Restarting with `--resume` restores all completed tasks without recomputing them (verified in Scenario 5: 14 tasks resumed, `0.00` diff).

10. **What travels over the network and what stays local?**  
    The 176.5 MB binary shards (`part_00.bin .. part_23.bin`) stay locally on each laptop's SSD. Only tiny task descriptors, Pass 1 candidate sets, and Pass 2 count vectors cross TCP — total cluster traffic is only ~3.5-4.0 MB for the entire 42.45M-row job!

11. **How does the Pass 1 -> Pass 2 barrier work?**  
    When all Pass 1 tasks are `RUNNING` (none `PENDING`), idle workers receive `WAIT` (15 ms). Once the 24th Pass 1 result arrives, Master unions all local frequent items and pairs into `_candSingles` and `_candPairs`, advances `CurrentPass = 2`, and sends `CANDIDATES` once to each worker before assigning Pass 2 tasks.

12. **How do you prevent race conditions at the Pass 1 -> Pass 2 barrier and during concurrent checkpoints?**  
    `MasterNode.HandleClient` holds `_aggLock` across the entire `MarkTaskDone` + Pass 1/Pass 2 aggregation + `IsPassComplete(1)` barrier transition + checkpoint save (strict lock ordering `_aggLock -> _tm._lock -> _ckptLock`). This guarantees Pass 2 can never start before every Pass 1 worker's candidate pairs are merged and prevents concurrent `.tmp` file collisions.

13. **What did your TCP network probe (`CoBuy.Cluster net-probe`) measure, and how do you measure communication share accurately?**  
    On AC loopback, one-way latency alpha = 0.0576 ms and bulk bandwidth beta = 195.88 MB/s (real Wi-Fi hotspot alpha/beta will be measured across two laptops via `run_net_probe_wifi.bat`). `Protocol.RecvJson` starts its stopwatch *after* receiving the 4-byte length header so idle waiting for worker computation or barrier polling is never miscounted as communication, yielding an accurate uncapped 2.0%–6.3% communication share (< 15% Target T8 on loopback).

14. **Why does 8-thread OpenMP achieve 4.01x kernel speedup on a 4-physical-core CPU, and why do singles not scale with threads?**  
    Random increments into a 41 MB triangular pair table are **memory-latency bound** (frequent L3 cache misses); Hyper-Threading overlaps L3 stall cycles across 2 hardware threads per core, lifting kernel speedup from 3.01x (4T) to 4.01x (8T) with `Karp-Flatt(p=8) = 0.142`. Single-item counting dropped from 0.74 s to ~0.12–0.18 s because `OpenHashCounter` replaced `std::unordered_map`, NOT because of thread scaling (the final per-thread merge is serial).

15. **How does worker auto-reconnect work, and how do `--checkpoint-mode pass` vs. `task` and the 5.5 s timeout behave?**  
    `WorkerNode.Run` wraps its TCP loop in a 60-second auto-reconnect loop (and stays connected across `--repeats N` jobs via `NEXT_JOB` -> `SHUTDOWN`). `--checkpoint-mode pass` writes checkpoints at pass boundaries (fast, redoes the current pass on Master crash), while `task` writes after every task (more disk I/O, finer `--resume` granularity). With `HeartbeatTimeoutSec = 5.5 s` and a `100 ms` watchdog poll, silent-pause detection measured **5.551 s median / 5.602 s max** (strictly `<= 6.0 s`, meeting Target T6) with `dup = 1` on 5/5 runs.

16. **Why does the 3-worker distributed cluster (2.41–3.39 s) not achieve a 5x speedup over the 1.87 s C++ sequential baseline (Targets T3/T9), and why are T4/T5 marked PENDING?**  
    Switching from Python (`75.9 s`) to compiled C++17 (`T1 = 1.87 s` on AC/Best performance) shrank single-node compute by ~40x; exact two-pass SON performs two full data scans (`Pass 1 + Pass 2`) plus JSON/TCP coordination, so T3/T9 are honestly reported as NOT MET (detailed in Report Table 4b). Loopback scaling (`1.73x` strong, `+16.3%` weak growth with 1T/worker) runs multiple workers on one 4-core laptop (single-host thread scaling), so physical node-scaling targets T4, T5, T7, and Wi-Fi T8 remain **PENDING** until the 3-laptop hotspot run fills `results/physical_runs.csv`.
