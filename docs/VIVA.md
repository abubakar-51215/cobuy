# CoBuy — Individual Viva Preparation Pack (45 Questions & Model Answers)

Each member must be able to explain the whole system and defend their own modules with real measurements.

---

## Part A — Muhammad Ahmad Ijaz (233566): Data, Baseline, Correctness & Scaling (15 Q&A)

1. **Why did you switch from `cart + purchase` baskets to `view` baskets?**  
   In Part 1 we set an objective workload rule: if fewer than 20% of `cart + purchase` baskets contain 2+ items, switch to `view`. Profiling 2M rows of `2019-Oct.csv` gave only 8.3% multi-item baskets and 0 frequent pairs for `cart + purchase`, whereas `view` gave 50.9% multi-item baskets (49.97% across all 9.24M baskets) and 3,356 frequent pairs at `s = 0.01%`.

2. **Why is this dataset computationally complex?**  
   Three reasons measured directly on the full file: (a) **Pair explosion:** 166,794 unique products create 13.91 billion possible pairs (~55.6 GB dense); Apriori pruning removes 99.9256% of them. (b) **Severe skew:** median basket size is 1, p99 is 20, max is 868 (376,278 pair updates in a single basket). (c) **Sparsity:** 108.2M raw pair checks yield only 3,356 frequent pairs.

3. **Why did you use `blake2b(user_session)` instead of Python's `hash()`?**  
   Python randomizes `hash()` on every process start (`PYTHONHASHSEED`). Using a deterministic 64-bit `blake2b` hash modulo 24 guarantees identical partitions across all three laptops and across runs.

4. **Why do both `T1` and parallel runs read the 24 binary `.npz` files instead of raw CSV?**  
   To ensure a fair speedup comparison. If `T1` parsed 5.28 GB of text CSV while the parallel code read 176.5 MB of binary NumPy arrays, the speedup would conflate I/O format conversion with parallelism. One-time CSV preprocessing (588.45 s) is timed and reported separately.

5. **How do you prove the parallel and distributed results are 100% exact?**  
   First, `test_tiny.py` verifies exact counts, confidence, and lift on 10 hand-calculated baskets. Second, `test_equal.py` verifies byte-for-byte identity on `frequent_items.csv` and `frequent_pairs.csv` (exact integer counts) and `1e-12` tolerance on `rules.csv` against `results/baseline_full/`.

6. **Why does the two-pass SON algorithm never miss a globally frequent pair?**  
   If a pair has global count $\ge s$ across $N$ baskets, it cannot have local count $< \lfloor s N_i / N \rfloor$ in every partition $i$; otherwise summing all partitions would give strictly less than $s$. Thus every globally frequent pair is emitted in Pass 1 by at least one partition, and Pass 2 computes exact global counts to remove false positives.

7. **Why did you limit scope to pairs (`k = 2`) instead of triples (`k = 3`)?**  
   Counting pairs across 9.24M baskets already requires 36.4M frequent-pair updates and 96.0% of the Python baseline runtime (`72.90 s` of `75.90 s`). Fixing `k = 2` keeps memory bounded (39.5 MB per thread) while generating 6,712 association rules (`A -> B`).

8. **What is the difference between Amdahl's Law and Gustafson's Law?**  
   Amdahl's Law models **strong scaling** (fixed dataset size; serial fraction $f$ puts a hard ceiling $1/f$ on speedup). Gustafson's Law models **weak scaling** (dataset size grows proportionally with processors; scaled speedup grows linearly as $p - f(p-1)$).

9. **What does the Karp-Flatt metric $e$ tell you?**  
   $e = (1/S - 1/p)/(1 - 1/p)$ estimates the experimentally observed serial fraction. If $e$ stays constant as $p$ increases, scaling is limited by the inherent serial fraction. If $e$ grows with $p$, parallel overhead (reduction, cache contention, load imbalance, or network traffic) is increasing.

10. **Why did you report both Python speedup and C++ 1-thread speedup?**  
    Moving the loop from Python (`72.90 s`) to 1-thread C++ removes interpreter overhead (language speedup). Measuring $S(p) = T_{\text{cpp}}(1) / T_{\text{cpp}}(p)$ isolates true parallel speedup honestly.

11. **What happens when you apply a basket-size cap (e.g., `cap=50` or `cap=20`)?**  
    Capping very large baskets trims extreme skew (reducing pair checks and runtime), but slightly lowers recall on rare pairs that appear mostly in giant browsing sessions. Any cap must be applied identically to sequential and parallel runs, and we keep `cap=0` (exact) as the default.

12. **Why did you add category-level rules?**  
    In multi-category retail, individual product IDs are sparse (two customers buy different phone models), so product-level rules can miss broader shopping habits. Mapping `product_id -> category_code` reveals clear cross-category links (e.g., smartphones, headphones, clocks).

13. **Why did you run every experiment at least 5 times and take the median?**  
    Student laptops run background OS tasks and dynamic CPU frequency scaling (Turbo Boost). Taking the median of 5 runs rejects single-run outliers without hiding variance (all raw runs are saved in CSVs).

14. **How does your 6-core Ryzen laptop affect cluster balance?**  
    Because Ahmad's laptop has 6 physical cores while Abubakar's and Umer's have 4 physical cores, a static 1/3 split would leave Ahmad idle waiting for slower nodes. With 24 tasks pulled dynamically (largest first), Ahmad automatically completes more partitions.

15. **What is the main limitation of the current baseline and scaling design?**  
    Once C++ OpenMP shrinks pair counting to ~1 s, single-threaded Python stages (`load_partitions`, `count_singles`, rule formatting) dominate single-node end-to-end time (Amdahl's bottleneck). In the distributed version, distributing partitions across 3 laptops also parallelizes loading and single-counting.

---

## Part B — Abubakar (233534): Shared Memory, OpenMP, Scheduling & Bottlenecks (15 Q&A)

1. **Why did you write the counting kernel in C++ OpenMP instead of Python `threading` or Numba `prange`?**  
   Python `threading` is blocked by the Global Interpreter Lock (GIL), so CPU-bound threads cannot run in parallel. Numba's `prange` does not expose OpenMP's `schedule(static)`, `schedule(dynamic)`, and `schedule(guided)` clauses. Calling a C++ OpenMP `.dll` via `ctypes` releases the GIL and gives genuine OpenMP scheduling and `alignas(64)` control.

2. **How does the triangular pair array work and how much memory does it use?**  
   After renumbering the $m = 4,551$ frequent items to `0..m-1`, every pair `(i, j)` with $i < j$ maps to `i*(2*m - i - 1)/2 + (j - i - 1)`. This needs $m(m-1)/2 = 10,353,525$ `int32` values = **39.5 MB per thread** (316 MB for 8 threads, fitting easily in 16 GB RAM).

3. **How do you find whether a basket item is frequent inside C++?**  
   We keep `freq_ids[0..m-1]` sorted (only 18 KB — fits completely inside L1 cache!) and use binary search (`find_freq_index`), avoiding any Python dictionary overhead or giant hash table.

4. **How did you eliminate race conditions without slowing down the inner loop with locks?**  
   Each OpenMP thread updates its **own private triangular table** with zero locks inside the basket loop. After the parallel loop ends, a second parallel `#pragma omp parallel for` performs a clean reduction summing all private tables into `out_tri`.

5. **What happened in your Race Condition demo (Experiment E3)?**  
   When 8 threads incremented a single shared table without locks, every run lost **5,500 to 6,650 updates**, corrupted **2,000+ pair entries** (max error > 300), and dropped frequent pairs non-deterministically. Switching to private tables + reduction brought errors to **0** across 20 consecutive runs (`test_equal.py --repeat-races 20`).

6. **How is False Sharing different from a Race Condition?**  
   A **race condition** is a correctness bug where threads write to the **same variable** without synchronization, producing wrong answers. **False sharing** is a performance bug where threads write to **different variables** (like `stats[0]`, `stats[1]`) that sit on the **same 64-byte CPU cache line**, causing constant L1 cache invalidation (MESI ping-pong) while still producing the exact right answer.

7. **How did you fix False Sharing and what was the before/after improvement?**  
   We replaced contiguous `int64_t stats[64]` with `struct alignas(64) PaddedCounter { int64_t value; char pad[56]; };` so each thread owns a separate 64-byte cache line. On 8 threads, time dropped from **80 ms to 37 ms (2.16x speedup)** with 100% identical exact counts (`6,090,737`).

8. **Compare `static`, `dynamic`, and `guided` OpenMP scheduling from your measurements.**  
   On our `hash_partitioned` data, `static` (0.310 s, 1.01x imbalance) and `dynamic(1024)` (0.315 s, 1.07x) were nearly tied because session hashing already spread big baskets evenly. On `skewed_clustered` data, `static` collapsed to **0.838 s (6.52x imbalance; Thread 0 got 0 pairs, Thread 7 got 29.68M)**, whereas **`dynamic(1024)`** restored balance to **1.095x** and ran **2.59x faster (0.323 s)**.

9. **Why was `dynamic(1024)` faster than `dynamic(64)` and `guided(64)`?**  
   With 9.24M baskets, `dynamic(64)` forces 144,416 atomic chunk grabs from the OpenMP runtime queue (higher scheduling overhead). `guided(64)` assigns very large initial chunks (`N/(2T)`), which can over-assign skewed tail regions. `dynamic(1024)` hits the sweet spot between low queue contention and fine load balance.

10. **Why did 8 threads beat 4 threads on your 4-physical-core laptop?**  
    Each thread performs random writes into a 39.5 MB array that exceeds the i5-1145G7's 8 MB L3 cache, causing frequent DRAM stalls. Intel Hyper-Threading (SMT) hides part of that memory latency by running a second hardware thread on the same core while the first waits on RAM.

11. **Where does single-node scaling stop and why?**  
    Inside the kernel, reduction overhead grows with thread count (`0 ms` at 1T -> `38 ms` at 8T) and memory bandwidth saturates across 316 MB of private tables. End-to-end single-node scaling flattens around `2.14x` because the remaining sequential stages (`load_partitions`, `count_singles`, rule writing) dominate once pair counting drops to ~1 s.

12. **How does the Pass-2 candidate kernel (`count_candidates_omp`) save memory and time?**  
    Instead of allocating 39.5 MB per thread, each thread allocates only `C` integers (for ~4,000–6,000 candidate pairs = ~20 KB, fitting inside L1 cache!) and looks up candidate IDs in a read-only index map.

13. **How does the PCY hash-bucket filter work in `count_pairs_pcy_omp`?**  
    In Pass 1, pairs are first hashed into `B` buckets (`(i*1000003 + j) % B`) using a tiny table (`B * 4` bytes). Only buckets with total count $\ge s$ get a `1` bit in a compact bitmap; pairs hashing to `0`-buckets are guaranteed infrequent and skipped in exact counting.

14. **Why did you parallelize the final reduction loop in C++?**  
    Summing 7 extra tables of 10.35M ints on 1 thread scans ~316 MB serially. Splitting `idx = 0..tri_size-1` across `#pragma omp parallel for schedule(static)` utilizes full multi-core memory bandwidth and keeps reduction under 38 ms.

15. **How does `wrapper.py` avoid DLL loading errors on Windows laptops?**  
    We link `-static-libgcc -static-libstdc++` in `build.bat` and call `os.add_dll_directory()` for both `src/kernel/` and the MinGW `g++` bin folder so `libgomp-1.dll` is always found automatically.

---

## Part C — Muhammad Umer (233538): Distributed Cluster, Sockets & Fault Tolerance (15 Q&A)

1. **Why did you build a custom TCP Master-Worker instead of using MPI?**  
   Standard MPI aborts the entire job if any single rank/process crashes, violating the live fault-tolerance requirement unless full checkpoint-and-restart is engineered around it. Our TCP Master-Worker survives live worker kills with zero job abort and loses at most 1 running task (`1/24 = 4.2%`).

2. **Why not Apache Spark FPGrowth?**  
   Spark hides partitioning, scheduling, communication, and recovery inside a heavy JVM framework, leaving very little student-written PDC code to defend in the viva. Our custom TCP implementation makes every protocol message, lock, barrier, and recovery path transparent.

3. **Explain the exact message protocol between Master and Workers.**  
   Every TCP frame has a 4-byte big-endian length header followed by UTF-8 JSON (never `pickle`, which is unsafe over networks). Messages: `REGISTER`, `GET_TASK`, `TASK`, `CANDIDATES`, `RESULT`, `HEARTBEAT`, `WAIT`, `DONE`, plus `PING`/`BULK_TEST` for network probing.

4. **Why are all 24 partition files replicated locally on all three laptops?**  
   First, raw data (176.5 MB) never crosses Wi-Fi during a run — total network traffic for the entire 42.4M-row job is only **~3.84 MB**! Second, if any worker crashes, **any** surviving laptop already has the partition file needed to immediately rerun its task.

5. **Why does the heartbeat run on a separate thread and separate TCP connection?**  
   When a worker is executing a heavy C++ OpenMP task, its main thread is busy inside the kernel. A dedicated background heartbeat thread sends `HEARTBEAT` every 2 seconds independently, preventing false-positive timeout kills during heavy computation.

6. **How is a worker failure detected and how fast?**  
   Two paths: (a) **Immediate disconnect:** if the worker process crashes or is killed (`Ctrl+C`), the OS closes the TCP socket and the Master detects it almost instantaneously (`< 0.1 s`). (b) **Silent hang / network drop:** the Master's heartbeat monitor checks every 0.5 s and marks any worker dead if no heartbeat arrives for **6 seconds** (measured `6.12 s` in our `late_duplicate` test).

7. **What happens to a dead worker's tasks?**  
   The Master tracks every task as `PENDING`, `RUNNING`, or `DONE` under a thread-safe lock. Completed (`DONE`) tasks from the dead worker are kept safely at the Master. Any `RUNNING` task owned by the dead worker is moved back to `PENDING` so the next `GET_TASK` from a surviving worker picks it up.

8. **What if a worker was only paused (not dead), wakes up late, and sends a duplicate `RESULT`?**  
   Every task is **deterministic and idempotent** (re-running partition `i` always yields identical counts). The Master enforces **first-result-wins**: if `task.state == "DONE"`, the late result is ignored and counted in `duplicates_ignored` (verified in `test_fault.py` `late_duplicate`: `dups_ignored = 1`, zero double-counting!).

9. **How is the Pass 1 -> Pass 2 barrier implemented?**  
   Pass 2 cannot start until every partition's local candidates are unioned. When Pass 1 has no `PENDING` tasks left but some are still `RUNNING`, idle workers asking for `GET_TASK` receive `WAIT` (sleep 150 ms) until all 24 Pass-1 tasks are `DONE`. Then the Master builds `cand_singles` and `cand_pairs`, flips `current_pass = 2`, and sends `CANDIDATES` once per worker.

10. **What happens if the Master itself crashes?**  
    After every finished task, the Master atomically writes `master_checkpoint.json` (using temp-file + `os.replace` protected by `ckpt_lock`). Restarting with `--resume` loads completed Pass-1/Pass-2 results and only dispatches unfinished tasks (verified in `master_checkpoint_resume`: resumed 12 DONE tasks, 100% exact output).

11. **What concurrency bug did you catch while building Master checkpointing?**  
    When two worker handler threads finished tasks simultaneously on Windows, concurrent writes to the same `.tmp` checkpoint file triggered a `PermissionError` (`WinError 32`). Wrapping `_save_checkpoint()` with a dedicated `self.ckpt_lock` resolved it cleanly.

12. **How do you balance load across 3 heterogeneous laptops (6C Ryzen + two 4C Intel)?**  
    We split the dataset into **24 partitions** (8x more tasks than workers) sorted **largest-pair-work-first** and use **dynamic pull scheduling**. Faster laptops naturally pull more tasks, and no giant partition is left as a straggler at the end.

13. **How do you measure computation time and communication time separately?**  
    Each worker times `load_s` and `compute_s` around the OpenMP kernel and sends them inside `RESULT`. Both `send_msg` and `recv_msg` in `protocol.py` wrap socket I/O with `time.perf_counter()` and count exact bytes, logged in `run_log.json`.

14. **How do you measure network constants $\alpha$ (latency) and $\beta$ (1/bandwidth)?**  
    `bench/net_probe.py` sends 200 tiny `PING`/`PONG` messages (median RTT / 2 = $\alpha$) and 10 x 1 MB `BULK_TEST` messages (median transfer time / MB = $\beta$), letting us plug real Wi-Fi values into $T_{\text{comm}} = n_{\text{msg}}\alpha + \beta \cdot \text{bytes}$.

15. **What are the main limitations of the distributed architecture and how could it be improved?**  
    (a) The Master is still a single point of failure requiring manual `--resume` (could be improved with Raft/ZooKeeper leader election). (b) Replicating 176 MB partitions works for 3–10 laptops, not petabytes (would require HDFS/object storage). (c) Pass-2 JSON serialization could be replaced with binary NumPy buffers + zlib compression if candidate lists grow very large.
