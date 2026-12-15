# Design Changelog (CoBuy — CS-426 PDC)

Every deviation or extension from the submitted Part 1 Design Report is recorded here with its reason and experimental evidence.

---

## Entry 1 — Cluster Node Role Assignment & Confirmed Heterogeneous Hardware (15 December 2026)
- **Part 1 Design:** Laptop A (Master + Worker) was assigned to Muhammad Ahmad Ijaz; Laptop B (Worker) to Abubakar; Laptop C (Worker) to Muhammad Umer, assuming 4 physical cores per laptop (12 total cores).
- **Updated Assignment & Hardware:**
  - **Master + Worker:** Abubakar (233534) — Intel Core i5-1145G7 (**4 physical cores / 8 threads**), 16 GB RAM, Windows 11 Pro.
  - **Worker 2:** Muhammad Ahmad Ijaz (233566) — MECHREVO AMD Ryzen 5 7430U (**6 physical cores / 12 threads**), 16 GB RAM, 256 GB SSD, Windows 11 (64-bit).
  - **Worker 3:** Muhammad Umer (233538) — Dell Latitude 7400 Intel Core i7 8th Gen (**4 physical cores / 8 threads**), 16 GB RAM, 512 GB SSD (exact model/OS logged via `env_check.py`).
  - **Total Cluster Cores:** 4 + 6 + 4 = **14 physical cores (28 logical threads)**.
- **Reason:** The 5.28 GB raw dataset (`2019-Oct.csv`), MinGW-w64 `g++ 16.2.0` OpenMP toolchain, and primary build environment are hosted on Abubakar's laptop. Because the cluster is heterogeneous (6-core Ryzen + two 4-core Intel laptops), per-laptop timings differ naturally, which directly exercises our dynamic 24-partition pull queue (largest partitions first).
- **Impact on Architecture:** None. The three-laptop Master + Worker architecture (1 Master+Worker + 2 Workers over TCP port 5000) is unchanged.

## Entry 2 — Deterministic 64-bit Session Hashing for Partitions (15 December 2026)
- **Part 1 Design:** Specified `partition = hash(user_session) mod 24`.
- **Implementation Refinement:** Uses `blake2b(user_session, digest_size=8)` interpreted as an unsigned 64-bit integer modulo 24 instead of Python's built-in `hash()`.
- **Reason:** Python randomises `hash()` per process (`PYTHONHASHSEED`), which would produce different partition files across laptops or runs. A deterministic 64-bit hash guarantees identical partitions and reproducible results across Windows and Linux.

## Entry 3 — Complexity Extensions Planned for Evaluation (15 December 2026)
Based on instructor feedback to maintain high algorithmic and systems complexity on sparse, skewed retail data, the following measurable extensions are integrated alongside the exact Part 1 baseline:
1. **Apriori Pruning Metrics:** Explicitly measure and report how many candidate pairs are eliminated by single-item frequency pruning (`C(U, 2)` vs `C(m, 2)`).
2. **Basket-Size Skew & Optional Cap Analysis:** Measure full basket-size distribution (mean, median, p90, p99, max) and evaluate the runtime/accuracy trade-off of an optional basket-size cap (always applied identically to sequential and parallel runs when enabled).
3. **PCY Hash-Bucket Filter (Pass 1):** Implement and benchmark Pass 1 with and without a PCY hash-bucket bitmap to measure memory and runtime impact.
4. **Category-Level Market Basket Rules:** Extract `product_id -> category_code` mapping during preprocessing so rules can also be mined at the product-category level (e.g., `electronics.smartphone -> electronics.audio.headphone`).
