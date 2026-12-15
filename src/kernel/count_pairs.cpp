/*
 * count_pairs.cpp — Native C++ OpenMP shared-memory counting kernels for CoBuy.
 *
 * Compiled into a shared library (count_pairs.dll on Windows, libcount_pairs.so
 * on Linux) and called from Python via ctypes without holding the Python GIL.
 *
 * Exported functions:
 *   1. count_pairs_omp         : Exact pair counting with private per-thread
 *                                triangular tables + parallel reduction; supports
 *                                OpenMP schedule(static), schedule(dynamic), and
 *                                schedule(guided).
 *   2. count_candidates_omp    : Exact Pass-2 SON counting over a candidate list.
 *   3. count_pairs_racy_omp    : Deliberate race-condition demo (unguarded shared
 *                                table writes) for Phase 2E comparison.
 *   4. bench_false_sharing_omp : Deliberate false-sharing demo (unpadded
 *                                stats[tid] vs. alignas(64) padded slots) on
 *                                real basket pair-check work for Phase 2E.
 *   5. count_pairs_pcy_omp     : Pass-1 PCY hash-bucket pre-filter + exact count.
 */

#include <algorithm>
#include <cstdint>
#include <cstring>
#include <vector>
#include <omp.h>

#ifdef _WIN32
  #define EXPORT_API extern "C" __declspec(dllexport)
#else
  #define EXPORT_API extern "C" __attribute__((visibility("default")))
#endif

struct alignas(64) PaddedCounter {
    int64_t value;
    char pad[56];
};

static inline int32_t find_freq_index(const int32_t* freq_ids, int32_t m, int32_t pid) {
    int32_t lo = 0;
    int32_t hi = m - 1;
    while (lo <= hi) {
        int32_t mid = lo + ((hi - lo) >> 1);
        int32_t val = freq_ids[mid];
        if (val == pid) return mid;
        if (val < pid) lo = mid + 1;
        else hi = mid - 1;
    }
    return -1;
}

static inline void process_basket_into_tri(
    const int32_t* items,
    int64_t start,
    int64_t end,
    const int32_t* freq_ids,
    int32_t m,
    const int64_t* row_bases,
    int32_t* local_tri,
    std::vector<int32_t>& f_idxs,
    int64_t& local_work
) {
    if (end - start < 2) return;
    f_idxs.clear();
    for (int64_t pos = start; pos < end; ++pos) {
        int32_t idx = find_freq_index(freq_ids, m, items[pos]);
        if (idx >= 0) {
            f_idxs.push_back(idx);
        }
    }
    const int32_t k = static_cast<int32_t>(f_idxs.size());
    if (k < 2) return;

    local_work += static_cast<int64_t>(k) * (k - 1) / 2;
    for (int32_t a = 0; a < k - 1; ++a) {
        const int64_t base = row_bases[f_idxs[a]];
        for (int32_t b = a + 1; b < k; ++b) {
            local_tri[base + f_idxs[b]] += 1;
        }
    }
}

/*
 * Exact multi-threaded pair counting over CSR (items, offsets).
 *
 * sched_mode:
 *   0 = static
 *   1 = dynamic (chunk_size)
 *   2 = guided  (chunk_size)
 */
EXPORT_API int32_t count_pairs_omp(
    const int32_t* items,
    const int64_t* offsets,
    int64_t n_baskets,
    const int32_t* freq_ids,
    int32_t m,
    int32_t num_threads,
    int32_t sched_mode,
    int32_t chunk_size,
    int32_t* out_tri,
    int64_t* out_thread_work,
    double* out_compute_sec,
    double* out_reduce_sec
) {
    if (m < 2 || n_baskets <= 0) {
        if (out_compute_sec) *out_compute_sec = 0.0;
        if (out_reduce_sec) *out_reduce_sec = 0.0;
        return 0;
    }

    if (num_threads < 1) num_threads = 1;
    if (chunk_size < 1) chunk_size = 64;

    const int64_t tri_size = static_cast<int64_t>(m) * (m - 1) / 2;
    std::vector<int64_t> row_bases(m);
    for (int32_t i = 0; i < m; ++i) {
        row_bases[i] = static_cast<int64_t>(i) * (2LL * m - i - 1) / 2 - (i + 1);
    }

    std::memset(out_tri, 0, static_cast<size_t>(tri_size) * sizeof(int32_t));
    std::vector<PaddedCounter> thread_work(static_cast<size_t>(num_threads));
    for (int32_t t = 0; t < num_threads; ++t) {
        thread_work[t].value = 0;
    }

    omp_set_dynamic(0);
    omp_set_num_threads(num_threads);

    // Fast path for 1 thread: write directly into out_tri with zero reduction cost
    if (num_threads == 1) {
        double t0 = omp_get_wtime();
        std::vector<int32_t> f_idxs;
        f_idxs.reserve(256);
        int64_t local_work = 0;
        const int64_t* rb = row_bases.data();

        for (int64_t b = 0; b < n_baskets; ++b) {
            process_basket_into_tri(
                items, offsets[b], offsets[b + 1],
                freq_ids, m, rb, out_tri, f_idxs, local_work
            );
        }
        double t1 = omp_get_wtime();
        if (out_thread_work) out_thread_work[0] = local_work;
        if (out_compute_sec) *out_compute_sec = t1 - t0;
        if (out_reduce_sec) *out_reduce_sec = 0.0;
        return 0;
    }

    // Multi-threaded path: thread 0 uses out_tri directly; threads 1..T-1 get private tables
    std::vector<std::vector<int32_t>> extra_tables(static_cast<size_t>(num_threads - 1));
    for (int32_t t = 1; t < num_threads; ++t) {
        extra_tables[t - 1].assign(static_cast<size_t>(tri_size), 0);
    }

    double t_comp_start = omp_get_wtime();
    const int64_t* rb = row_bases.data();

    #pragma omp parallel num_threads(num_threads)
    {
        const int tid = omp_get_thread_num();
        int32_t* local_tri = (tid == 0) ? out_tri : extra_tables[tid - 1].data();
        std::vector<int32_t> f_idxs;
        f_idxs.reserve(256);
        int64_t local_work = 0;

        if (sched_mode == 0) {
            #pragma omp for schedule(static) nowait
            for (int64_t b = 0; b < n_baskets; ++b) {
                process_basket_into_tri(
                    items, offsets[b], offsets[b + 1],
                    freq_ids, m, rb, local_tri, f_idxs, local_work
                );
            }
        } else if (sched_mode == 1) {
            #pragma omp for schedule(dynamic, chunk_size) nowait
            for (int64_t b = 0; b < n_baskets; ++b) {
                process_basket_into_tri(
                    items, offsets[b], offsets[b + 1],
                    freq_ids, m, rb, local_tri, f_idxs, local_work
                );
            }
        } else {
            #pragma omp for schedule(guided, chunk_size) nowait
            for (int64_t b = 0; b < n_baskets; ++b) {
                process_basket_into_tri(
                    items, offsets[b], offsets[b + 1],
                    freq_ids, m, rb, local_tri, f_idxs, local_work
                );
            }
        }

        thread_work[tid].value = local_work;
    }
    double t_comp_end = omp_get_wtime();

    // Parallel reduction across the triangular array
    double t_red_start = omp_get_wtime();
    #pragma omp parallel for schedule(static) num_threads(num_threads)
    for (int64_t idx = 0; idx < tri_size; ++idx) {
        int32_t sum = out_tri[idx];
        for (int32_t t = 1; t < num_threads; ++t) {
            sum += extra_tables[t - 1][idx];
        }
        out_tri[idx] = sum;
    }
    double t_red_end = omp_get_wtime();

    if (out_thread_work) {
        for (int32_t t = 0; t < num_threads; ++t) {
            out_thread_work[t] = thread_work[t].value;
        }
    }
    if (out_compute_sec) *out_compute_sec = t_comp_end - t_comp_start;
    if (out_reduce_sec) *out_reduce_sec = t_red_end - t_red_start;
    return 0;
}

/*
 * Pass-2 SON exact candidate counting kernel.
 * Counts only the C candidate pairs encoded via pair_to_cid[flat_idx] = cid (or -1).
 * Each thread keeps a tiny private count array of length C (fits in L1/L2 cache).
 */
EXPORT_API int32_t count_candidates_omp(
    const int32_t* items,
    const int64_t* offsets,
    int64_t n_baskets,
    const int32_t* cand_items,
    int32_t m_cand,
    const int32_t* pair_to_cid,
    int32_t num_candidates,
    int32_t num_threads,
    int32_t* out_counts,
    double* out_compute_sec
) {
    if (m_cand < 2 || num_candidates <= 0 || n_baskets <= 0) {
        if (out_compute_sec) *out_compute_sec = 0.0;
        return 0;
    }
    if (num_threads < 1) num_threads = 1;

    std::vector<int64_t> row_bases(m_cand);
    for (int32_t i = 0; i < m_cand; ++i) {
        row_bases[i] = static_cast<int64_t>(i) * (2LL * m_cand - i - 1) / 2 - (i + 1);
    }

    std::memset(out_counts, 0, static_cast<size_t>(num_candidates) * sizeof(int32_t));
    std::vector<std::vector<int32_t>> local_tables(
        static_cast<size_t>(num_threads),
        std::vector<int32_t>(static_cast<size_t>(num_candidates), 0)
    );

    omp_set_dynamic(0);
    omp_set_num_threads(num_threads);
    const int64_t* rb = row_bases.data();

    double t0 = omp_get_wtime();
    #pragma omp parallel num_threads(num_threads)
    {
        const int tid = omp_get_thread_num();
        int32_t* loc = local_tables[tid].data();
        std::vector<int32_t> f_idxs;
        f_idxs.reserve(256);

        #pragma omp for schedule(guided, 64) nowait
        for (int64_t b = 0; b < n_baskets; ++b) {
            int64_t start = offsets[b];
            int64_t end = offsets[b + 1];
            if (end - start < 2) continue;
            f_idxs.clear();
            for (int64_t pos = start; pos < end; ++pos) {
                int32_t idx = find_freq_index(cand_items, m_cand, items[pos]);
                if (idx >= 0) f_idxs.push_back(idx);
            }
            const int32_t k = static_cast<int32_t>(f_idxs.size());
            if (k < 2) continue;
            for (int32_t a = 0; a < k - 1; ++a) {
                const int64_t base = rb[f_idxs[a]];
                for (int32_t c = a + 1; c < k; ++c) {
                    int32_t cid = pair_to_cid[base + f_idxs[c]];
                    if (cid >= 0) {
                        loc[cid] += 1;
                    }
                }
            }
        }
    }

    for (int32_t t = 0; t < num_threads; ++t) {
        const int32_t* loc = local_tables[t].data();
        for (int32_t c = 0; c < num_candidates; ++c) {
            out_counts[c] += loc[c];
        }
    }
    double t1 = omp_get_wtime();
    if (out_compute_sec) *out_compute_sec = t1 - t0;
    return 0;
}

/*
 * Deliberate Race Condition Demo (Phase 2E):
 * Multiple threads update ONE shared triangular table without atomics or locks.
 * Produces lost updates and wrong counts compared to the sequential baseline.
 */
EXPORT_API int32_t count_pairs_racy_omp(
    const int32_t* items,
    const int64_t* offsets,
    int64_t n_baskets,
    const int32_t* freq_ids,
    int32_t m,
    int32_t num_threads,
    int32_t* out_tri,
    double* out_compute_sec
) {
    if (m < 2 || n_baskets <= 0) return 0;
    if (num_threads < 1) num_threads = 1;

    const int64_t tri_size = static_cast<int64_t>(m) * (m - 1) / 2;
    std::vector<int64_t> row_bases(m);
    for (int32_t i = 0; i < m; ++i) {
        row_bases[i] = static_cast<int64_t>(i) * (2LL * m - i - 1) / 2 - (i + 1);
    }

    std::memset(out_tri, 0, static_cast<size_t>(tri_size) * sizeof(int32_t));
    omp_set_dynamic(0);
    omp_set_num_threads(num_threads);
    const int64_t* rb = row_bases.data();

    double t0 = omp_get_wtime();
    #pragma omp parallel num_threads(num_threads)
    {
        std::vector<int32_t> f_idxs;
        f_idxs.reserve(256);
        int64_t dummy_work = 0;

        #pragma omp for schedule(static)
        for (int64_t b = 0; b < n_baskets; ++b) {
            // Intentional race: all threads increment the same out_tri without synchronisation
            process_basket_into_tri(
                items, offsets[b], offsets[b + 1],
                freq_ids, m, rb, out_tri, f_idxs, dummy_work
            );
        }
    }
    double t1 = omp_get_wtime();
    if (out_compute_sec) *out_compute_sec = t1 - t0;
    return 0;
}

/*
 * Deliberate False Sharing Demo (Phase 2E):
 * Precomputes the exact frequent-item pair count for each real basket, then
 * times the hot parallel counter accumulation loop where each thread increments
 * its OWN per-thread counter slot on every pair check:
 *   padded == 0 : volatile int64_t stats[tid] packed contiguously (8 bytes apart)
 *                 -> all threads share ONE 64-byte L1 cache line (false sharing!)
 *   padded == 1 : alignas(64) PaddedCounter stats[tid] (64 bytes apart)
 *                 -> each thread owns its own 64-byte cache line (zero false sharing).
 * Both modes produce 100% IDENTICAL exact counts, isolating cache-line contention
 * cleanly from race conditions and from binary-search overhead.
 */
EXPORT_API int64_t bench_false_sharing_omp(
    const int32_t* items,
    const int64_t* offsets,
    int64_t n_baskets,
    const int32_t* freq_ids,
    int32_t m,
    int32_t num_threads,
    int32_t padded,
    int32_t repeats,
    double* out_sec
) {
    if (num_threads < 1) num_threads = 1;
    if (num_threads > 64) num_threads = 64;
    if (repeats < 1) repeats = 1;

    // Precompute exact pair count per real basket outside the timed loop
    std::vector<int32_t> basket_pairs(static_cast<size_t>(n_baskets), 0);
    for (int64_t b = 0; b < n_baskets; ++b) {
        int64_t start = offsets[b];
        int64_t end = offsets[b + 1];
        if (end - start < 2) continue;
        int32_t k = 0;
        for (int64_t pos = start; pos < end; ++pos) {
            if (find_freq_index(freq_ids, m, items[pos]) >= 0) {
                ++k;
            }
        }
        if (k >= 2) {
            basket_pairs[b] = k * (k - 1) / 2;
        }
    }

    omp_set_dynamic(0);
    omp_set_num_threads(num_threads);

    alignas(64) volatile int64_t unpadded_stats[64];
    alignas(64) PaddedCounter padded_stats[64];
    for (int i = 0; i < 64; ++i) {
        unpadded_stats[i] = 0;
        padded_stats[i].value = 0;
    }

    const int32_t* bp = basket_pairs.data();
    double t0 = omp_get_wtime();
    for (int rep = 0; rep < repeats; ++rep) {
        #pragma omp parallel num_threads(num_threads)
        {
            const int tid = omp_get_thread_num();
            if (padded == 0) {
                #pragma omp for schedule(static)
                for (int64_t b = 0; b < n_baskets; ++b) {
                    int32_t cnt = bp[b];
                    for (int32_t c = 0; c < cnt; ++c) {
                        unpadded_stats[tid] = unpadded_stats[tid] + 1;
                    }
                }
            } else {
                volatile int64_t* slot = &padded_stats[tid].value;
                #pragma omp for schedule(static)
                for (int64_t b = 0; b < n_baskets; ++b) {
                    int32_t cnt = bp[b];
                    for (int32_t c = 0; c < cnt; ++c) {
                        *slot = *slot + 1;
                    }
                }
            }
        }
    }
    double t1 = omp_get_wtime();
    if (out_sec) *out_sec = t1 - t0;

    int64_t total = 0;
    for (int t = 0; t < num_threads; ++t) {
        total += (padded == 0) ? unpadded_stats[t] : padded_stats[t].value;
    }
    return total / repeats;
}

/*
 * PCY Pass-1 Hash-Bucket Filter + Exact Pair Counting (Phase 3E complexity extension).
 *   Step 1: Hash all frequent-item pairs into num_buckets buckets across OpenMP threads.
 *   Step 2: Build 1-bit bitmap marking frequent buckets (count >= min_count).
 *   Step 3: Count exact pairs only for pairs whose bucket bit is 1.
 * Outputs total_pairs_hashed, pairs_pruned_by_pcy, and frequent_buckets_count.
 */
EXPORT_API int32_t count_pairs_pcy_omp(
    const int32_t* items,
    const int64_t* offsets,
    int64_t n_baskets,
    const int32_t* freq_ids,
    int32_t m,
    int32_t min_count,
    int32_t num_buckets,
    int32_t num_threads,
    int32_t* out_tri,
    int64_t* out_pcy_stats,
    double* out_bucket_sec,
    double* out_count_sec
) {
    if (m < 2 || n_baskets <= 0 || num_buckets < 1) return 0;
    if (num_threads < 1) num_threads = 1;

    const int64_t tri_size = static_cast<int64_t>(m) * (m - 1) / 2;
    std::vector<int64_t> row_bases(m);
    for (int32_t i = 0; i < m; ++i) {
        row_bases[i] = static_cast<int64_t>(i) * (2LL * m - i - 1) / 2 - (i + 1);
    }

    omp_set_dynamic(0);
    omp_set_num_threads(num_threads);

    // Stage 1: Hash pairs into buckets (small per-thread table: num_buckets * 4 bytes)
    double t0 = omp_get_wtime();
    std::vector<std::vector<int32_t>> thread_buckets(
        static_cast<size_t>(num_threads),
        std::vector<int32_t>(static_cast<size_t>(num_buckets), 0)
    );

    #pragma omp parallel num_threads(num_threads)
    {
        const int tid = omp_get_thread_num();
        int32_t* buckets = thread_buckets[tid].data();
        std::vector<int32_t> f_idxs;
        f_idxs.reserve(256);

        #pragma omp for schedule(guided, 64) nowait
        for (int64_t b = 0; b < n_baskets; ++b) {
            int64_t start = offsets[b];
            int64_t end = offsets[b + 1];
            if (end - start < 2) continue;
            f_idxs.clear();
            for (int64_t pos = start; pos < end; ++pos) {
                int32_t idx = find_freq_index(freq_ids, m, items[pos]);
                if (idx >= 0) f_idxs.push_back(idx);
            }
            const int32_t k = static_cast<int32_t>(f_idxs.size());
            if (k < 2) continue;
            for (int32_t a = 0; a < k - 1; ++a) {
                uint64_t ia = static_cast<uint64_t>(f_idxs[a]);
                for (int32_t c = a + 1; c < k; ++c) {
                    uint64_t h = (ia * 1000003ULL + static_cast<uint64_t>(f_idxs[c])) % static_cast<uint64_t>(num_buckets);
                    buckets[h] += 1;
                }
            }
        }
    }

    // Reduce buckets and create compact bitmap
    std::vector<uint8_t> bitmap(static_cast<size_t>(num_buckets), 0);
    int64_t freq_buckets = 0;
    for (int32_t b = 0; b < num_buckets; ++b) {
        int32_t total = 0;
        for (int32_t t = 0; t < num_threads; ++t) {
            total += thread_buckets[t][b];
        }
        if (total >= min_count) {
            bitmap[b] = 1;
            freq_buckets += 1;
        }
    }
    double t1 = omp_get_wtime();

    // Stage 2: Exact counting only for pairs passing the PCY bitmap
    std::memset(out_tri, 0, static_cast<size_t>(tri_size) * sizeof(int32_t));
    std::vector<std::vector<int32_t>> extra_tables(static_cast<size_t>(num_threads > 1 ? num_threads - 1 : 0));
    for (int32_t t = 1; t < num_threads; ++t) {
        extra_tables[t - 1].assign(static_cast<size_t>(tri_size), 0);
    }

    std::vector<PaddedCounter> checked_per_t(static_cast<size_t>(num_threads));
    std::vector<PaddedCounter> pruned_per_t(static_cast<size_t>(num_threads));
    for (int32_t t = 0; t < num_threads; ++t) {
        checked_per_t[t].value = 0;
        pruned_per_t[t].value = 0;
    }

    const int64_t* rb = row_bases.data();
    const uint8_t* bm = bitmap.data();

    double t2 = omp_get_wtime();
    #pragma omp parallel num_threads(num_threads)
    {
        const int tid = omp_get_thread_num();
        int32_t* local_tri = (tid == 0) ? out_tri : extra_tables[tid - 1].data();
        std::vector<int32_t> f_idxs;
        f_idxs.reserve(256);
        int64_t loc_checked = 0;
        int64_t loc_pruned = 0;

        #pragma omp for schedule(guided, 64) nowait
        for (int64_t b = 0; b < n_baskets; ++b) {
            int64_t start = offsets[b];
            int64_t end = offsets[b + 1];
            if (end - start < 2) continue;
            f_idxs.clear();
            for (int64_t pos = start; pos < end; ++pos) {
                int32_t idx = find_freq_index(freq_ids, m, items[pos]);
                if (idx >= 0) f_idxs.push_back(idx);
            }
            const int32_t k = static_cast<int32_t>(f_idxs.size());
            if (k < 2) continue;
            for (int32_t a = 0; a < k - 1; ++a) {
                uint64_t ia = static_cast<uint64_t>(f_idxs[a]);
                const int64_t base = rb[f_idxs[a]];
                for (int32_t c = a + 1; c < k; ++c) {
                    loc_checked += 1;
                    uint64_t h = (ia * 1000003ULL + static_cast<uint64_t>(f_idxs[c])) % static_cast<uint64_t>(num_buckets);
                    if (bm[h]) {
                        local_tri[base + f_idxs[c]] += 1;
                    } else {
                        loc_pruned += 1;
                    }
                }
            }
        }
        checked_per_t[tid].value = loc_checked;
        pruned_per_t[tid].value = loc_pruned;
    }

    if (num_threads > 1) {
        #pragma omp parallel for schedule(static) num_threads(num_threads)
        for (int64_t idx = 0; idx < tri_size; ++idx) {
            int32_t sum = out_tri[idx];
            for (int32_t t = 1; t < num_threads; ++t) {
                sum += extra_tables[t - 1][idx];
            }
            out_tri[idx] = sum;
        }
    }
    double t3 = omp_get_wtime();

    int64_t total_checked = 0;
    int64_t total_pruned = 0;
    for (int32_t t = 0; t < num_threads; ++t) {
        total_checked += checked_per_t[t].value;
        total_pruned += pruned_per_t[t].value;
    }
    if (out_pcy_stats) {
        out_pcy_stats[0] = total_checked;
        out_pcy_stats[1] = total_pruned;
        out_pcy_stats[2] = freq_buckets;
    }
    if (out_bucket_sec) *out_bucket_sec = t1 - t0;
    if (out_count_sec) *out_count_sec = t3 - t2;
    return 0;
}
