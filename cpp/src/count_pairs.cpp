// CoBuy shared-memory OpenMP kernel, built as count_pairs.dll (Windows) or
// libcount_pairs.so (Linux). Exposes a plain C ABI that is linked by
// openmp_runner.exe and called from the C# cluster through P/Invoke.
//
// Every per-basket operation goes through the same helpers used by the
// sequential baseline (gather_frequent / add_basket_pairs / OpenHashCounter),
// so 1-thread OpenMP and the baseline do identical work.

#include "cobuy_common.hpp"
#include "sysinfo.hpp"

#include <omp.h>

#ifdef _WIN32
#define COBUY_API extern "C" __declspec(dllexport)
#else
#define COBUY_API extern "C"
#endif

using cobuy::OpenHashCounter;
using cobuy::add_basket_pairs;
using cobuy::bsearch_freq;
using cobuy::gather_frequent;

// ---------------------------------------------------------------------------
// 0. Hardware info (so C# does not have to guess physical cores)
// ---------------------------------------------------------------------------
COBUY_API int32_t cobuy_physical_cores() { return cobuy::detect_physical_cores(); }
COBUY_API int32_t cobuy_logical_threads() { return cobuy::detect_logical_threads(); }
COBUY_API double cobuy_ram_gb() { return cobuy::detect_ram_gb(); }
COBUY_API int32_t cobuy_ac_power() {
    std::string p = cobuy::detect_ac_power();
    return p == "AC" ? 1 : (p == "Battery" ? 0 : -1);
}

// ---------------------------------------------------------------------------
// 1. Parallel single-item counting: one private open-addressing table per
//    thread (no sharing, no locks), merged into one table at the end.
//    Writes up to out_cap (id, count) pairs; returns the number of unique ids
//    or -1 if out_cap is too small.
// ---------------------------------------------------------------------------
COBUY_API int32_t count_singles_omp(
    const int32_t* items,
    int64_t n_items,
    int32_t num_threads,
    int32_t* out_ids,
    int32_t* out_counts,
    int32_t out_cap,
    double* out_sec
) {
    if (num_threads < 1) num_threads = 1;
    auto t0 = std::chrono::steady_clock::now();

    std::vector<OpenHashCounter> local(static_cast<size_t>(num_threads), OpenHashCounter(1));

    #pragma omp parallel num_threads(num_threads)
    {
        const int tid = omp_get_thread_num();
        OpenHashCounter& tab = local[tid];
        tab.reset(19); // first touch by the owning thread
        #pragma omp for schedule(static)
        for (int64_t i = 0; i < n_items; ++i) tab.add(items[i]);
    }

    OpenHashCounter merged(19);
    for (int t = 0; t < num_threads; ++t) {
        const auto& tab = local[t];
        for (size_t i = 0; i < tab.keys.size(); ++i) {
            if (tab.keys[i] >= 0) merged.add(tab.keys[i], tab.counts[i]);
        }
    }

    int32_t n = 0;
    for (size_t i = 0; i < merged.keys.size(); ++i) {
        if (merged.keys[i] < 0) continue;
        if (n >= out_cap) return -1;
        out_ids[n] = merged.keys[i];
        out_counts[n] = merged.counts[i];
        ++n;
    }
    auto t1 = std::chrono::steady_clock::now();
    if (out_sec) *out_sec = std::chrono::duration<double>(t1 - t0).count();
    return n;
}

// ---------------------------------------------------------------------------
// 2. Thread-safe pair counting: private upper-triangular table per thread,
//    then a parallel reduction. schedule_type: 0 static, 1 dynamic, 2 guided.
// ---------------------------------------------------------------------------
COBUY_API int32_t count_pairs_omp(
    const int32_t* items,
    const int64_t* offsets,
    int64_t num_baskets,
    const int32_t* freq_ids,
    int32_t m,
    int32_t num_threads,
    int32_t schedule_type,
    int32_t chunk_size,
    int32_t* out_tri,
    int64_t* out_thread_work,
    double* out_compute_sec,
    double* out_reduce_sec
) {
    if (m < 2 || num_baskets <= 0) {
        if (out_compute_sec) *out_compute_sec = 0.0;
        if (out_reduce_sec) *out_reduce_sec = 0.0;
        return 0;
    }
    if (num_threads < 1) num_threads = 1;
    if (chunk_size < 1) chunk_size = 64;

    const int64_t tri_size = static_cast<int64_t>(m) * (m - 1) / 2;
    std::vector<int64_t> work(static_cast<size_t>(num_threads), 0);

    const int phys_cores = cobuy::detect_physical_cores();
    const int log_threads = cobuy::detect_logical_threads();
    const char* pin_env = std::getenv("COBUY_PIN_THREADS");
    const bool do_pin = (pin_env != nullptr && pin_env[0] == '1');

    if (num_threads == 1) {
        if (do_pin) cobuy::pin_thread_spread(0, phys_cores, log_threads);
        std::memset(out_tri, 0, static_cast<size_t>(tri_size) * sizeof(int32_t));
        auto t0 = std::chrono::steady_clock::now();
        int64_t local_ops = 0;
        std::vector<int32_t> buf(64);
        for (int64_t b = 0; b < num_baskets; ++b) {
            const int64_t s = offsets[b], e = offsets[b + 1];
            if (e - s < 2) continue;
            const int k = gather_frequent(items, s, e, freq_ids, m, buf);
            if (k < 2) continue;
            local_ops += static_cast<int64_t>(k) * (k - 1) / 2;
            add_basket_pairs(buf.data(), k, m, out_tri);
        }
        auto t1 = std::chrono::steady_clock::now();
        work[0] = local_ops;
        if (out_thread_work) out_thread_work[0] = work[0];
        if (out_compute_sec) *out_compute_sec = std::chrono::duration<double>(t1 - t0).count();
        if (out_reduce_sec) *out_reduce_sec = 0.0;
        return 0;
    }

    std::vector<std::vector<int32_t>> priv(static_cast<size_t>(num_threads));
    #pragma omp parallel num_threads(num_threads)
    {
        // Pin each OpenMP thread to a distinct physical core when COBUY_PIN_THREADS=1
        // (enabled in single-node Part 2 benchmarks; left off in multi-worker loopback so workers don't collide on core 0).
        if (do_pin) cobuy::pin_thread_spread(omp_get_thread_num(), phys_cores, log_threads);
        priv[omp_get_thread_num()].assign(static_cast<size_t>(tri_size), 0);
    }

    auto t0 = std::chrono::steady_clock::now();

    #pragma omp parallel num_threads(num_threads)
    {
        const int tid = omp_get_thread_num();
        int32_t* local_tri = priv[tid].data();
        int64_t local_ops = 0;
        std::vector<int32_t> buf(64);

        if (schedule_type == 0) {
            #pragma omp for schedule(static)
            for (int64_t b = 0; b < num_baskets; ++b) {
                const int64_t s = offsets[b], e = offsets[b + 1];
                if (e - s < 2) continue;
                const int k = gather_frequent(items, s, e, freq_ids, m, buf);
                if (k < 2) continue;
                local_ops += static_cast<int64_t>(k) * (k - 1) / 2;
                add_basket_pairs(buf.data(), k, m, local_tri);
            }
        } else if (schedule_type == 1) {
            #pragma omp for schedule(dynamic, chunk_size)
            for (int64_t b = 0; b < num_baskets; ++b) {
                const int64_t s = offsets[b], e = offsets[b + 1];
                if (e - s < 2) continue;
                const int k = gather_frequent(items, s, e, freq_ids, m, buf);
                if (k < 2) continue;
                local_ops += static_cast<int64_t>(k) * (k - 1) / 2;
                add_basket_pairs(buf.data(), k, m, local_tri);
            }
        } else {
            #pragma omp for schedule(guided, chunk_size)
            for (int64_t b = 0; b < num_baskets; ++b) {
                const int64_t s = offsets[b], e = offsets[b + 1];
                if (e - s < 2) continue;
                const int k = gather_frequent(items, s, e, freq_ids, m, buf);
                if (k < 2) continue;
                local_ops += static_cast<int64_t>(k) * (k - 1) / 2;
                add_basket_pairs(buf.data(), k, m, local_tri);
            }
        }
        work[tid] = local_ops;
    }

    auto t1 = std::chrono::steady_clock::now();

    if (num_threads == 1) {
        std::memcpy(out_tri, priv[0].data(), static_cast<size_t>(tri_size) * sizeof(int32_t));
    } else {
        #pragma omp parallel for num_threads(num_threads) schedule(static)
        for (int64_t idx = 0; idx < tri_size; ++idx) {
            int32_t sum = 0;
            for (int t = 0; t < num_threads; ++t) sum += priv[t][idx];
            out_tri[idx] = sum;
        }
    }

    auto t2 = std::chrono::steady_clock::now();
    if (out_thread_work) {
        for (int t = 0; t < num_threads; ++t) out_thread_work[t] = work[t];
    }
    if (out_compute_sec) *out_compute_sec = std::chrono::duration<double>(t1 - t0).count();
    if (out_reduce_sec) *out_reduce_sec = std::chrono::duration<double>(t2 - t1).count();
    return 0;
}

// ---------------------------------------------------------------------------
// 3. SON Pass 2: exact counts of a global candidate-pair list.
// ---------------------------------------------------------------------------
COBUY_API int32_t count_candidates_omp(
    const int32_t* items,
    const int64_t* offsets,
    int64_t num_baskets,
    const int32_t* cand_items,
    int32_t m_cand,
    const int32_t* cand_pair_flat, // 2 * num_cand_pairs indices into cand_items
    int32_t num_cand_pairs,
    int32_t num_threads,
    int32_t* out_counts,
    double* out_compute_sec
) {
    if (num_cand_pairs <= 0 || m_cand < 2 || num_baskets <= 0) {
        if (out_compute_sec) *out_compute_sec = 0.0;
        return 0;
    }
    if (num_threads < 1) num_threads = 1;

    // CSR adjacency: item index a -> (item index b, candidate position)
    std::vector<int32_t> deg(static_cast<size_t>(m_cand) + 1, 0);
    for (int32_t p = 0; p < num_cand_pairs; ++p) {
        const int32_t ia = cand_pair_flat[2 * p];
        if (ia >= 0 && ia < m_cand) deg[ia + 1]++;
    }
    for (int32_t i = 0; i < m_cand; ++i) deg[i + 1] += deg[i];
    std::vector<int32_t> adj_b(static_cast<size_t>(num_cand_pairs), 0);
    std::vector<int32_t> adj_pid(static_cast<size_t>(num_cand_pairs), 0);
    std::vector<int32_t> cursor = deg;
    for (int32_t p = 0; p < num_cand_pairs; ++p) {
        const int32_t ia = cand_pair_flat[2 * p];
        const int32_t pos = cursor[ia]++;
        adj_b[pos] = cand_pair_flat[2 * p + 1];
        adj_pid[pos] = p;
    }

    std::vector<std::vector<int32_t>> priv(static_cast<size_t>(num_threads));
    auto t0 = std::chrono::steady_clock::now();

    #pragma omp parallel num_threads(num_threads)
    {
        const int tid = omp_get_thread_num();
        priv[tid].assign(static_cast<size_t>(num_cand_pairs), 0);
        int32_t* lc = priv[tid].data();
        std::vector<int32_t> present;
        present.reserve(64);
        std::vector<uint8_t> mark(static_cast<size_t>(m_cand), 0);

        #pragma omp for schedule(dynamic, 1024)
        for (int64_t b = 0; b < num_baskets; ++b) {
            const int64_t s = offsets[b], e = offsets[b + 1];
            if (e - s < 2) continue;
            present.clear();
            for (int64_t pos = s; pos < e; ++pos) {
                const int32_t idx = bsearch_freq(cand_items, m_cand, items[pos]);
                if (idx >= 0 && !mark[idx]) {
                    mark[idx] = 1;
                    present.push_back(idx);
                }
            }
            if (present.size() >= 2) {
                for (int32_t ia : present) {
                    for (int32_t k = deg[ia]; k < deg[ia + 1]; ++k) {
                        if (mark[adj_b[k]]) lc[adj_pid[k]] += 1;
                    }
                }
            }
            for (int32_t idx : present) mark[idx] = 0;
        }
    }

    for (int32_t p = 0; p < num_cand_pairs; ++p) {
        int32_t sum = 0;
        for (int t = 0; t < num_threads; ++t) sum += priv[t][p];
        out_counts[p] = sum;
    }

    auto t1 = std::chrono::steady_clock::now();
    if (out_compute_sec) *out_compute_sec = std::chrono::duration<double>(t1 - t0).count();
    return 0;
}

// ---------------------------------------------------------------------------
// 4. Deliberate race-condition demo: all threads increment ONE shared table
//    with no protection. Produces lost updates; used only to show the bug.
// ---------------------------------------------------------------------------
COBUY_API int32_t count_pairs_racy_omp(
    const int32_t* items,
    const int64_t* offsets,
    int64_t num_baskets,
    const int32_t* freq_ids,
    int32_t m,
    int32_t num_threads,
    int32_t* out_tri,
    double* out_compute_sec
) {
    if (m < 2 || num_baskets <= 0) return 0;
    const int64_t tri_size = static_cast<int64_t>(m) * (m - 1) / 2;
    std::memset(out_tri, 0, static_cast<size_t>(tri_size) * sizeof(int32_t));
    auto t0 = std::chrono::steady_clock::now();

    #pragma omp parallel num_threads(num_threads)
    {
        std::vector<int32_t> buf(64);
        #pragma omp for schedule(dynamic, 1024)
        for (int64_t b = 0; b < num_baskets; ++b) {
            const int64_t s = offsets[b], e = offsets[b + 1];
            if (e - s < 2) continue;
            const int k = gather_frequent(items, s, e, freq_ids, m, buf);
            if (k < 2) continue;
            for (int a = 0; a < k - 1; ++a) {
                const int64_t ia = buf[a];
                const int64_t base = ia * (2LL * m - ia - 1) / 2 - (ia + 1);
                for (int c = a + 1; c < k; ++c) {
                    out_tri[base + buf[c]] += 1; // unprotected read-modify-write
                }
            }
        }
    }

    auto t1 = std::chrono::steady_clock::now();
    if (out_compute_sec) *out_compute_sec = std::chrono::duration<double>(t1 - t0).count();
    return 0;
}

// ---------------------------------------------------------------------------
// 5a. False-sharing micro-benchmark (the clean experiment).
//     Every thread does `counter[tid]++` in a tight loop. In the unpadded
//     version all counters sit in ONE 64-byte cache line, so each increment
//     invalidates the line in the other cores. The padded version gives each
//     counter its own line. Both return exactly threads * iters.
// ---------------------------------------------------------------------------
struct alignas(64) PaddedSlot {
    volatile int64_t v;
    char pad[64 - sizeof(int64_t)];
};

COBUY_API int64_t bench_false_sharing_micro(
    int32_t num_threads,
    int64_t iters_per_thread,
    int32_t use_padding,
    double* out_sec
) {
    if (num_threads < 1) num_threads = 1;
    if (num_threads > 64) num_threads = 64;
    int64_t total = 0;
    auto t0 = std::chrono::steady_clock::now();

    if (!use_padding) {
        alignas(64) static volatile int64_t packed[64];
        for (int t = 0; t < 64; ++t) packed[t] = 0;
        #pragma omp parallel num_threads(num_threads)
        {
            const int tid = omp_get_thread_num();
            for (int64_t i = 0; i < iters_per_thread; ++i) packed[tid] = packed[tid] + 1;
        }
        for (int t = 0; t < num_threads; ++t) total += packed[t];
    } else {
        static PaddedSlot padded[64];
        for (int t = 0; t < 64; ++t) padded[t].v = 0;
        #pragma omp parallel num_threads(num_threads)
        {
            const int tid = omp_get_thread_num();
            for (int64_t i = 0; i < iters_per_thread; ++i) padded[tid].v = padded[tid].v + 1;
        }
        for (int t = 0; t < num_threads; ++t) total += padded[t].v;
    }

    auto t1 = std::chrono::steady_clock::now();
    if (out_sec) *out_sec = std::chrono::duration<double>(t1 - t0).count();
    return total;
}

// ---------------------------------------------------------------------------
// 5b. False sharing inside the real workload (per-thread work counters
//     updated once per basket). Kept to show that in CoBuy the effect is
//     small because the counters are touched rarely compared to the table.
// ---------------------------------------------------------------------------
COBUY_API int64_t bench_false_sharing_omp(
    const int32_t* items,
    const int64_t* offsets,
    int64_t num_baskets,
    const int32_t* freq_ids,
    int32_t m,
    int32_t num_threads,
    int32_t use_padding,
    int32_t iters,
    double* out_sec
) {
    if (num_threads < 1) num_threads = 1;
    if (num_threads > 64) num_threads = 64;
    if (iters < 1) iters = 1;

    std::vector<int32_t> basket_pairs(static_cast<size_t>(num_baskets), 0);
    #pragma omp parallel for num_threads(num_threads) schedule(static)
    for (int64_t b = 0; b < num_baskets; ++b) {
        int k = 0;
        for (int64_t pos = offsets[b]; pos < offsets[b + 1]; ++pos) {
            if (bsearch_freq(freq_ids, m, items[pos]) >= 0) ++k;
        }
        basket_pairs[b] = (k >= 2) ? (k * (k - 1) / 2) : 0;
    }

    int64_t grand_total = 0;
    auto t0 = std::chrono::steady_clock::now();
    if (!use_padding) {
        alignas(64) static volatile int64_t unpadded[64];
        for (int it = 0; it < iters; ++it) {
            for (int t = 0; t < 64; ++t) unpadded[t] = 0;
            #pragma omp parallel num_threads(num_threads)
            {
                const int tid = omp_get_thread_num();
                #pragma omp for schedule(static)
                for (int64_t b = 0; b < num_baskets; ++b) {
                    const int32_t p = basket_pairs[b];
                    if (p > 0) unpadded[tid] = unpadded[tid] + p;
                }
            }
        }
        for (int t = 0; t < num_threads; ++t) grand_total += unpadded[t];
    } else {
        static PaddedSlot padded[64];
        for (int it = 0; it < iters; ++it) {
            for (int t = 0; t < 64; ++t) padded[t].v = 0;
            #pragma omp parallel num_threads(num_threads)
            {
                const int tid = omp_get_thread_num();
                #pragma omp for schedule(static)
                for (int64_t b = 0; b < num_baskets; ++b) {
                    const int32_t p = basket_pairs[b];
                    if (p > 0) padded[tid].v = padded[tid].v + p;
                }
            }
        }
        for (int t = 0; t < num_threads; ++t) grand_total += padded[t].v;
    }
    auto t1 = std::chrono::steady_clock::now();
    if (out_sec) *out_sec = std::chrono::duration<double>(t1 - t0).count();
    return grand_total;
}

// ---------------------------------------------------------------------------
// 6. PCY Pass-1 hash-bucket filter + exact counting of surviving pairs.
// ---------------------------------------------------------------------------
COBUY_API int32_t count_pairs_pcy_omp(
    const int32_t* items,
    const int64_t* offsets,
    int64_t num_baskets,
    const int32_t* freq_ids,
    int32_t m,
    int32_t min_count,
    int32_t num_buckets,
    int32_t num_threads,
    int32_t* out_tri,
    int64_t* out_stats, // [0] pair checks, [1] pruned by PCY, [2] frequent buckets
    double* out_bucket_sec,
    double* out_count_sec
) {
    if (m < 2 || num_baskets <= 0 || num_buckets < 1024) return 0;
    if (num_threads < 1) num_threads = 1;

    auto t0 = std::chrono::steady_clock::now();
    std::vector<std::vector<int32_t>> b_priv(static_cast<size_t>(num_threads));
    #pragma omp parallel num_threads(num_threads)
    {
        const int tid = omp_get_thread_num();
        b_priv[tid].assign(static_cast<size_t>(num_buckets), 0);
        int32_t* lb = b_priv[tid].data();
        std::vector<int32_t> buf(64);
        #pragma omp for schedule(dynamic, 1024)
        for (int64_t b = 0; b < num_baskets; ++b) {
            const int64_t s = offsets[b], e = offsets[b + 1];
            if (e - s < 2) continue;
            const int k = gather_frequent(items, s, e, freq_ids, m, buf);
            for (int a = 0; a < k - 1; ++a) {
                const uint64_t h0 = static_cast<uint64_t>(buf[a]) * 1000003ULL;
                for (int c = a + 1; c < k; ++c) {
                    lb[(h0 + static_cast<uint64_t>(buf[c])) % static_cast<uint64_t>(num_buckets)] += 1;
                }
            }
        }
    }

    std::vector<uint8_t> bitset(static_cast<size_t>(num_buckets), 0);
    int64_t freq_buckets = 0;
    #pragma omp parallel for num_threads(num_threads) reduction(+:freq_buckets)
    for (int32_t bk = 0; bk < num_buckets; ++bk) {
        int32_t sum = 0;
        for (int t = 0; t < num_threads; ++t) sum += b_priv[t][bk];
        if (sum >= min_count) {
            bitset[bk] = 1;
            freq_buckets += 1;
        }
    }
    auto t1 = std::chrono::steady_clock::now();

    const int64_t tri_size = static_cast<int64_t>(m) * (m - 1) / 2;
    std::vector<std::vector<int32_t>> priv(static_cast<size_t>(num_threads));
    int64_t total_checks = 0, pruned = 0;

    #pragma omp parallel num_threads(num_threads) reduction(+:total_checks, pruned)
    {
        const int tid = omp_get_thread_num();
        priv[tid].assign(static_cast<size_t>(tri_size), 0);
        int32_t* local_tri = priv[tid].data();
        std::vector<int32_t> buf(64);
        #pragma omp for schedule(dynamic, 1024)
        for (int64_t b = 0; b < num_baskets; ++b) {
            const int64_t s = offsets[b], e = offsets[b + 1];
            if (e - s < 2) continue;
            const int k = gather_frequent(items, s, e, freq_ids, m, buf);
            for (int a = 0; a < k - 1; ++a) {
                const uint64_t h0 = static_cast<uint64_t>(buf[a]) * 1000003ULL;
                const int64_t ia = buf[a];
                const int64_t base = ia * (2LL * m - ia - 1) / 2 - (ia + 1);
                for (int c = a + 1; c < k; ++c) {
                    total_checks += 1;
                    const uint64_t bk = (h0 + static_cast<uint64_t>(buf[c])) % static_cast<uint64_t>(num_buckets);
                    if (bitset[bk]) local_tri[base + buf[c]] += 1;
                    else pruned += 1;
                }
            }
        }
    }

    #pragma omp parallel for num_threads(num_threads) schedule(static)
    for (int64_t idx = 0; idx < tri_size; ++idx) {
        int32_t sum = 0;
        for (int t = 0; t < num_threads; ++t) sum += priv[t][idx];
        out_tri[idx] = sum;
    }

    auto t2 = std::chrono::steady_clock::now();
    if (out_stats) {
        out_stats[0] = total_checks;
        out_stats[1] = pruned;
        out_stats[2] = freq_buckets;
    }
    if (out_bucket_sec) *out_bucket_sec = std::chrono::duration<double>(t1 - t0).count();
    if (out_count_sec) *out_count_sec = std::chrono::duration<double>(t2 - t1).count();
    return 0;
}
