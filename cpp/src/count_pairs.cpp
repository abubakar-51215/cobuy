// CoBuy Shared-Memory C++17 OpenMP Counting Kernel (count_pairs.dll / libcount_pairs.so)
// Exported C ABI called by both C++ openmp_runner.exe and C# CoBuy.Cluster via P/Invoke.

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <cstring>
#include <omp.h>
#include <vector>

#ifdef _WIN32
#define COBUY_API extern "C" __declspec(dllexport)
#else
#define COBUY_API extern "C"
#endif

static inline int32_t binary_search_id(const int32_t* arr, int32_t n, int32_t target) {
    int32_t lo = 0, hi = n - 1;
    while (lo <= hi) {
        int32_t mid = lo + ((hi - lo) >> 1);
        int32_t v = arr[mid];
        if (v == target) return mid;
        if (v < target) lo = mid + 1;
        else hi = mid - 1;
    }
    return -1;
}

static inline int64_t tri_index(int32_t i, int32_t j, int64_t m) {
    return static_cast<int64_t>(i) * (2 * m - i - 1) / 2 + (j - i - 1);
}

// 1. Thread-safe OpenMP pair counting with private per-thread upper-triangular tables + reduction.
//    schedule_type: 0 = static, 1 = dynamic, 2 = guided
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
    std::vector<std::vector<int32_t>> priv(num_threads, std::vector<int32_t>(static_cast<size_t>(tri_size), 0));
    std::vector<int64_t> work(num_threads, 0);

    auto t0 = std::chrono::steady_clock::now();

    #pragma omp parallel num_threads(num_threads)
    {
        int tid = omp_get_thread_num();
        int32_t* local_tri = priv[tid].data();
        int64_t local_ops = 0;
        std::vector<int32_t> f_idx;
        f_idx.reserve(64);

        auto process_basket = [&](int64_t b) {
            int64_t s = offsets[b];
            int64_t e = offsets[b + 1];
            if (e - s < 2) return;
            f_idx.clear();
            for (int64_t pos = s; pos < e; ++pos) {
                int32_t idx = binary_search_id(freq_ids, m, items[pos]);
                if (idx >= 0) f_idx.push_back(idx);
            }
            int k = static_cast<int>(f_idx.size());
            if (k < 2) return;
            std::sort(f_idx.begin(), f_idx.end());
            local_ops += static_cast<int64_t>(k) * (k - 1) / 2;
            for (int a = 0; a < k - 1; ++a) {
                int64_t base = static_cast<int64_t>(f_idx[a]) * (2 * m - f_idx[a] - 1) / 2 - (f_idx[a] + 1);
                for (int c = a + 1; c < k; ++c) {
                    local_tri[base + f_idx[c]] += 1;
                }
            }
        };

        if (schedule_type == 0) {
            #pragma omp for schedule(static)
            for (int64_t b = 0; b < num_baskets; ++b) process_basket(b);
        } else if (schedule_type == 1) {
            #pragma omp for schedule(dynamic, chunk_size)
            for (int64_t b = 0; b < num_baskets; ++b) process_basket(b);
        } else {
            #pragma omp for schedule(guided, chunk_size)
            for (int64_t b = 0; b < num_baskets; ++b) process_basket(b);
        }

        work[tid] = local_ops;
    }

    auto t1 = std::chrono::steady_clock::now();

    #pragma omp parallel for num_threads(num_threads) schedule(static)
    for (int64_t idx = 0; idx < tri_size; ++idx) {
        int32_t sum = 0;
        for (int t = 0; t < num_threads; ++t) {
            sum += priv[t][idx];
        }
        out_tri[idx] = sum;
    }

    auto t2 = std::chrono::steady_clock::now();

    if (out_thread_work) {
        for (int t = 0; t < num_threads; ++t) out_thread_work[t] = work[t];
    }
    if (out_compute_sec) *out_compute_sec = std::chrono::duration<double>(t1 - t0).count();
    if (out_reduce_sec) *out_reduce_sec = std::chrono::duration<double>(t2 - t1).count();
    return 0;
}

// 2. SON Pass 2: exact count of a given global candidate pair list using OpenMP private counters.
COBUY_API int32_t count_candidates_omp(
    const int32_t* items,
    const int64_t* offsets,
    int64_t num_baskets,
    const int32_t* cand_items,
    int32_t m_cand,
    const int32_t* cand_pair_flat, // length = 2 * num_cand_pairs (indices in cand_items)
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

    // Build compact CSR adjacency lookup from item_idx_a -> list of (item_idx_b, cand_pair_pos)
    std::vector<int32_t> deg(m_cand + 1, 0);
    for (int32_t p = 0; p < num_cand_pairs; ++p) {
        int32_t ia = cand_pair_flat[2 * p];
        if (ia >= 0 && ia < m_cand) deg[ia + 1]++;
    }
    for (int32_t i = 0; i < m_cand; ++i) deg[i + 1] += deg[i];
    std::vector<int32_t> adj_b(num_cand_pairs, 0);
    std::vector<int32_t> adj_pid(num_cand_pairs, 0);
    std::vector<int32_t> cursor = deg;
    for (int32_t p = 0; p < num_cand_pairs; ++p) {
        int32_t ia = cand_pair_flat[2 * p];
        int32_t ib = cand_pair_flat[2 * p + 1];
        int32_t pos = cursor[ia]++;
        adj_b[pos] = ib;
        adj_pid[pos] = p;
    }

    std::vector<std::vector<int32_t>> priv(num_threads, std::vector<int32_t>(num_cand_pairs, 0));
    auto t0 = std::chrono::steady_clock::now();

    #pragma omp parallel num_threads(num_threads)
    {
        int tid = omp_get_thread_num();
        int32_t* lc = priv[tid].data();
        std::vector<int32_t> present;
        present.reserve(64);
        std::vector<uint8_t> mark(m_cand, 0);

        #pragma omp for schedule(dynamic, 1024)
        for (int64_t b = 0; b < num_baskets; ++b) {
            int64_t s = offsets[b];
            int64_t e = offsets[b + 1];
            if (e - s < 2) continue;
            present.clear();
            for (int64_t pos = s; pos < e; ++pos) {
                int32_t idx = binary_search_id(cand_items, m_cand, items[pos]);
                if (idx >= 0 && !mark[idx]) {
                    mark[idx] = 1;
                    present.push_back(idx);
                }
            }
            if (present.size() >= 2) {
                for (int32_t ia : present) {
                    int32_t rs = deg[ia], re = deg[ia + 1];
                    for (int32_t k = rs; k < re; ++k) {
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

// 3. Deliberate race condition demo: unprotected shared triangular table (produces lost updates).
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
        std::vector<int32_t> f_idx;
        f_idx.reserve(64);
        #pragma omp for schedule(dynamic, 1024)
        for (int64_t b = 0; b < num_baskets; ++b) {
            int64_t s = offsets[b];
            int64_t e = offsets[b + 1];
            if (e - s < 2) continue;
            f_idx.clear();
            for (int64_t pos = s; pos < e; ++pos) {
                int32_t idx = binary_search_id(freq_ids, m, items[pos]);
                if (idx >= 0) f_idx.push_back(idx);
            }
            int k = static_cast<int>(f_idx.size());
            if (k < 2) continue;
            std::sort(f_idx.begin(), f_idx.end());
            for (int a = 0; a < k - 1; ++a) {
                int64_t base = static_cast<int64_t>(f_idx[a]) * (2 * m - f_idx[a] - 1) / 2 - (f_idx[a] + 1);
                for (int c = a + 1; c < k; ++c) {
                    // Intentional race: concurrent read-modify-write without lock/private table
                    out_tri[base + f_idx[c]] += 1;
                }
            }
        }
    }

    auto t1 = std::chrono::steady_clock::now();
    if (out_compute_sec) *out_compute_sec = std::chrono::duration<double>(t1 - t0).count();
    return 0;
}

// 4. False-sharing benchmark: unpadded adjacent stats[tid] vs alignas(64) padded slots.
//    Both produce the exact same total pair count; only cache-line ping-pong differs.
struct alignas(64) PaddedCounter {
    volatile int64_t value;
};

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
    if (iters < 1) iters = 1;

    // Precompute per-basket pair work outside the timed loop so cache-line contention is isolated cleanly
    std::vector<int32_t> basket_pairs(static_cast<size_t>(num_baskets), 0);
    #pragma omp parallel for num_threads(num_threads) schedule(static)
    for (int64_t b = 0; b < num_baskets; ++b) {
        int64_t s = offsets[b], e = offsets[b + 1];
        int k = 0;
        for (int64_t pos = s; pos < e; ++pos) {
            if (binary_search_id(freq_ids, m, items[pos]) >= 0) ++k;
        }
        basket_pairs[b] = (k >= 2) ? (k * (k - 1) / 2) : 0;
    }

    int64_t grand_total = 0;
    auto t0 = std::chrono::steady_clock::now();

    if (!use_padding) {
        volatile int64_t unpadded[64] = {0};
        for (int it = 0; it < iters; ++it) {
            for (int t = 0; t < num_threads; ++t) unpadded[t] = 0;
            #pragma omp parallel num_threads(num_threads)
            {
                int tid = omp_get_thread_num();
                #pragma omp for schedule(static)
                for (int64_t b = 0; b < num_baskets; ++b) {
                    int32_t p = basket_pairs[b];
                    if (p > 0) unpadded[tid] += p;
                }
            }
        }
        for (int t = 0; t < num_threads; ++t) grand_total += unpadded[t];
    } else {
        PaddedCounter padded[64];
        for (int it = 0; it < iters; ++it) {
            for (int t = 0; t < num_threads; ++t) padded[t].value = 0;
            #pragma omp parallel num_threads(num_threads)
            {
                int tid = omp_get_thread_num();
                #pragma omp for schedule(static)
                for (int64_t b = 0; b < num_baskets; ++b) {
                    int32_t p = basket_pairs[b];
                    if (p > 0) padded[tid].value += p;
                }
            }
        }
        for (int t = 0; t < num_threads; ++t) grand_total += padded[t].value;
    }

    auto t1 = std::chrono::steady_clock::now();
    if (out_sec) *out_sec = std::chrono::duration<double>(t1 - t0).count();
    return grand_total;
}

// 5. PCY Pass-1 hash-bucket filter + exact pair counting comparison.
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
    int64_t* out_stats, // [0]=total_pair_checks, [1]=pruned_by_pcy, [2]=frequent_buckets
    double* out_bucket_sec,
    double* out_count_sec
) {
    if (m < 2 || num_baskets <= 0 || num_buckets < 1024) return 0;
    if (num_threads < 1) num_threads = 1;

    // Pass A: Hash every frequent-item pair into bucket counts
    auto t0 = std::chrono::steady_clock::now();
    std::vector<std::vector<int32_t>> b_priv(num_threads, std::vector<int32_t>(num_buckets, 0));
    #pragma omp parallel num_threads(num_threads)
    {
        int tid = omp_get_thread_num();
        int32_t* lb = b_priv[tid].data();
        std::vector<int32_t> f_idx;
        f_idx.reserve(64);
        #pragma omp for schedule(dynamic, 1024)
        for (int64_t b = 0; b < num_baskets; ++b) {
            int64_t s = offsets[b], e = offsets[b + 1];
            if (e - s < 2) continue;
            f_idx.clear();
            for (int64_t pos = s; pos < e; ++pos) {
                int32_t idx = binary_search_id(freq_ids, m, items[pos]);
                if (idx >= 0) f_idx.push_back(idx);
            }
            int k = static_cast<int>(f_idx.size());
            if (k < 2) continue;
            std::sort(f_idx.begin(), f_idx.end());
            for (int a = 0; a < k - 1; ++a) {
                uint64_t h0 = static_cast<uint64_t>(f_idx[a]) * 1000003ULL;
                for (int c = a + 1; c < k; ++c) {
                    lb[(h0 + static_cast<uint64_t>(f_idx[c])) % static_cast<uint64_t>(num_buckets)] += 1;
                }
            }
        }
    }

    std::vector<uint8_t> bitset(num_buckets, 0);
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

    // Pass B: Count only pairs whose bucket is frequent
    const int64_t tri_size = static_cast<int64_t>(m) * (m - 1) / 2;
    std::vector<std::vector<int32_t>> priv(num_threads, std::vector<int32_t>(static_cast<size_t>(tri_size), 0));
    int64_t total_checks = 0, pruned = 0;

    #pragma omp parallel num_threads(num_threads) reduction(+:total_checks, pruned)
    {
        int tid = omp_get_thread_num();
        int32_t* local_tri = priv[tid].data();
        std::vector<int32_t> f_idx;
        f_idx.reserve(64);
        #pragma omp for schedule(dynamic, 1024)
        for (int64_t b = 0; b < num_baskets; ++b) {
            int64_t s = offsets[b], e = offsets[b + 1];
            if (e - s < 2) continue;
            f_idx.clear();
            for (int64_t pos = s; pos < e; ++pos) {
                int32_t idx = binary_search_id(freq_ids, m, items[pos]);
                if (idx >= 0) f_idx.push_back(idx);
            }
            int k = static_cast<int>(f_idx.size());
            if (k < 2) continue;
            std::sort(f_idx.begin(), f_idx.end());
            for (int a = 0; a < k - 1; ++a) {
                uint64_t h0 = static_cast<uint64_t>(f_idx[a]) * 1000003ULL;
                int64_t base = static_cast<int64_t>(f_idx[a]) * (2 * m - f_idx[a] - 1) / 2 - (f_idx[a] + 1);
                for (int c = a + 1; c < k; ++c) {
                    total_checks += 1;
                    uint64_t bk = (h0 + static_cast<uint64_t>(f_idx[c])) % static_cast<uint64_t>(num_buckets);
                    if (bitset[bk]) {
                        local_tri[base + f_idx[c]] += 1;
                    } else {
                        pruned += 1;
                    }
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
