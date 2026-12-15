#pragma once
// Exact single-threaded Apriori (k = 2) used as the sequential baseline T1.
// sequential.exe calls this once; openmp_runner --bench-threads calls it five
// times so the baseline median is measured under the same conditions as the
// threaded runs.

#include "cobuy_common.hpp"

namespace cobuy {

struct SeqResult {
    int64_t total_baskets = 0;
    int64_t total_items = 0;
    int32_t min_count = 0;
    int64_t unique_products = 0;
    int64_t tri_size = 0;
    int64_t pair_checks = 0;
    double singles_s = 0.0;
    double pairs_s = 0.0;
    double decode_s = 0.0;
    double rules_s = 0.0;
    std::unordered_map<int32_t, int32_t> freq_items;
    std::vector<std::pair<PairKey, int32_t>> freq_pairs;
    std::vector<Rule> rules;
};

inline SeqResult run_sequential_core(const std::vector<PartitionData>& parts, double support_ratio) {
    SeqResult r;
    for (const auto& pd : parts) {
        r.total_baskets += pd.num_baskets();
        r.total_items += static_cast<int64_t>(pd.items.size());
    }
    r.min_count = std::max<int32_t>(2, static_cast<int32_t>(std::ceil(support_ratio * r.total_baskets)));

    // 1. Singles (same open-addressing counter the OpenMP kernel uses per thread)
    Timer t;
    OpenHashCounter counter(19);
    for (const auto& pd : parts) {
        for (int32_t pid : pd.items) counter.add(pid);
    }
    std::vector<int32_t> freq_ids;
    for (size_t i = 0; i < counter.keys.size(); ++i) {
        if (counter.keys[i] < 0) continue;
        ++r.unique_products;
        if (counter.counts[i] >= r.min_count) {
            r.freq_items[counter.keys[i]] = counter.counts[i];
            freq_ids.push_back(counter.keys[i]);
        }
    }
    std::sort(freq_ids.begin(), freq_ids.end());
    r.singles_s = t.elapsed();

    // 2. Pairs among frequent items only (Apriori pruning), same inner loop as OpenMP
    t.reset();
    const int32_t m = static_cast<int32_t>(freq_ids.size());
    r.tri_size = static_cast<int64_t>(m) * (m - 1) / 2;
    std::vector<int32_t> tri(static_cast<size_t>(std::max<int64_t>(1, r.tri_size)), 0);
    std::vector<int32_t> buf(64);
    if (m >= 2) {
        for (const auto& pd : parts) {
            const int64_t nb = pd.num_baskets();
            for (int64_t b = 0; b < nb; ++b) {
                const int64_t s = pd.offsets[b], e = pd.offsets[b + 1];
                if (e - s < 2) continue;
                const int k = gather_frequent(pd.items.data(), s, e, freq_ids.data(), m, buf);
                if (k < 2) continue;
                r.pair_checks += static_cast<int64_t>(k) * (k - 1) / 2;
                add_basket_pairs(buf.data(), k, m, tri.data());
            }
        }
    }
    r.pairs_s = t.elapsed();

    // 3. Decode frequent pairs
    t.reset();
    for (int32_t i = 0; i < m - 1; ++i) {
        const int64_t base = static_cast<int64_t>(i) * (2LL * m - i - 1) / 2 - (i + 1);
        for (int32_t j = i + 1; j < m; ++j) {
            const int32_t cnt = tri[base + j];
            if (cnt >= r.min_count) r.freq_pairs.push_back({{freq_ids[i], freq_ids[j]}, cnt});
        }
    }
    r.decode_s = t.elapsed();

    // 4. Rules
    t.reset();
    r.rules = build_rules(r.freq_items, r.freq_pairs, r.total_baskets);
    r.rules_s = t.elapsed();
    return r;
}

} // namespace cobuy
