// CoBuy Pure C++17 Single-Threaded Sequential Baseline (Apriori k = 2)
// Reads pre-built binary shards (part_00.bin .. part_23.bin) and computes exact
// frequent items, frequent pairs, association rules, Apriori pruning stats, and stage timings.

#include "cobuy_common.hpp"

using namespace cobuy;

static inline int32_t bsearch_id(const std::vector<int32_t>& arr, int32_t target) {
    int32_t lo = 0, hi = static_cast<int32_t>(arr.size()) - 1;
    while (lo <= hi) {
        int32_t mid = lo + ((hi - lo) >> 1);
        int32_t v = arr[mid];
        if (v == target) return mid;
        if (v < target) lo = mid + 1;
        else hi = mid - 1;
    }
    return -1;
}

int main(int argc, char** argv) {
    fs::path parts_dir = "data/partitions_bin";
    fs::path out_dir = "results/baseline_full";
    double support_ratio = DEFAULT_SUPPORT_RATIO;
    int num_parts = 0; // 0 = all 24
    int basket_cap = 0;

    for (int i = 1; i < argc; ++i) {
        std::string a = argv[i];
        if (a == "--partitions-dir" && i + 1 < argc) parts_dir = argv[++i];
        else if (a == "--out" && i + 1 < argc) out_dir = argv[++i];
        else if (a == "--support" && i + 1 < argc) support_ratio = std::stod(argv[++i]);
        else if (a == "--num-partitions" && i + 1 < argc) num_parts = std::stoi(argv[++i]);
        else if (a == "--basket-cap" && i + 1 < argc) basket_cap = std::stoi(argv[++i]);
    }

    Timer t_all;

    // 1. Load binary partitions
    Timer t_stage;
    auto paths = list_partition_paths(parts_dir, num_parts);
    if (paths.empty()) {
        std::cerr << "ERROR: No .bin partitions found in " << parts_dir << "\n";
        return 1;
    }
    std::vector<PartitionData> parts;
    parts.reserve(paths.size());
    int64_t total_baskets = 0, total_items = 0;
    for (const auto& p : paths) {
        auto pd = load_partition(p, basket_cap);
        total_baskets += pd.num_baskets();
        total_items += static_cast<int64_t>(pd.items.size());
        parts.push_back(std::move(pd));
    }
    double load_s = t_stage.elapsed();

    int32_t min_count = std::max<int32_t>(2, static_cast<int32_t>(std::ceil(support_ratio * total_baskets)));

    // 2. Count single items (exact)
    t_stage.reset();
    std::unordered_map<int32_t, int32_t> single_counts;
    single_counts.reserve(200000);
    for (const auto& pd : parts) {
        for (int32_t pid : pd.items) single_counts[pid] += 1;
    }
    int64_t unique_products = static_cast<int64_t>(single_counts.size());
    std::unordered_map<int32_t, int32_t> freq_items;
    std::vector<int32_t> freq_ids;
    for (const auto& kv : single_counts) {
        if (kv.second >= min_count) {
            freq_items[kv.first] = kv.second;
            freq_ids.push_back(kv.first);
        }
    }
    std::sort(freq_ids.begin(), freq_ids.end());
    double singles_s = t_stage.elapsed();

    // 3. Count frequent pairs sequentially (upper-triangular int32 array)
    t_stage.reset();
    int32_t m = static_cast<int32_t>(freq_ids.size());
    int64_t tri_size = static_cast<int64_t>(m) * (m - 1) / 2;
    std::vector<int32_t> tri(static_cast<size_t>(tri_size), 0);
    std::vector<int32_t> f_idx;
    f_idx.reserve(64);
    int64_t pair_checks = 0;

    if (m >= 2) {
        for (const auto& pd : parts) {
            int64_t nb = pd.num_baskets();
            for (int64_t b = 0; b < nb; ++b) {
                int64_t s = pd.offsets[b], e = pd.offsets[b + 1];
                if (e - s < 2) continue;
                f_idx.clear();
                for (int64_t pos = s; pos < e; ++pos) {
                    int32_t idx = bsearch_id(freq_ids, pd.items[pos]);
                    if (idx >= 0) f_idx.push_back(idx);
                }
                int k = static_cast<int>(f_idx.size());
                if (k < 2) continue;
                std::sort(f_idx.begin(), f_idx.end());
                pair_checks += static_cast<int64_t>(k) * (k - 1) / 2;
                for (int a = 0; a < k - 1; ++a) {
                    int64_t base = static_cast<int64_t>(f_idx[a]) * (2LL * m - f_idx[a] - 1) / 2 - (f_idx[a] + 1);
                    for (int c = a + 1; c < k; ++c) {
                        tri[base + f_idx[c]] += 1;
                    }
                }
            }
        }
    }

    std::vector<std::pair<PairKey, int32_t>> freq_pairs;
    for (int32_t i = 0; i < m - 1; ++i) {
        int64_t base = static_cast<int64_t>(i) * (2LL * m - i - 1) / 2 - (i + 1);
        for (int32_t j = i + 1; j < m; ++j) {
            int32_t cnt = tri[base + j];
            if (cnt >= min_count) {
                freq_pairs.push_back({{freq_ids[i], freq_ids[j]}, cnt});
            }
        }
    }
    double pairs_s = t_stage.elapsed();

    // 4. Build association rules and write outputs
    t_stage.reset();
    auto rules = build_rules(freq_items, freq_pairs, total_baskets);
    double rules_s = t_stage.elapsed();

    t_stage.reset();
    write_outputs(out_dir, freq_items, freq_pairs, rules);
    double write_s = t_stage.elapsed();

    double total_s = t_all.elapsed();
    double unpruned = static_cast<double>(unique_products) * (unique_products - 1) / 2.0;
    double pruned_pct = unpruned > 0.0 ? (1.0 - static_cast<double>(tri_size) / unpruned) * 100.0 : 0.0;

    // Write run_log.json
    {
        std::ofstream lf(out_dir / "run_log.json");
        lf << std::fixed << std::setprecision(4)
           << "{\n"
           << "  \"engine\": \"cpp17_sequential\",\n"
           << "  \"num_partitions\": " << paths.size() << ",\n"
           << "  \"total_baskets\": " << total_baskets << ",\n"
           << "  \"total_items\": " << total_items << ",\n"
           << "  \"min_support_count\": " << min_count << ",\n"
           << "  \"unique_products\": " << unique_products << ",\n"
           << "  \"frequent_items\": " << freq_items.size() << ",\n"
           << "  \"frequent_pairs\": " << freq_pairs.size() << ",\n"
           << "  \"rules_count\": " << rules.size() << ",\n"
           << "  \"pair_checks\": " << pair_checks << ",\n"
           << "  \"pruning_pct\": " << pruned_pct << ",\n"
           << "  \"load_s\": " << load_s << ",\n"
           << "  \"singles_s\": " << singles_s << ",\n"
           << "  \"pairs_s\": " << pairs_s << ",\n"
           << "  \"rules_s\": " << rules_s << ",\n"
           << "  \"write_s\": " << write_s << ",\n"
           << "  \"total_s\": " << total_s << ",\n"
           << "  \"thread_work\": [" << pair_checks << "]\n"
           << "}\n";
    }

    std::cout << "[C++ Sequential] Done in " << std::fixed << std::setprecision(3) << total_s << " s "
              << "(load=" << load_s << "s, singles=" << singles_s << "s, pairs=" << pairs_s
              << "s, rules=" << rules_s << "s)\n"
              << "  Baskets=" << total_baskets << " | Items=" << freq_items.size()
              << " | Pairs=" << freq_pairs.size() << " | Rules=" << rules.size()
              << " | Apriori pruned=" << std::setprecision(4) << pruned_pct << "%\n";
    return 0;
}
