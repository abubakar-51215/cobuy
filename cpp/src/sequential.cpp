// CoBuy C++17 single-threaded sequential baseline (Apriori, k = 2).
// Reads the 24 binary shards and writes exact frequent items, pairs, rules and
// a run_log.json with stage timings. All parallel and distributed outputs are
// compared against the files this program writes.

#include "sequential_core.hpp"
#include "sysinfo.hpp"

using namespace cobuy;

static const char* kUsage =
    "Usage: sequential.exe [--partitions-dir DIR] [--out DIR] [--support RATIO]\n"
    "                      [--num-partitions N] [--basket-cap K]";

int main(int argc, char** argv) {
    fs::path parts_dir = "data/partitions_bin";
    fs::path out_dir = "results/baseline_full";
    double support_ratio = DEFAULT_SUPPORT_RATIO;
    int num_parts = 0;
    int basket_cap = 0;

    for (int i = 1; i < argc; ++i) {
        std::string a = argv[i];
        bool has_val = (i + 1 < argc);
        if (a == "--partitions-dir" && has_val) parts_dir = argv[++i];
        else if (a == "--out" && has_val) out_dir = argv[++i];
        else if (a == "--support" && has_val) support_ratio = std::stod(argv[++i]);
        else if (a == "--num-partitions" && has_val) num_parts = std::stoi(argv[++i]);
        else if (a == "--basket-cap" && has_val) basket_cap = std::stoi(argv[++i]);
        else die_unknown_flag(a, kUsage);
    }

    Timer t_all, t_load;
    pin_thread_spread(0, detect_physical_cores(), detect_logical_threads());
    auto paths = list_partition_paths(parts_dir, num_parts);
    if (paths.empty()) {
        std::cerr << "ERROR: No .bin partitions found in " << parts_dir << "\n";
        return 1;
    }
    std::vector<PartitionData> parts;
    parts.reserve(paths.size());
    for (const auto& p : paths) parts.push_back(load_partition(p, basket_cap));
    const double load_s = t_load.elapsed();

    SeqResult r = run_sequential_core(parts, support_ratio);

    Timer t_write;
    write_outputs(out_dir, r.freq_items, r.freq_pairs, r.rules);
    const double write_s = t_write.elapsed();
    const double compute_s = r.singles_s + r.pairs_s + r.decode_s + r.rules_s;
    const double total_s = t_all.elapsed();

    const double unpruned = static_cast<double>(r.unique_products) * (r.unique_products - 1) / 2.0;
    const double pruned_pct = unpruned > 0.0 ? (1.0 - static_cast<double>(r.tri_size) / unpruned) * 100.0 : 0.0;

    {
        std::ofstream lf(out_dir / "run_log.json");
        lf << std::fixed << std::setprecision(4)
           << "{\n"
           << "  \"engine\": \"cpp17_sequential\",\n"
           << "  \"num_partitions\": " << paths.size() << ",\n"
           << "  \"support_ratio\": " << std::setprecision(6) << support_ratio << std::setprecision(4) << ",\n"
           << "  \"total_baskets\": " << r.total_baskets << ",\n"
           << "  \"total_items\": " << r.total_items << ",\n"
           << "  \"min_support_count\": " << r.min_count << ",\n"
           << "  \"unique_products\": " << r.unique_products << ",\n"
           << "  \"frequent_items\": " << r.freq_items.size() << ",\n"
           << "  \"frequent_pairs\": " << r.freq_pairs.size() << ",\n"
           << "  \"rules_count\": " << r.rules.size() << ",\n"
           << "  \"pair_checks\": " << r.pair_checks << ",\n"
           << "  \"pruning_pct\": " << pruned_pct << ",\n"
           << "  \"load_s\": " << load_s << ",\n"
           << "  \"singles_s\": " << r.singles_s << ",\n"
           << "  \"pairs_s\": " << r.pairs_s << ",\n"
           << "  \"decode_s\": " << r.decode_s << ",\n"
           << "  \"rules_s\": " << r.rules_s << ",\n"
           << "  \"compute_s\": " << compute_s << ",\n"
           << "  \"write_s\": " << write_s << ",\n"
           << "  \"total_s\": " << total_s << ",\n"
           << "  \"thread_work\": [" << r.pair_checks << "]\n"
           << "}\n";
    }

    std::cout << "[C++ Sequential] Done in " << std::fixed << std::setprecision(3) << total_s << " s "
              << "(load=" << load_s << "s, singles=" << r.singles_s << "s, pairs=" << r.pairs_s
              << "s, decode=" << r.decode_s << "s, rules=" << r.rules_s << "s, write=" << write_s << "s)\n"
              << "  Baskets=" << r.total_baskets << " | Items=" << r.freq_items.size()
              << " | Pairs=" << r.freq_pairs.size() << " | Rules=" << r.rules.size()
              << " | Apriori pruned=" << std::setprecision(4) << pruned_pct << "%\n";
    return 0;
}
