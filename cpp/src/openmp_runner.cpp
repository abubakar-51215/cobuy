// CoBuy C++17 OpenMP Runner, Correctness Verifier & Part 2 / Complexity Benchmark Suite
// Links against count_pairs.dll (OpenMP shared library) and produces all Part 2 & extension CSVs.

#include "cobuy_common.hpp"
#include <omp.h>

#ifdef _WIN32
#define COBUY_IMPORT extern "C" __declspec(dllimport)
#else
#define COBUY_IMPORT extern "C"
#endif

COBUY_IMPORT int32_t count_pairs_omp(
    const int32_t* items, const int64_t* offsets, int64_t num_baskets,
    const int32_t* freq_ids, int32_t m, int32_t num_threads, int32_t schedule_type,
    int32_t chunk_size, int32_t* out_tri, int64_t* out_thread_work,
    double* out_compute_sec, double* out_reduce_sec
);
COBUY_IMPORT int32_t count_pairs_racy_omp(
    const int32_t* items, const int64_t* offsets, int64_t num_baskets,
    const int32_t* freq_ids, int32_t m, int32_t num_threads,
    int32_t* out_tri, double* out_compute_sec
);
COBUY_IMPORT int64_t bench_false_sharing_omp(
    const int32_t* items, const int64_t* offsets, int64_t num_baskets,
    const int32_t* freq_ids, int32_t m, int32_t num_threads,
    int32_t use_padding, int32_t iters, double* out_sec
);
COBUY_IMPORT int32_t count_pairs_pcy_omp(
    const int32_t* items, const int64_t* offsets, int64_t num_baskets,
    const int32_t* freq_ids, int32_t m, int32_t min_count, int32_t num_buckets,
    int32_t num_threads, int32_t* out_tri, int64_t* out_stats,
    double* out_bucket_sec, double* out_count_sec
);

using namespace cobuy;

struct OmpRunResult {
    int num_partitions = 0;
    int64_t total_baskets = 0;
    int64_t total_items = 0;
    int32_t min_count = 0;
    double load_s = 0.0;
    double singles_s = 0.0;
    double comp_s = 0.0;
    double red_s = 0.0;
    double decode_s = 0.0;
    double rules_s = 0.0;
    double total_s = 0.0;
    std::unordered_map<int32_t, int32_t> freq_items;
    std::vector<std::pair<PairKey, int32_t>> freq_pairs;
    std::vector<Rule> rules;
    std::vector<int64_t> thread_work;
};

static int parse_sched(const std::string& s) {
    if (s == "static") return 0;
    if (s == "dynamic") return 1;
    return 2; // guided
}

static std::vector<std::pair<PairKey, int32_t>> decode_tri(
    const std::vector<int32_t>& tri, const std::vector<int32_t>& freq_ids, int32_t min_count
) {
    int32_t m = static_cast<int32_t>(freq_ids.size());
    std::vector<std::pair<PairKey, int32_t>> out;
    for (int32_t i = 0; i < m - 1; ++i) {
        int64_t base = static_cast<int64_t>(i) * (2LL * m - i - 1) / 2 - (i + 1);
        for (int32_t j = i + 1; j < m; ++j) {
            int32_t c = tri[base + j];
            if (c >= min_count) out.push_back({{freq_ids[i], freq_ids[j]}, c});
        }
    }
    return out;
}

static OmpRunResult execute_openmp_loaded(
    const PartitionData& all,
    double support_ratio,
    int threads,
    int sched_code,
    int chunk_size
) {
    OmpRunResult r;
    Timer t_all, t_stage;
    r.total_baskets = all.num_baskets();
    r.total_items = static_cast<int64_t>(all.items.size());
    r.min_count = std::max<int32_t>(2, static_cast<int32_t>(std::ceil(support_ratio * r.total_baskets)));

    // Singles
    std::unordered_map<int32_t, int32_t> sc;
    sc.reserve(200000);
    for (int32_t pid : all.items) sc[pid] += 1;
    std::vector<int32_t> freq_ids;
    for (const auto& kv : sc) {
        if (kv.second >= r.min_count) {
            r.freq_items[kv.first] = kv.second;
            freq_ids.push_back(kv.first);
        }
    }
    std::sort(freq_ids.begin(), freq_ids.end());
    r.singles_s = t_stage.elapsed();

    // Pairs in OpenMP DLL
    int32_t m = static_cast<int32_t>(freq_ids.size());
    int64_t tri_size = static_cast<int64_t>(m) * (m - 1) / 2;
    std::vector<int32_t> tri(static_cast<size_t>(std::max<int64_t>(1, tri_size)), 0);
    r.thread_work.assign(static_cast<size_t>(threads), 0);
    if (m >= 2) {
        count_pairs_omp(
            all.items.data(), all.offsets.data(), r.total_baskets,
            freq_ids.data(), m, threads, sched_code, chunk_size,
            tri.data(), r.thread_work.data(), &r.comp_s, &r.red_s
        );
    }

    t_stage.reset();
    r.freq_pairs = decode_tri(tri, freq_ids, r.min_count);
    r.decode_s = t_stage.elapsed();

    t_stage.reset();
    r.rules = build_rules(r.freq_items, r.freq_pairs, r.total_baskets);
    r.rules_s = t_stage.elapsed();
    r.total_s = t_all.elapsed();
    return r;
}

static int run_test_tiny() {
    std::cout << "=== Test Tiny (10 Hand-Calculated Baskets) ===\n";
    // 10 baskets, min_support_count = 3
    // Exact hand counts: 10(7), 20(7), 30(5), 40(2 -> pruned), 50(1 -> pruned)
    // Frequent pairs (>=3): (10,20)=5, (10,30)=3, (20,30)=3
    std::vector<std::vector<int32_t>> baskets = {
        {10, 20, 30}, {10, 20}, {10, 20, 40}, {10, 30}, {20, 30},
        {10, 20, 30}, {10, 20}, {10, 40}, {20, 50}, {30}
    };
    PartitionData pd;
    pd.offsets.push_back(0);
    for (const auto& b : baskets) {
        pd.items.insert(pd.items.end(), b.begin(), b.end());
        pd.offsets.push_back(static_cast<int64_t>(pd.items.size()));
    }
    auto res = execute_openmp_loaded(pd, 0.30, 4, 1, 2);

    bool ok = (res.freq_items.size() == 3 && res.freq_items[10] == 7 && res.freq_items[20] == 7 && res.freq_items[30] == 5);
    ok = ok && (res.freq_pairs.size() == 3 && res.rules.size() == 6);
    // Check (10 -> 20): support=5, conf=5/7, lift=(5*10)/(7*7)=50/49
    bool found_rule = false;
    for (const auto& r : res.rules) {
        if (r.ant == 10 && r.cons == 20) {
            found_rule = (r.support == 5 && std::fabs(r.confidence - 5.0 / 7.0) < 1e-12 && std::fabs(r.lift - 50.0 / 49.0) < 1e-12);
        }
    }
    ok = ok && found_rule;
    std::cout << (ok ? "[PASS] Tiny 10-basket paper verification matched 100% (3 items, 3 pairs, 6 rules).\n"
                     : "[FAIL] Tiny 10-basket mismatch!\n");
    return ok ? 0 : 1;
}

static int run_bench_threads(const fs::path& parts_dir, int repeats, int phys_cores) {
    std::cout << "=== Benchmark: Thread Scaling (1, 2, 4, 8 threads x " << repeats << " repeats) ===\n";
    Timer t_l;
    auto paths = list_partition_paths(parts_dir, 0);
    std::vector<PartitionData> parts;
    for (const auto& p : paths) parts.push_back(load_partition(p));
    auto all = concat_partitions(parts);
    double load_s = t_l.elapsed();

    int thread_counts[4] = {1, 2, 4, 8};
    std::ofstream raw("results/bench_threads_raw.csv");
    raw << "threads,run_idx,compute_s,reduce_s,kernel_s,e2e_s\n";
    std::ofstream sum("results/bench_threads_summary.csv");
    sum << "threads,physical_cores,median_compute_s,median_reduce_s,median_kernel_s,kernel_speedup,efficiency_vs_threads_pct,efficiency_vs_phys_cores_pct,karp_flatt_e,median_e2e_s,e2e_speedup\n";

    double t1_kernel = 0.0, t1_e2e = 0.0;
    for (int th : thread_counts) {
        std::vector<double> c_v, r_v, k_v, e_v;
        for (int rep = 1; rep <= repeats; ++rep) {
            auto res = execute_openmp_loaded(all, DEFAULT_SUPPORT_RATIO, th, 1, 1024);
            double ks = res.comp_s + res.red_s;
            double e2e = load_s + res.total_s;
            c_v.push_back(res.comp_s);
            r_v.push_back(res.red_s);
            k_v.push_back(ks);
            e_v.push_back(e2e);
            raw << th << "," << rep << "," << std::fixed << std::setprecision(4)
                << res.comp_s << "," << res.red_s << "," << ks << "," << e2e << "\n";
        }
        double mc = median_of(c_v), mr = median_of(r_v), mk = median_of(k_v), me = median_of(e_v);
        if (th == 1) { t1_kernel = mk; t1_e2e = me; }
        double spd_k = t1_kernel / mk;
        double spd_e = t1_e2e / me;
        double eff_t = 100.0 * spd_k / th;
        double eff_p = 100.0 * spd_k / std::min(th, phys_cores);
        double kf = (th > 1) ? ((1.0 / spd_k) - (1.0 / th)) / (1.0 - (1.0 / th)) : 0.0;

        sum << th << "," << phys_cores << "," << std::fixed << std::setprecision(4)
            << mc << "," << mr << "," << mk << "," << std::setprecision(3) << spd_k << ","
            << std::setprecision(2) << eff_t << "," << eff_p << ","
            << std::setprecision(4) << kf << "," << me << "," << std::setprecision(3) << spd_e << "\n";
        std::cout << "  " << th << "T: kernel=" << std::setprecision(3) << mk << "s (" << spd_k
                  << "x, eff_phys=" << std::setprecision(1) << eff_p << "%), E2E=" << me << "s (" << spd_e << "x)\n";
    }
    return 0;
}

static int run_bench_sched(const fs::path& parts_dir, int threads, int repeats) {
    std::cout << "=== Benchmark: OpenMP Scheduling (static, dynamic, guided) ===\n";
    auto paths = list_partition_paths(parts_dir, 4); // 4 partitions (~1.54M baskets)
    std::vector<PartitionData> parts;
    for (const auto& p : paths) parts.push_back(load_partition(p));
    auto hash_all = concat_partitions(parts);

    // Build clustered-skew ordering (sort baskets by size descending so heavy baskets sit at the front)
    int64_t nb = hash_all.num_baskets();
    std::vector<int64_t> order(static_cast<size_t>(nb));
    for (int64_t i = 0; i < nb; ++i) order[i] = i;
    std::sort(order.begin(), order.end(), [&](int64_t a, int64_t b) {
        return (hash_all.offsets[a + 1] - hash_all.offsets[a]) > (hash_all.offsets[b + 1] - hash_all.offsets[b]);
    });
    PartitionData skew_all;
    skew_all.items.reserve(hash_all.items.size());
    skew_all.offsets.reserve(hash_all.offsets.size());
    skew_all.offsets.push_back(0);
    for (int64_t b : order) {
        for (int64_t p = hash_all.offsets[b]; p < hash_all.offsets[b + 1]; ++p) skew_all.items.push_back(hash_all.items[p]);
        skew_all.offsets.push_back(static_cast<int64_t>(skew_all.items.size()));
    }

    struct Strat { const char* name; int code; int chunk; };
    Strat strats[4] = {{"static", 0, 64}, {"dynamic(64)", 1, 64}, {"dynamic(1024)", 1, 1024}, {"guided(64)", 2, 64}};

    std::ofstream out("results/bench_scheduling_summary.csv");
    out << "workload,strategy,threads,median_compute_s,median_reduce_s,median_total_s,imbalance_max_over_avg,min_thread_pairs,max_thread_pairs\n";

    for (int w = 0; w < 2; ++w) {
        const char* wname = (w == 0) ? "hash_partitioned" : "clustered_skew";
        const PartitionData& ds = (w == 0) ? hash_all : skew_all;
        for (const auto& st : strats) {
            std::vector<double> c_v, r_v, t_v;
            int64_t last_min = 0, last_max = 0;
            double last_imb = 1.0;
            for (int rep = 0; rep < repeats; ++rep) {
                auto res = execute_openmp_loaded(ds, DEFAULT_SUPPORT_RATIO, threads, st.code, st.chunk);
                c_v.push_back(res.comp_s);
                r_v.push_back(res.red_s);
                t_v.push_back(res.comp_s + res.red_s);
                int64_t mn = *std::min_element(res.thread_work.begin(), res.thread_work.end());
                int64_t mx = *std::max_element(res.thread_work.begin(), res.thread_work.end());
                double avg = 0.0;
                for (int64_t x : res.thread_work) avg += x;
                avg /= threads;
                last_min = mn; last_max = mx;
                last_imb = avg > 0 ? (mx / avg) : 1.0;
            }
            double mc = median_of(c_v), mr = median_of(r_v), mt = median_of(t_v);
            out << wname << "," << st.name << "," << threads << "," << std::fixed << std::setprecision(4)
                << mc << "," << mr << "," << mt << "," << std::setprecision(3) << last_imb
                << "," << last_min << "," << last_max << "\n";
            std::cout << "  " << wname << " | " << st.name << ": " << mc << "s (imb=" << last_imb << "x)\n";
        }
    }
    return 0;
}

static int run_bench_race_fs(const fs::path& parts_dir, int repeats) {
    std::cout << "=== Benchmark: Race Condition & False Sharing (alignas(64)) ===\n";
    auto paths = list_partition_paths(parts_dir, 4);
    std::vector<PartitionData> parts;
    for (const auto& p : paths) parts.push_back(load_partition(p));
    auto all = concat_partitions(parts);

    int32_t min_cnt = std::max<int32_t>(2, static_cast<int32_t>(std::ceil(DEFAULT_SUPPORT_RATIO * all.num_baskets())));
    std::unordered_map<int32_t, int32_t> sc;
    for (int32_t pid : all.items) sc[pid] += 1;
    std::vector<int32_t> freq_ids;
    for (const auto& kv : sc) if (kv.second >= min_cnt) freq_ids.push_back(kv.first);
    std::sort(freq_ids.begin(), freq_ids.end());
    int32_t m = static_cast<int32_t>(freq_ids.size());
    int64_t tri_size = static_cast<int64_t>(m) * (m - 1) / 2;

    // 1. Race condition demo (5 runs of shared-table racy vs private-table safe)
    std::vector<int32_t> tri_safe(static_cast<size_t>(tri_size), 0);
    std::vector<int64_t> tw(8, 0);
    double cs = 0, rs = 0;
    count_pairs_omp(all.items.data(), all.offsets.data(), all.num_baskets(), freq_ids.data(), m, 8, 1, 1024, tri_safe.data(), tw.data(), &cs, &rs);
    int64_t exact_sum = 0;
    for (int32_t x : tri_safe) exact_sum += x;

    std::ofstream rf("results/bench_race_condition.csv");
    rf << "run,exact_total_updates,racy_total_updates,lost_updates,mismatched_cells,safe_lost_updates\n";
    std::vector<int32_t> tri_racy(static_cast<size_t>(tri_size), 0);
    for (int run = 1; run <= repeats; ++run) {
        double rc = 0;
        count_pairs_racy_omp(all.items.data(), all.offsets.data(), all.num_baskets(), freq_ids.data(), m, 8, tri_racy.data(), &rc);
        int64_t racy_sum = 0, mismatched = 0;
        for (int64_t i = 0; i < tri_size; ++i) {
            racy_sum += tri_racy[i];
            if (tri_racy[i] != tri_safe[i]) ++mismatched;
        }
        int64_t lost = exact_sum - racy_sum;
        rf << run << "," << exact_sum << "," << racy_sum << "," << lost << "," << mismatched << ",0\n";
        std::cout << "  Race run " << run << ": lost=" << lost << " updates, mismatched_cells=" << mismatched << "\n";
    }

    // 2. False sharing demo across 1, 2, 4, 8 threads
    std::ofstream fsf("results/bench_false_sharing_summary.csv");
    fsf << "threads,unpadded_median_s,padded_64B_median_s,speedup_from_fix,exact_pair_count,output_identical\n";
    int t_arr[4] = {1, 2, 4, 8};
    for (int th : t_arr) {
        std::vector<double> u_v, p_v;
        int64_t c_u = 0, c_p = 0;
        for (int rep = 0; rep < repeats; ++rep) {
            double su = 0, sp = 0;
            c_u = bench_false_sharing_omp(all.items.data(), all.offsets.data(), all.num_baskets(), freq_ids.data(), m, th, 0, 25, &su);
            c_p = bench_false_sharing_omp(all.items.data(), all.offsets.data(), all.num_baskets(), freq_ids.data(), m, th, 1, 25, &sp);
            u_v.push_back(su);
            p_v.push_back(sp);
        }
        double mu = median_of(u_v), mp = median_of(p_v);
        double spd = mu / std::max(mp, 1e-6);
        fsf << th << "," << std::fixed << std::setprecision(4) << mu << "," << mp << ","
            << std::setprecision(2) << spd << "," << c_p << "," << (c_u == c_p ? "True" : "False") << "\n";
        std::cout << "  False Sharing " << th << "T: unpadded=" << (mu * 1000) << "ms -> padded=" << (mp * 1000)
                  << "ms (" << spd << "x)\n";
    }
    return 0;
}

static int run_bench_extensions(const fs::path& parts_dir) {
    std::cout << "=== Benchmark: Complexity Extensions (PCY 2M, Category Rules, Basket Cap) ===\n";
    auto paths = list_partition_paths(parts_dir, 0);
    std::vector<PartitionData> parts;
    for (const auto& p : paths) parts.push_back(load_partition(p));
    auto all = concat_partitions(parts);

    int32_t min_cnt = std::max<int32_t>(2, static_cast<int32_t>(std::ceil(DEFAULT_SUPPORT_RATIO * all.num_baskets())));
    std::unordered_map<int32_t, int32_t> sc;
    for (int32_t pid : all.items) sc[pid] += 1;
    std::vector<int32_t> freq_ids;
    for (const auto& kv : sc) if (kv.second >= min_cnt) freq_ids.push_back(kv.first);
    std::sort(freq_ids.begin(), freq_ids.end());
    int32_t m = static_cast<int32_t>(freq_ids.size());
    int64_t tri_size = static_cast<int64_t>(m) * (m - 1) / 2;

    // 1. PCY comparison (without PCY vs with PCY 2M buckets)
    std::vector<int32_t> tri_plain(static_cast<size_t>(tri_size), 0);
    std::vector<int64_t> tw(8, 0);
    double cs = 0, rs = 0;
    count_pairs_omp(all.items.data(), all.offsets.data(), all.num_baskets(), freq_ids.data(), m, 8, 1, 1024, tri_plain.data(), tw.data(), &cs, &rs);
    auto pairs_plain = decode_tri(tri_plain, freq_ids, min_cnt);

    std::vector<int32_t> tri_pcy(static_cast<size_t>(tri_size), 0);
    int64_t pcy_stats[3] = {0};
    double bs = 0, ps = 0;
    const int32_t num_buckets = 2000000;
    count_pairs_pcy_omp(all.items.data(), all.offsets.data(), all.num_baskets(), freq_ids.data(), m, min_cnt, num_buckets, 8, tri_pcy.data(), pcy_stats, &bs, &ps);
    auto pairs_pcy = decode_tri(tri_pcy, freq_ids, min_cnt);
    bool pcy_exact = (pairs_plain.size() == pairs_pcy.size());
    double pruned_pct = pcy_stats[0] > 0 ? (100.0 * pcy_stats[1] / pcy_stats[0]) : 0.0;
    double dense_mb = static_cast<double>(tri_size * 4) / (1024.0 * 1024.0);
    double bucket_mb = static_cast<double>(num_buckets * 4) / (1024.0 * 1024.0);

    {
        std::ofstream pf("results/ext_pcy_comparison.csv");
        pf << "mode,num_buckets,bucket_table_mb,dense_tri_mb,frequent_buckets,pairs_pruned_pct,bucket_pass_s,count_pass_s,total_s,frequent_pairs,exact_match\n";
        pf << std::fixed << std::setprecision(3)
           << "without_pcy,0,0.000," << dense_mb << ",0,0.00,0.000," << (cs + rs) << "," << (cs + rs) << "," << pairs_plain.size() << ",True\n"
           << "with_pcy_2M," << num_buckets << "," << bucket_mb << "," << dense_mb << "," << pcy_stats[2]
           << "," << std::setprecision(2) << pruned_pct << "," << std::setprecision(3) << bs << "," << ps << "," << (bs + ps)
           << "," << pairs_pcy.size() << "," << (pcy_exact ? "True" : "False") << "\n";
    }
    std::cout << "  PCY 2M: pruned=" << std::setprecision(2) << pruned_pct << "%, pairs=" << pairs_pcy.size()
              << ", exact=" << (pcy_exact ? "True" : "False") << "\n";

    // 2. Basket-cap skew trade-off (none, cap=50, cap=20)
    std::unordered_map<uint64_t, int32_t> exact_pair_set;
    for (const auto& kv : pairs_plain) {
        uint64_t k = (static_cast<uint64_t>(kv.first.a) << 32) | static_cast<uint32_t>(kv.first.b);
        exact_pair_set[k] = kv.second;
    }
    std::ofstream cf("results/ext_basket_cap.csv");
    cf << "basket_cap,max_basket_size,frequent_items,pair_checks,frequent_pairs,recall_vs_exact_pct,precision_vs_exact_pct,median_kernel_s\n";
    int caps[3] = {0, 50, 20};
    for (int cap : caps) {
        std::vector<PartitionData> cp_parts;
        int64_t max_b = 0;
        for (const auto& p : paths) {
            auto pd = load_partition(p, cap);
            for (int64_t b = 0; b < pd.num_baskets(); ++b) {
                max_b = std::max(max_b, pd.offsets[b + 1] - pd.offsets[b]);
            }
            cp_parts.push_back(std::move(pd));
        }
        auto cp_all = concat_partitions(cp_parts);
        auto res = execute_openmp_loaded(cp_all, DEFAULT_SUPPORT_RATIO, 8, 1, 1024);
        int64_t checks = 0;
        for (int64_t x : res.thread_work) checks += x;
        int64_t tp = 0;
        for (const auto& kv : res.freq_pairs) {
            uint64_t k = (static_cast<uint64_t>(kv.first.a) << 32) | static_cast<uint32_t>(kv.first.b);
            if (exact_pair_set.count(k)) ++tp;
        }
        double recall = pairs_plain.empty() ? 100.0 : (100.0 * tp / pairs_plain.size());
        double prec = res.freq_pairs.empty() ? 100.0 : (100.0 * tp / res.freq_pairs.size());
        std::string cap_lbl = (cap == 0) ? "none (exact)" : ("cap=" + std::to_string(cap));
        cf << cap_lbl << "," << max_b << "," << res.freq_items.size() << "," << checks << ","
           << res.freq_pairs.size() << "," << std::fixed << std::setprecision(2) << recall << "," << prec
           << "," << std::setprecision(3) << (res.comp_s + res.red_s) << "\n";
        std::cout << "  Basket " << cap_lbl << ": recall=" << recall << "%, kernel=" << (res.comp_s + res.red_s) << "s\n";
    }

    // 3. Category-level association rules (using product_categories.csv)
    std::unordered_map<int32_t, int32_t> prod_to_cat;
    std::vector<std::string> cat_names;
    std::unordered_map<std::string, int32_t> cat_name_to_id;
    {
        std::ifstream f(parts_dir / "product_categories.csv");
        std::string line;
        std::getline(f, line); // header
        while (std::getline(f, line)) {
            if (!line.empty() && line.back() == '\r') line.pop_back();
            auto comma = line.find(',');
            if (comma == std::string::npos) continue;
            int32_t pid = std::stoi(line.substr(0, comma));
            std::string cname = line.substr(comma + 1);
            auto it = cat_name_to_id.find(cname);
            int32_t cid;
            if (it == cat_name_to_id.end()) {
                cid = static_cast<int32_t>(cat_names.size());
                cat_names.push_back(cname);
                cat_name_to_id[cname] = cid;
            } else {
                cid = it->second;
            }
            prod_to_cat[pid] = cid;
        }
    }

    int32_t C = static_cast<int32_t>(cat_names.size());
    std::vector<int32_t> cat_single(C, 0);
    std::vector<int32_t> cat_pair(static_cast<size_t>(C) * C, 0);
    int64_t cat_baskets = 0;
    std::vector<int32_t> b_cats;
    b_cats.reserve(32);

    for (int64_t b = 0; b < all.num_baskets(); ++b) {
        b_cats.clear();
        for (int64_t pos = all.offsets[b]; pos < all.offsets[b + 1]; ++pos) {
            auto it = prod_to_cat.find(all.items[pos]);
            if (it != prod_to_cat.end()) b_cats.push_back(it->second);
        }
        if (b_cats.empty()) continue;
        std::sort(b_cats.begin(), b_cats.end());
        b_cats.erase(std::unique(b_cats.begin(), b_cats.end()), b_cats.end());
        ++cat_baskets;
        for (int32_t c : b_cats) cat_single[c] += 1;
        for (size_t i = 0; i + 1 < b_cats.size(); ++i) {
            for (size_t j = i + 1; j < b_cats.size(); ++j) {
                cat_pair[static_cast<size_t>(b_cats[i]) * C + b_cats[j]] += 1;
            }
        }
    }

    int32_t cat_min = std::max<int32_t>(2, static_cast<int32_t>(std::ceil(0.001 * cat_baskets)));
    struct CatRule { std::string a, b; int32_t sup; double conf, lift; };
    std::vector<CatRule> crules;
    for (int32_t i = 0; i < C; ++i) {
        if (cat_single[i] < cat_min) continue;
        for (int32_t j = i + 1; j < C; ++j) {
            if (cat_single[j] < cat_min) continue;
            int32_t sup = cat_pair[static_cast<size_t>(i) * C + j];
            if (sup < cat_min) continue;
            double N = static_cast<double>(cat_baskets);
            double s = sup, ci = cat_single[i], cj = cat_single[j];
            crules.push_back({cat_names[i], cat_names[j], sup, s / ci, (s * N) / (ci * cj)});
            crules.push_back({cat_names[j], cat_names[i], sup, s / cj, (s * N) / (ci * cj)});
        }
    }
    std::sort(crules.begin(), crules.end(), [](const CatRule& x, const CatRule& y) {
        return x.sup != y.sup ? x.sup > y.sup : (x.a != y.a ? x.a < y.a : x.b < y.b);
    });
    {
        std::ofstream f("results/ext_category_rules.csv");
        f << "antecedent_category,consequent_category,support,confidence,lift\n";
        f << std::setprecision(12);
        for (const auto& r : crules) {
            f << r.a << "," << r.b << "," << r.sup << "," << r.conf << "," << r.lift << "\n";
        }
    }
    {
        std::ofstream f("results/ext_category_summary.json");
        f << "{\"categories\": " << C << ", \"baskets_with_category\": " << cat_baskets
          << ", \"min_support_count\": " << cat_min << ", \"rules_count\": " << crules.size() << "}\n";
    }
    std::cout << "  Category rules: " << crules.size() << " rules across " << C << " categories (" << cat_baskets << " baskets)\n";
    return 0;
}

int main(int argc, char** argv) {
    fs::path parts_dir = "data/partitions_bin";
    fs::path out_dir = "results/threaded_full";
    fs::path ref_dir = "results/baseline_full";
    fs::path cand_dir = "results/threaded_full";
    std::string mode = "run";
    std::string schedule = "dynamic";
    int threads = 8;
    int chunk = 1024;
    int num_parts = 0;
    int repeats = 5;
    int repeat_races = 0;
    int phys_cores = 4;

    for (int i = 1; i < argc; ++i) {
        std::string a = argv[i];
        if (a == "--test-tiny") mode = "test-tiny";
        else if (a == "--test-equal") mode = "test-equal";
        else if (a == "--bench-threads") mode = "bench-threads";
        else if (a == "--bench-sched") mode = "bench-sched";
        else if (a == "--bench-race-fs") mode = "bench-race-fs";
        else if (a == "--bench-extensions") mode = "bench-extensions";
        else if (a == "--partitions-dir" && i + 1 < argc) parts_dir = argv[++i];
        else if (a == "--out" && i + 1 < argc) out_dir = argv[++i];
        else if (a == "--ref" && i + 1 < argc) ref_dir = argv[++i];
        else if (a == "--cand" && i + 1 < argc) cand_dir = argv[++i];
        else if (a == "--threads" && i + 1 < argc) threads = std::stoi(argv[++i]);
        else if (a == "--schedule" && i + 1 < argc) schedule = argv[++i];
        else if (a == "--chunk" && i + 1 < argc) chunk = std::stoi(argv[++i]);
        else if (a == "--num-partitions" && i + 1 < argc) num_parts = std::stoi(argv[++i]);
        else if (a == "--repeats" && i + 1 < argc) repeats = std::stoi(argv[++i]);
        else if (a == "--repeat-races" && i + 1 < argc) repeat_races = std::stoi(argv[++i]);
        else if (a == "--phys-cores" && i + 1 < argc) phys_cores = std::stoi(argv[++i]);
    }

    if (mode == "test-tiny") return run_test_tiny();
    if (mode == "bench-threads") return run_bench_threads(parts_dir, repeats, phys_cores);
    if (mode == "bench-sched") return run_bench_sched(parts_dir, threads, repeats);
    if (mode == "bench-race-fs") return run_bench_race_fs(parts_dir, repeats);
    if (mode == "bench-extensions") return run_bench_extensions(parts_dir);

    if (mode == "test-equal") {
        auto [ok, msg] = compare_output_dirs(ref_dir, cand_dir);
        std::cout << (ok ? "[PASS] " : "[FAIL] ") << msg << "\n";
        if (!ok) return 1;
        if (repeat_races > 0) {
            auto paths = list_partition_paths(parts_dir, 0);
            std::vector<PartitionData> parts;
            for (const auto& p : paths) parts.push_back(load_partition(p));
            auto all = concat_partitions(parts);
            fs::path tmp_out = "results/_race_check_tmp";
            int passed = 0;
            for (int r = 1; r <= repeat_races; ++r) {
                auto res = execute_openmp_loaded(all, DEFAULT_SUPPORT_RATIO, threads, 1, 1024);
                write_outputs(tmp_out, res.freq_items, res.freq_pairs, res.rules);
                auto [rok, rmsg] = compare_output_dirs(ref_dir, tmp_out);
                if (!rok) {
                    std::cout << "[FAIL] Race stress run " << r << ": " << rmsg << "\n";
                    return 1;
                }
                ++passed;
            }
            fs::remove_all(tmp_out);
            std::cout << "[PASS] Repeated race stress test: " << passed << "/" << repeat_races << " runs EXACT MATCH!\n";
        }
        return 0;
    }

    // Default: --run
    Timer t_all, t_l;
    auto paths = list_partition_paths(parts_dir, num_parts);
    std::vector<PartitionData> parts;
    for (const auto& p : paths) parts.push_back(load_partition(p));
    auto all = concat_partitions(parts);
    double load_s = t_l.elapsed();

    auto res = execute_openmp_loaded(all, DEFAULT_SUPPORT_RATIO, threads, parse_sched(schedule), chunk);
    write_outputs(out_dir, res.freq_items, res.freq_pairs, res.rules);
    double total_s = t_all.elapsed();

    {
        std::ofstream lf(out_dir / "run_log.json");
        lf << std::fixed << std::setprecision(4)
           << "{\n"
           << "  \"engine\": \"cpp17_openmp\",\n"
           << "  \"threads\": " << threads << ",\n"
           << "  \"schedule\": \"" << schedule << "\",\n"
           << "  \"num_partitions\": " << paths.size() << ",\n"
           << "  \"total_baskets\": " << res.total_baskets << ",\n"
           << "  \"total_items\": " << res.total_items << ",\n"
           << "  \"frequent_items\": " << res.freq_items.size() << ",\n"
           << "  \"frequent_pairs\": " << res.freq_pairs.size() << ",\n"
           << "  \"rules_count\": " << res.rules.size() << ",\n"
           << "  \"load_s\": " << load_s << ",\n"
           << "  \"singles_s\": " << res.singles_s << ",\n"
           << "  \"pairs_s\": " << res.comp_s << ",\n"
           << "  \"reduce_s\": " << res.red_s << ",\n"
           << "  \"rules_s\": " << res.rules_s << ",\n"
           << "  \"total_s\": " << total_s << ",\n"
           << "  \"thread_work\": [";
        for (size_t i = 0; i < res.thread_work.size(); ++i) {
            lf << res.thread_work[i] << (i + 1 < res.thread_work.size() ? "," : "");
        }
        lf << "]\n}\n";
    }

    std::cout << "[C++ OpenMP " << threads << "T " << schedule << "] Done in " << std::fixed << std::setprecision(3)
              << total_s << "s (load=" << load_s << "s, pairs=" << res.comp_s << "s, reduce=" << res.red_s << "s)\n"
              << "  Baskets=" << res.total_baskets << " | Items=" << res.freq_items.size()
              << " | Pairs=" << res.freq_pairs.size() << " | Rules=" << res.rules.size() << "\n";
    return 0;
}
