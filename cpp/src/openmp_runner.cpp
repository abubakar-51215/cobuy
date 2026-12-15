// CoBuy C++17 OpenMP runner, correctness checks and Part 2 / extension benchmarks.
// Links against count_pairs.dll and writes every Part 2 CSV under results/.

#include "sequential_core.hpp"
#include "sysinfo.hpp"
#include <omp.h>

#ifdef _WIN32
#define COBUY_IMPORT extern "C" __declspec(dllimport)
#else
#define COBUY_IMPORT extern "C"
#endif

COBUY_IMPORT int32_t count_singles_omp(
    const int32_t* items, int64_t n_items, int32_t num_threads,
    int32_t* out_ids, int32_t* out_counts, int32_t out_cap, double* out_sec);
COBUY_IMPORT int32_t count_pairs_omp(
    const int32_t* items, const int64_t* offsets, int64_t num_baskets,
    const int32_t* freq_ids, int32_t m, int32_t num_threads, int32_t schedule_type,
    int32_t chunk_size, int32_t* out_tri, int64_t* out_thread_work,
    double* out_compute_sec, double* out_reduce_sec);
COBUY_IMPORT int32_t count_pairs_racy_omp(
    const int32_t* items, const int64_t* offsets, int64_t num_baskets,
    const int32_t* freq_ids, int32_t m, int32_t num_threads,
    int32_t* out_tri, double* out_compute_sec);
COBUY_IMPORT int64_t bench_false_sharing_micro(
    int32_t num_threads, int64_t iters_per_thread, int32_t use_padding, double* out_sec);
COBUY_IMPORT int64_t bench_false_sharing_omp(
    const int32_t* items, const int64_t* offsets, int64_t num_baskets,
    const int32_t* freq_ids, int32_t m, int32_t num_threads,
    int32_t use_padding, int32_t iters, double* out_sec);
COBUY_IMPORT int32_t count_pairs_pcy_omp(
    const int32_t* items, const int64_t* offsets, int64_t num_baskets,
    const int32_t* freq_ids, int32_t m, int32_t min_count, int32_t num_buckets,
    int32_t num_threads, int32_t* out_tri, int64_t* out_stats,
    double* out_bucket_sec, double* out_count_sec);

using namespace cobuy;

static const char* kUsage =
    "Usage: openmp_runner.exe [mode] [options]\n"
    "  modes  : (default run) --test-tiny --test-equal --bench-threads --bench-sched\n"
    "           --bench-race-fs --bench-extensions --env-check\n"
    "  options: --partitions-dir DIR --out DIR --ref DIR --cand DIR --threads N\n"
    "           --schedule static|dynamic|guided --chunk N --num-partitions N\n"
    "           --support RATIO --repeats N --repeat-races N --phys-cores N";

struct OmpRunResult {
    int64_t total_baskets = 0;
    int64_t total_items = 0;
    int32_t min_count = 0;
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
    if (s == "guided") return 2;
    std::cerr << "ERROR: unknown schedule '" << s << "' (use static|dynamic|guided)\n";
    std::exit(2);
}

static std::vector<std::pair<PairKey, int32_t>> decode_tri(
    const std::vector<int32_t>& tri, const std::vector<int32_t>& freq_ids, int32_t min_count) {
    const int32_t m = static_cast<int32_t>(freq_ids.size());
    std::vector<std::pair<PairKey, int32_t>> out;
    for (int32_t i = 0; i < m - 1; ++i) {
        const int64_t base = static_cast<int64_t>(i) * (2LL * m - i - 1) / 2 - (i + 1);
        for (int32_t j = i + 1; j < m; ++j) {
            const int32_t c = tri[base + j];
            if (c >= min_count) out.push_back({{freq_ids[i], freq_ids[j]}, c});
        }
    }
    return out;
}

// Full in-memory OpenMP pipeline: parallel singles -> parallel pairs -> decode -> rules
static OmpRunResult execute_openmp_loaded(const PartitionData& all, double support_ratio,
                                          int threads, int sched_code, int chunk_size) {
    OmpRunResult r;
    Timer t_all;
    r.total_baskets = all.num_baskets();
    r.total_items = static_cast<int64_t>(all.items.size());
    r.min_count = std::max<int32_t>(2, static_cast<int32_t>(std::ceil(support_ratio * r.total_baskets)));

    // 1. Singles in parallel (private hash tables per thread + merge)
    const int32_t cap = 1 << 21;
    std::vector<int32_t> ids(static_cast<size_t>(cap)), cnts(static_cast<size_t>(cap));
    double singles_sec = 0.0;
    int32_t n_unique = count_singles_omp(all.items.data(), r.total_items, threads,
                                         ids.data(), cnts.data(), cap, &singles_sec);
    if (n_unique < 0) {
        std::cerr << "ERROR: count_singles_omp output buffer too small\n";
        std::exit(3);
    }
    Timer t_sel;
    std::vector<int32_t> freq_ids;
    for (int32_t i = 0; i < n_unique; ++i) {
        if (cnts[i] >= r.min_count) {
            r.freq_items[ids[i]] = cnts[i];
            freq_ids.push_back(ids[i]);
        }
    }
    std::sort(freq_ids.begin(), freq_ids.end());
    r.singles_s = singles_sec + t_sel.elapsed();

    // 2. Pairs in the OpenMP kernel
    const int32_t m = static_cast<int32_t>(freq_ids.size());
    const int64_t tri_size = static_cast<int64_t>(m) * (m - 1) / 2;
    std::vector<int32_t> tri(static_cast<size_t>(std::max<int64_t>(1, tri_size)), 0);
    r.thread_work.assign(static_cast<size_t>(threads), 0);
    if (m >= 2) {
        count_pairs_omp(all.items.data(), all.offsets.data(), r.total_baskets,
                        freq_ids.data(), m, threads, sched_code, chunk_size,
                        tri.data(), r.thread_work.data(), &r.comp_s, &r.red_s);
    }

    Timer t;
    r.freq_pairs = decode_tri(tri, freq_ids, r.min_count);
    r.decode_s = t.elapsed();
    t.reset();
    r.rules = build_rules(r.freq_items, r.freq_pairs, r.total_baskets);
    r.rules_s = t.elapsed();
    r.total_s = t_all.elapsed();
    return r;
}

static PartitionData load_all(const fs::path& parts_dir, int num_parts, int cap = 0) {
    auto paths = list_partition_paths(parts_dir, num_parts);
    if (paths.empty()) {
        std::cerr << "ERROR: No .bin partitions found in " << parts_dir << "\n";
        std::exit(1);
    }
    std::vector<PartitionData> parts;
    for (const auto& p : paths) parts.push_back(load_partition(p, cap));
    return concat_partitions(parts);
}

static int run_env_check() {
    const std::string pwr = detect_ac_power();
    const std::string plan = detect_power_plan();
    std::cout << "=== C++ Runtime Hardware Check ===\n"
              << "  Logical threads : " << detect_logical_threads() << "\n"
              << "  Physical cores  : " << detect_physical_cores() << "\n"
              << "  RAM (GB)        : " << std::fixed << std::setprecision(1) << detect_ram_gb() << "\n"
              << "  OpenMP max thr  : " << omp_get_max_threads() << "\n"
              << "  Power Source    : " << pwr << "\n"
              << "  Power Plan      : " << plan << "\n";
    if (pwr == "Battery") {
        std::cerr << "WARNING: Running on BATTERY! Plug in AC charger and set Best Performance before benchmarking.\n";
    }
    return 0;
}

static int run_test_tiny() {
    std::cout << "=== Test Tiny (10 Hand-Calculated Baskets) ===\n";
    // Hand counts: item 10 -> 7, item 20 -> 7, item 30 -> 5, item 40 -> 2, item 50 -> 1
    // With min count 3 (0.30 x 10): frequent items {10, 20, 30}
    // Pairs: (10,20)=5, (10,30)=3, (20,30)=3 -> 3 pairs, 6 rules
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

    bool ok = true;
    // Parallel engine, every thread count and schedule
    for (int th : {1, 2, 4, 8}) {
        for (int sc : {0, 1, 2}) {
            auto res = execute_openmp_loaded(pd, 0.30, th, sc, 2);
            bool c = (res.freq_items.size() == 3 && res.freq_items[10] == 7 &&
                      res.freq_items[20] == 7 && res.freq_items[30] == 5 &&
                      res.freq_pairs.size() == 3 && res.rules.size() == 6);
            bool rule_ok = false;
            for (const auto& r : res.rules) {
                if (r.ant == 10 && r.cons == 20) {
                    rule_ok = (r.support == 5 && std::fabs(r.confidence - 5.0 / 7.0) < 1e-12 &&
                               std::fabs(r.lift - 50.0 / 49.0) < 1e-12);
                }
            }
            ok = ok && c && rule_ok;
        }
    }
    // Sequential engine
    std::vector<PartitionData> one{pd};
    auto s = run_sequential_core(one, 0.30);
    ok = ok && s.freq_items.size() == 3 && s.freq_pairs.size() == 3 && s.rules.size() == 6;

    std::cout << (ok ? "[PASS] Sequential and OpenMP (1/2/4/8 threads x static/dynamic/guided) match the hand-computed answer (3 items, 3 pairs, 6 rules).\n"
                     : "[FAIL] Tiny 10-basket mismatch!\n");
    return ok ? 0 : 1;
}

static double min_of(const std::vector<double>& v) {
    return *std::min_element(v.begin(), v.end());
}

static int run_bench_threads(const fs::path& parts_dir, int repeats, int phys_cores, double support) {
    const int log_threads = detect_logical_threads();
    const std::string pwr_str = detect_ac_power();
    const std::string plan_str = detect_power_plan();
#ifdef _WIN32
    const std::string bind_str = "unsupported (MinGW libgomp)";
    const std::string pin_str = "Win32_SetThreadAffinityMask_spread_cpu2";
#else
    const char* env_bind = std::getenv("OMP_PROC_BIND");
    const std::string bind_str = env_bind ? env_bind : "unset";
    const std::string pin_str = "OS_default";
#endif

    if (pwr_str == "Battery") {
        std::cerr << "WARNING: Laptop is running on BATTERY (" << plan_str
                  << ")! Numbers may be throttled. Plug in AC charger + Best Performance.\n";
    }

    std::cout << "=== Benchmark: Pinned Interleaved Thread Scaling (2x warm-up + " << repeats
              << " round-robin repeats: seq, 1T, 2T, 4T, 8T; physical cores = " << phys_cores
              << "; power=" << pwr_str << "/" << plan_str << "; pinning=" << pin_str << ") ===\n";

#ifdef _WIN32
    _putenv("COBUY_PIN_THREADS=1");
#else
    setenv("COBUY_PIN_THREADS", "1", 1);
#endif
    // Pin main thread (sequential baseline & 1T) to logical CPU 2 (physical core 1, avoiding core-0 interrupts)
    pin_thread_spread(0, phys_cores, log_threads);

    Timer t_l;
    auto paths = list_partition_paths(parts_dir, 0);
    std::vector<PartitionData> parts;
    for (const auto& p : paths) parts.push_back(load_partition(p));
    const double load_once_s = t_l.elapsed();
    auto all = concat_partitions(parts);

    // 2x untimed warm-up runs (1x sequential + 1x OpenMP) so the first timed run is never an outlier
    (void)run_sequential_core(parts, support);
    (void)execute_openmp_loaded(all, support, std::min(4, phys_cores), 1, 1024);

    std::ofstream raw("results/bench_threads_raw.csv");
    raw << "engine,threads,run_idx,load_once_s,singles_s,pairs_compute_s,reduce_s,decode_rules_s,compute_total_s,e2e_s\n";

    const std::vector<int> thread_list = {1, 2, 4, 8};
    std::vector<double> seq_e2e, seq_singles, seq_pairs;
    std::map<int, std::vector<double>> s_v, c_v, r_v, k_v, e_v;

    // Interleaved round-robin execution eliminates thermal/ordering drift between configs
    for (int rep = 1; rep <= repeats; ++rep) {
        pin_thread_spread(0, phys_cores, log_threads);
        auto s = run_sequential_core(parts, support);
        const double scomp = s.singles_s + s.pairs_s + s.decode_s + s.rules_s;
        seq_e2e.push_back(load_once_s + scomp);
        seq_singles.push_back(s.singles_s);
        seq_pairs.push_back(s.pairs_s);
        raw << "sequential,1," << rep << "," << std::fixed << std::setprecision(4)
            << load_once_s << "," << s.singles_s << "," << s.pairs_s << ",0.0000,"
            << (s.decode_s + s.rules_s) << "," << scomp << "," << (load_once_s + scomp) << "\n";

        for (int th : thread_list) {
            auto res = execute_openmp_loaded(all, support, th, 1, 1024);
            const double ks = res.comp_s + res.red_s;
            const double e2e = load_once_s + res.total_s;
            s_v[th].push_back(res.singles_s);
            c_v[th].push_back(res.comp_s);
            r_v[th].push_back(res.red_s);
            k_v[th].push_back(ks);
            e_v[th].push_back(e2e);
            raw << "openmp," << th << "," << rep << "," << std::fixed << std::setprecision(4)
                << load_once_s << "," << res.singles_s << "," << res.comp_s << "," << res.red_s << ","
                << (res.decode_s + res.rules_s) << "," << res.total_s << "," << e2e << "\n";
        }
    }

    const double t1_seq_med = median_of(seq_e2e);
    const double t1_seq_min = min_of(seq_e2e);
    std::cout << "  Sequential baseline: median E2E=" << std::setprecision(3) << t1_seq_med
              << "s (min=" << t1_seq_min << "s | singles=" << median_of(seq_singles)
              << "s, pairs=" << median_of(seq_pairs) << "s, load_once=" << load_once_s << "s)\n";

    std::ofstream sum("results/bench_threads_summary.csv");
    sum << "threads,physical_cores,power_source,power_plan,omp_proc_bind,thread_pinning,load_once_s,median_singles_s,median_compute_s,median_reduce_s,"
           "min_kernel_s,median_kernel_s,kernel_speedup,efficiency_vs_threads_pct,efficiency_vs_phys_cores_pct,"
           "karp_flatt_e,smt_note,min_e2e_s,median_e2e_s,e2e_speedup,seq_min_e2e_s,seq_median_e2e_s,"
           "min_speedup_vs_seq,speedup_vs_seq,efficiency_vs_seq_phys_pct\n";

    double t1_kernel = 0.0, t1_e2e = 0.0;
    for (int th : thread_list) {
        const double ms = median_of(s_v[th]), mc = median_of(c_v[th]), mr = median_of(r_v[th]);
        const double mk = median_of(k_v[th]), mink = min_of(k_v[th]);
        const double me = median_of(e_v[th]), mine = min_of(e_v[th]);
        if (th == 1) { t1_kernel = mk; t1_e2e = me; }
        const double spd_k = t1_kernel / mk;
        const double spd_e = t1_e2e / me;
        const double spd_seq_med = t1_seq_med / me;
        const double spd_seq_min = t1_seq_min / mine;
        const int p_phys = std::min(th, phys_cores);
        const double eff_t = 100.0 * spd_k / th;
        const double eff_p = 100.0 * spd_k / p_phys;
        const double eff_seq = 100.0 * spd_seq_med / p_phys;
        // Karp-Flatt computed with p = number of OpenMP threads (mathematically valid when SMT > phys_cores)
        const double kf = (th > 1) ? ((1.0 / spd_k) - (1.0 / th)) / (1.0 - (1.0 / th)) : 0.0;
        const std::string smt_note = (th > phys_cores)
            ? (spd_k > phys_cores ? "SMT_latency_hiding_exceeds_phys_cores" : "SMT_logical_threads")
            : "physical_cores";

        sum << th << "," << phys_cores << "," << pwr_str << "," << plan_str << "," << bind_str << "," << pin_str << ","
            << std::fixed << std::setprecision(4) << load_once_s << ","
            << ms << "," << mc << "," << mr << "," << mink << "," << mk << ","
            << std::setprecision(3) << spd_k << "," << std::setprecision(2) << eff_t << "," << eff_p << ","
            << std::setprecision(4) << kf << "," << smt_note << ","
            << mine << "," << me << "," << std::setprecision(3) << spd_e << ","
            << std::setprecision(4) << t1_seq_min << "," << t1_seq_med << ","
            << std::setprecision(3) << spd_seq_min << "," << spd_seq_med << ","
            << std::setprecision(2) << eff_seq << "\n";
        std::cout << "  " << th << "T: singles=" << std::setprecision(3) << ms
                  << "s kernel=" << mk << "s (min=" << mink << "s, " << spd_k << "x vs 1T)"
                  << " E2E=" << me << "s (min=" << mine << "s, med=" << spd_seq_med
                  << "x / min=" << spd_seq_min << "x vs seq, " << std::setprecision(1) << eff_seq
                  << "% of " << p_phys << "C) KF(p=" << th << ")=" << std::setprecision(4) << kf << "\n";
    }
    return 0;
}

static int run_bench_sched(const fs::path& parts_dir, int threads, int repeats, double support) {
    std::cout << "=== Benchmark: OpenMP Scheduling (static, dynamic, guided) ===\n";
    auto hash_all = load_all(parts_dir, 4); // 4 shards (~1.54M baskets)

    // Clustered skew: heaviest baskets first, so a static split overloads thread 0
    const int64_t nb = hash_all.num_baskets();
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
    const Strat strats[4] = {{"static", 0, 64}, {"dynamic(64)", 1, 64}, {"dynamic(1024)", 1, 1024}, {"guided(64)", 2, 64}};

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
                auto res = execute_openmp_loaded(ds, support, threads, st.code, st.chunk);
                c_v.push_back(res.comp_s);
                r_v.push_back(res.red_s);
                t_v.push_back(res.comp_s + res.red_s);
                const int64_t mn = *std::min_element(res.thread_work.begin(), res.thread_work.end());
                const int64_t mx = *std::max_element(res.thread_work.begin(), res.thread_work.end());
                double avg = 0.0;
                for (int64_t x : res.thread_work) avg += static_cast<double>(x);
                avg /= threads;
                last_min = mn;
                last_max = mx;
                last_imb = avg > 0 ? (mx / avg) : 1.0;
            }
            out << wname << "," << st.name << "," << threads << "," << std::fixed << std::setprecision(4)
                << median_of(c_v) << "," << median_of(r_v) << "," << median_of(t_v) << ","
                << std::setprecision(3) << last_imb << "," << last_min << "," << last_max << "\n";
            std::cout << "  " << wname << " | " << st.name << ": " << std::setprecision(4) << median_of(c_v)
                      << "s (imbalance " << std::setprecision(3) << last_imb << "x)\n";
        }
    }
    return 0;
}

static int run_bench_race_fs(const fs::path& parts_dir, int repeats, double support) {
    std::cout << "=== Benchmark: Race Condition and False Sharing ===\n";
    auto all = load_all(parts_dir, 4);

    const int32_t min_cnt = std::max<int32_t>(2, static_cast<int32_t>(std::ceil(support * all.num_baskets())));
    OpenHashCounter sc(19);
    for (int32_t pid : all.items) sc.add(pid);
    std::vector<int32_t> freq_ids;
    for (size_t i = 0; i < sc.keys.size(); ++i) {
        if (sc.keys[i] >= 0 && sc.counts[i] >= min_cnt) freq_ids.push_back(sc.keys[i]);
    }
    std::sort(freq_ids.begin(), freq_ids.end());
    const int32_t m = static_cast<int32_t>(freq_ids.size());
    const int64_t tri_size = static_cast<int64_t>(m) * (m - 1) / 2;

    // 1. Race condition: one shared table without protection vs private tables + reduction
    std::vector<int32_t> tri_safe(static_cast<size_t>(tri_size), 0);
    std::vector<int64_t> tw(8, 0);
    double cs = 0, rs = 0;
    count_pairs_omp(all.items.data(), all.offsets.data(), all.num_baskets(), freq_ids.data(), m, 8, 1, 1024,
                    tri_safe.data(), tw.data(), &cs, &rs);
    int64_t exact_sum = 0;
    for (int32_t x : tri_safe) exact_sum += x;

    std::ofstream rf("results/bench_race_condition.csv");
    rf << "run,exact_total_updates,racy_total_updates,lost_updates,mismatched_cells,safe_lost_updates\n";
    std::vector<int32_t> tri_racy(static_cast<size_t>(tri_size), 0);
    std::vector<int32_t> tri_safe2(static_cast<size_t>(tri_size), 0);
    for (int run = 1; run <= repeats; ++run) {
        double rc = 0;
        count_pairs_racy_omp(all.items.data(), all.offsets.data(), all.num_baskets(), freq_ids.data(), m, 8,
                             tri_racy.data(), &rc);
        count_pairs_omp(all.items.data(), all.offsets.data(), all.num_baskets(), freq_ids.data(), m, 8, 1, 1024,
                        tri_safe2.data(), tw.data(), &cs, &rs);
        int64_t racy_sum = 0, safe_sum = 0, mismatched = 0;
        for (int64_t i = 0; i < tri_size; ++i) {
            racy_sum += tri_racy[i];
            safe_sum += tri_safe2[i];
            if (tri_racy[i] != tri_safe[i]) ++mismatched;
        }
        rf << run << "," << exact_sum << "," << racy_sum << "," << (exact_sum - racy_sum) << ","
           << mismatched << "," << (exact_sum - safe_sum) << "\n";
        std::cout << "  Race run " << run << ": racy lost " << (exact_sum - racy_sum)
                  << " updates (" << mismatched << " wrong cells); private tables lost "
                  << (exact_sum - safe_sum) << "\n";
    }

    // 2. False sharing, clean micro-benchmark: counter[tid]++ in a tight loop
    const int64_t iters = 20000000;
    std::ofstream fsf("results/bench_false_sharing_summary.csv");
    fsf << "threads,unpadded_median_s,padded_64B_median_s,speedup_from_fix,exact_pair_count,output_identical,iters_per_thread\n";
    for (int th : {1, 2, 4, 8}) {
        std::vector<double> u_v, p_v;
        int64_t c_u = 0, c_p = 0;
        for (int rep = 0; rep < repeats; ++rep) {
            double su = 0, sp = 0;
            c_u = bench_false_sharing_micro(th, iters, 0, &su);
            c_p = bench_false_sharing_micro(th, iters, 1, &sp);
            u_v.push_back(su);
            p_v.push_back(sp);
        }
        const double mu = median_of(u_v), mp = median_of(p_v);
        const double spd = mu / std::max(mp, 1e-9);
        const bool same = (c_u == c_p) && (c_u == static_cast<int64_t>(th) * iters);
        fsf << th << "," << std::fixed << std::setprecision(4) << mu << "," << mp << ","
            << std::setprecision(2) << spd << "," << c_p << "," << (same ? "True" : "False") << "," << iters << "\n";
        std::cout << "  False sharing micro " << th << "T: unpadded=" << std::setprecision(1) << (mu * 1000)
                  << "ms padded=" << (mp * 1000) << "ms (" << std::setprecision(2) << spd << "x), total="
                  << c_p << (same ? " exact" : " MISMATCH") << "\n";
    }

    // 3. Same idea inside the real workload (counters touched once per basket)
    std::ofstream wf("results/bench_false_sharing_workload.csv");
    wf << "threads,unpadded_median_s,padded_64B_median_s,speedup_from_fix,exact_pair_count,output_identical\n";
    for (int th : {1, 2, 4, 8}) {
        std::vector<double> u_v, p_v;
        int64_t c_u = 0, c_p = 0;
        for (int rep = 0; rep < repeats; ++rep) {
            double su = 0, sp = 0;
            c_u = bench_false_sharing_omp(all.items.data(), all.offsets.data(), all.num_baskets(), freq_ids.data(), m, th, 0, 25, &su);
            c_p = bench_false_sharing_omp(all.items.data(), all.offsets.data(), all.num_baskets(), freq_ids.data(), m, th, 1, 25, &sp);
            u_v.push_back(su);
            p_v.push_back(sp);
        }
        const double mu = median_of(u_v), mp = median_of(p_v);
        wf << th << "," << std::fixed << std::setprecision(4) << mu << "," << mp << ","
           << std::setprecision(2) << (mu / std::max(mp, 1e-9)) << "," << c_p << ","
           << (c_u == c_p ? "True" : "False") << "\n";
    }
    return 0;
}

static int run_bench_extensions(const fs::path& parts_dir, double support) {
    std::cout << "=== Benchmark: Extensions (PCY 2M buckets, category rules, basket cap) ===\n";
    auto paths = list_partition_paths(parts_dir, 0);
    auto all = load_all(parts_dir, 0);

    const int32_t min_cnt = std::max<int32_t>(2, static_cast<int32_t>(std::ceil(support * all.num_baskets())));
    OpenHashCounter sc(19);
    for (int32_t pid : all.items) sc.add(pid);
    std::vector<int32_t> freq_ids;
    for (size_t i = 0; i < sc.keys.size(); ++i) {
        if (sc.keys[i] >= 0 && sc.counts[i] >= min_cnt) freq_ids.push_back(sc.keys[i]);
    }
    std::sort(freq_ids.begin(), freq_ids.end());
    const int32_t m = static_cast<int32_t>(freq_ids.size());
    const int64_t tri_size = static_cast<int64_t>(m) * (m - 1) / 2;

    // 1. PCY vs plain counting
    std::vector<int32_t> tri_plain(static_cast<size_t>(tri_size), 0);
    std::vector<int64_t> tw(8, 0);
    double cs = 0, rs = 0;
    count_pairs_omp(all.items.data(), all.offsets.data(), all.num_baskets(), freq_ids.data(), m, 8, 1, 1024,
                    tri_plain.data(), tw.data(), &cs, &rs);
    auto pairs_plain = decode_tri(tri_plain, freq_ids, min_cnt);

    std::vector<int32_t> tri_pcy(static_cast<size_t>(tri_size), 0);
    int64_t pcy_stats[3] = {0, 0, 0};
    double bs = 0, ps = 0;
    const int32_t num_buckets = 2000000;
    count_pairs_pcy_omp(all.items.data(), all.offsets.data(), all.num_baskets(), freq_ids.data(), m, min_cnt,
                        num_buckets, 8, tri_pcy.data(), pcy_stats, &bs, &ps);
    auto pairs_pcy = decode_tri(tri_pcy, freq_ids, min_cnt);
    const bool pcy_exact = (pairs_plain == pairs_pcy);
    const double pruned_pct = pcy_stats[0] > 0 ? (100.0 * pcy_stats[1] / pcy_stats[0]) : 0.0;
    const double dense_mb = static_cast<double>(tri_size * 4) / (1024.0 * 1024.0);
    const double bucket_mb = static_cast<double>(num_buckets) * 4.0 / (1024.0 * 1024.0);
    {
        std::ofstream pf("results/ext_pcy_comparison.csv");
        pf << "mode,num_buckets,bucket_table_mb,dense_tri_mb,frequent_buckets,pairs_pruned_pct,bucket_pass_s,count_pass_s,total_s,frequent_pairs,exact_match\n";
        pf << std::fixed << std::setprecision(3)
           << "without_pcy,0,0.000," << dense_mb << ",0,0.00,0.000," << (cs + rs) << "," << (cs + rs) << ","
           << pairs_plain.size() << ",True\n"
           << "with_pcy_2M," << num_buckets << "," << bucket_mb << "," << dense_mb << "," << pcy_stats[2] << ","
           << std::setprecision(2) << pruned_pct << "," << std::setprecision(3) << bs << "," << ps << ","
           << (bs + ps) << "," << pairs_pcy.size() << "," << (pcy_exact ? "True" : "False") << "\n";
    }
    std::cout << "  PCY: pruned " << std::setprecision(2) << pruned_pct << "% of pair updates, exact="
              << (pcy_exact ? "True" : "False") << "\n";

    // 2. Basket-size cap trade-off
    std::unordered_map<uint64_t, int32_t> exact_pair_set;
    for (const auto& kv : pairs_plain) {
        exact_pair_set[(static_cast<uint64_t>(kv.first.a) << 32) | static_cast<uint32_t>(kv.first.b)] = kv.second;
    }
    std::ofstream cf("results/ext_basket_cap.csv");
    cf << "basket_cap,max_basket_size,frequent_items,pair_checks,frequent_pairs,recall_vs_exact_pct,precision_vs_exact_pct,median_kernel_s\n";
    for (int cap : {0, 50, 20}) {
        std::vector<PartitionData> cp_parts;
        int64_t max_b = 0;
        for (const auto& p : paths) {
            auto pd = load_partition(p, cap);
            for (int64_t b = 0; b < pd.num_baskets(); ++b) max_b = std::max(max_b, pd.offsets[b + 1] - pd.offsets[b]);
            cp_parts.push_back(std::move(pd));
        }
        auto cp_all = concat_partitions(cp_parts);
        std::vector<double> kv;
        OmpRunResult res;
        for (int rep = 0; rep < 3; ++rep) {
            res = execute_openmp_loaded(cp_all, support, 8, 1, 1024);
            kv.push_back(res.comp_s + res.red_s);
        }
        int64_t checks = 0;
        for (int64_t x : res.thread_work) checks += x;
        int64_t tp = 0;
        for (const auto& p : res.freq_pairs) {
            if (exact_pair_set.count((static_cast<uint64_t>(p.first.a) << 32) | static_cast<uint32_t>(p.first.b))) ++tp;
        }
        const double recall = pairs_plain.empty() ? 100.0 : (100.0 * tp / pairs_plain.size());
        const double prec = res.freq_pairs.empty() ? 100.0 : (100.0 * tp / res.freq_pairs.size());
        const std::string lbl = (cap == 0) ? "none (exact)" : ("cap=" + std::to_string(cap));
        cf << lbl << "," << max_b << "," << res.freq_items.size() << "," << checks << "," << res.freq_pairs.size()
           << "," << std::fixed << std::setprecision(2) << recall << "," << prec << ","
           << std::setprecision(3) << median_of(kv) << "\n";
        std::cout << "  Basket " << lbl << ": recall=" << recall << "%, kernel=" << median_of(kv) << "s\n";
    }

    // 3. Category-level rules
    std::unordered_map<int32_t, int32_t> prod_to_cat;
    std::vector<std::string> cat_names;
    std::unordered_map<std::string, int32_t> cat_id;
    {
        std::ifstream f(parts_dir / "product_categories.csv");
        std::string line;
        std::getline(f, line);
        while (std::getline(f, line)) {
            if (!line.empty() && line.back() == '\r') line.pop_back();
            const auto comma = line.find(',');
            if (comma == std::string::npos) continue;
            const int32_t pid = std::stoi(line.substr(0, comma));
            const std::string cname = line.substr(comma + 1);
            auto it = cat_id.find(cname);
            int32_t cid;
            if (it == cat_id.end()) {
                cid = static_cast<int32_t>(cat_names.size());
                cat_names.push_back(cname);
                cat_id[cname] = cid;
            } else {
                cid = it->second;
            }
            prod_to_cat[pid] = cid;
        }
    }
    const int32_t C = static_cast<int32_t>(cat_names.size());
    std::vector<int32_t> cat_single(static_cast<size_t>(C), 0);
    std::vector<int32_t> cat_pair(static_cast<size_t>(C) * C, 0);
    int64_t cat_baskets = 0;
    std::vector<int32_t> b_cats;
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
            for (size_t j = i + 1; j < b_cats.size(); ++j) cat_pair[static_cast<size_t>(b_cats[i]) * C + b_cats[j]] += 1;
        }
    }
    const int32_t cat_min = std::max<int32_t>(2, static_cast<int32_t>(std::ceil(0.001 * cat_baskets)));
    struct CatRule { std::string a, b; int32_t sup; double conf, lift; };
    std::vector<CatRule> crules;
    for (int32_t i = 0; i < C; ++i) {
        if (cat_single[i] < cat_min) continue;
        for (int32_t j = i + 1; j < C; ++j) {
            if (cat_single[j] < cat_min) continue;
            const int32_t sup = cat_pair[static_cast<size_t>(i) * C + j];
            if (sup < cat_min) continue;
            const double N = static_cast<double>(cat_baskets), s = sup, ci = cat_single[i], cj = cat_single[j];
            crules.push_back({cat_names[i], cat_names[j], sup, s / ci, (s * N) / (ci * cj)});
            crules.push_back({cat_names[j], cat_names[i], sup, s / cj, (s * N) / (ci * cj)});
        }
    }
    std::sort(crules.begin(), crules.end(), [](const CatRule& x, const CatRule& y) {
        return x.sup != y.sup ? x.sup > y.sup : (x.a != y.a ? x.a < y.a : x.b < y.b);
    });
    {
        std::ofstream f("results/ext_category_rules.csv");
        f << "antecedent_category,consequent_category,support,confidence,lift\n" << std::setprecision(12);
        for (const auto& r : crules) f << r.a << "," << r.b << "," << r.sup << "," << r.conf << "," << r.lift << "\n";
    }
    {
        std::ofstream f("results/ext_category_summary.json");
        f << "{\"categories\": " << C << ", \"baskets_with_category\": " << cat_baskets
          << ", \"min_support_count\": " << cat_min << ", \"rules_count\": " << crules.size() << "}\n";
    }
    std::cout << "  Category rules: " << crules.size() << " across " << C << " categories\n";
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
    int phys_cores = detect_physical_cores();
    double support = DEFAULT_SUPPORT_RATIO;

    for (int i = 1; i < argc; ++i) {
        const std::string a = argv[i];
        const bool v = (i + 1 < argc);
        if (a == "--test-tiny") mode = "test-tiny";
        else if (a == "--test-equal") mode = "test-equal";
        else if (a == "--bench-threads") mode = "bench-threads";
        else if (a == "--bench-sched") mode = "bench-sched";
        else if (a == "--bench-race-fs") mode = "bench-race-fs";
        else if (a == "--bench-extensions") mode = "bench-extensions";
        else if (a == "--env-check") mode = "env-check";
        else if (a == "--partitions-dir" && v) parts_dir = argv[++i];
        else if (a == "--out" && v) out_dir = argv[++i];
        else if (a == "--ref" && v) ref_dir = argv[++i];
        else if (a == "--cand" && v) cand_dir = argv[++i];
        else if (a == "--threads" && v) threads = std::stoi(argv[++i]);
        else if (a == "--schedule" && v) schedule = argv[++i];
        else if (a == "--chunk" && v) chunk = std::stoi(argv[++i]);
        else if (a == "--num-partitions" && v) num_parts = std::stoi(argv[++i]);
        else if (a == "--repeats" && v) repeats = std::stoi(argv[++i]);
        else if (a == "--repeat-races" && v) repeat_races = std::stoi(argv[++i]);
        else if (a == "--phys-cores" && v) phys_cores = std::stoi(argv[++i]);
        else if (a == "--support" && v) support = std::stod(argv[++i]);
        else die_unknown_flag(a, kUsage);
    }
    const int sched_code = parse_sched(schedule);

    if (mode == "env-check") return run_env_check();
    if (mode == "test-tiny") return run_test_tiny();
    if (mode == "bench-threads") return run_bench_threads(parts_dir, repeats, phys_cores, support);
    if (mode == "bench-sched") return run_bench_sched(parts_dir, threads, repeats, support);
    if (mode == "bench-race-fs") return run_bench_race_fs(parts_dir, repeats, support);
    if (mode == "bench-extensions") return run_bench_extensions(parts_dir, support);

    if (mode == "test-equal") {
        auto [ok, msg] = compare_output_dirs(ref_dir, cand_dir);
        std::cout << (ok ? "[PASS] " : "[FAIL] ") << msg << "\n";
        if (!ok) return 1;
        if (repeat_races > 0) {
            auto all = load_all(parts_dir, num_parts);
            const fs::path tmp_out = "results/_race_check_tmp";
            int passed = 0;
            for (int r = 1; r <= repeat_races; ++r) {
                // Cycle through every schedule and thread count
                const int th = (r % 4 == 1) ? 1 : (r % 4 == 2) ? 2 : (r % 4 == 3) ? 4 : 8;
                const int sc = r % 3;
                auto res = execute_openmp_loaded(all, support, th, sc, 1024);
                write_outputs(tmp_out, res.freq_items, res.freq_pairs, res.rules);
                auto [rok, rmsg] = compare_output_dirs(ref_dir, tmp_out);
                if (!rok) {
                    std::cout << "[FAIL] Repeat " << r << " (" << th << "T, sched " << sc << "): " << rmsg << "\n";
                    return 1;
                }
                ++passed;
            }
            fs::remove_all(tmp_out);
            std::cout << "[PASS] Repeated stress test: " << passed << "/" << repeat_races
                      << " runs (1/2/4/8 threads x static/dynamic/guided) EXACT MATCH\n";
        }
        return 0;
    }

    // Default: one OpenMP run that writes output files
    Timer t_all, t_l;
    auto all = load_all(parts_dir, num_parts);
    const double load_s = t_l.elapsed();
    auto res = execute_openmp_loaded(all, support, threads, sched_code, chunk);
    write_outputs(out_dir, res.freq_items, res.freq_pairs, res.rules);
    const double total_s = t_all.elapsed();

    {
        std::ofstream lf(out_dir / "run_log.json");
        lf << std::fixed << std::setprecision(4)
           << "{\n"
           << "  \"engine\": \"cpp17_openmp\",\n"
           << "  \"threads\": " << threads << ",\n"
           << "  \"schedule\": \"" << schedule << "\",\n"
           << "  \"support_ratio\": " << std::setprecision(6) << support << std::setprecision(4) << ",\n"
           << "  \"num_partitions\": " << list_partition_paths(parts_dir, num_parts).size() << ",\n"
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
              << total_s << "s (load=" << load_s << "s, singles=" << res.singles_s << "s, pairs=" << res.comp_s
              << "s, reduce=" << res.red_s << "s)\n"
              << "  Baskets=" << res.total_baskets << " | Items=" << res.freq_items.size()
              << " | Pairs=" << res.freq_pairs.size() << " | Rules=" << res.rules.size() << "\n";
    return 0;
}
