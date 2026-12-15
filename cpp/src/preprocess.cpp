// CoBuy Pure C++17 Streaming Preprocessor & 9-Column Profiler
// Streams 5.28 GB REES46 2019-Oct.csv (42,448,764 rows) in ~30 seconds:
//   1. Spills (session_hash64, product_id) into 24 deterministic shard buffers (fnv1a_64 % 24)
//      while profiling all 9 columns (event_time, event_type, product_id, category_id,
//      category_code, brand, price, user_id, user_session).
//   2. Sorts and deduplicates baskets per shard, writes data/partitions_bin/part_00.bin..part_23.bin,
//      data/partitions_bin/product_categories.csv, results/preprocessing_stats.csv,
//      results/dataset_rich_profile.json, results/product_catalog.json, results/sample_events.json.

#include "cobuy_common.hpp"

#include <array>
#include <cstdlib>
#include <unordered_set>

using namespace cobuy;

struct RawEventPair {
    uint64_t sess_hash;
    int32_t product_id;
};

struct ProductMeta {
    int32_t product_id = 0;
    std::string category_id;
    std::string category_code;
    std::string brand;
    double price = 0.0;
    int64_t views = 0;
    int64_t carts = 0;
    int64_t purchases = 0;
    double revenue = 0.0;
};

struct AggStat {
    int64_t events = 0;
    int64_t purchases = 0;
    double revenue = 0.0;
    double price_sum = 0.0;
};

struct DayStat {
    int64_t views = 0;
    int64_t carts = 0;
    int64_t purchases = 0;
    double revenue = 0.0;
};

struct SampleEvent {
    std::string event_time;
    std::string event_type;
    int32_t product_id;
    std::string category_id;
    std::string category_code;
    std::string brand;
    double price;
    int64_t user_id;
    std::string user_session;
    int partition_id;
};

// Split a CSV line with up to 9 comma-separated fields (REES46 has no quoted commas)
static inline int split_csv_9(char* line, char* fields[9]) {
    int count = 0;
    fields[count++] = line;
    for (char* p = line; *p && count < 9; ++p) {
        if (*p == ',') {
            *p = '\0';
            fields[count++] = p + 1;
        }
    }
    // Strip trailing \r or \n on last field
    char* last = fields[count - 1];
    size_t len = std::strlen(last);
    while (len > 0 && (last[len - 1] == '\r' || last[len - 1] == '\n')) {
        last[--len] = '\0';
    }
    return count;
}

int main(int argc, char** argv) {
    fs::path csv_path = R"(D:\PDC Project\Project_Files_and_Archive\Prototype_and_Data\2019-Oct.csv\2019-Oct.csv)";
    fs::path out_parts_dir = "data/partitions_bin";
    fs::path results_dir = "results";
    std::string target_event = "view";

    for (int i = 1; i < argc; ++i) {
        std::string arg = argv[i];
        if (arg == "--csv" && i + 1 < argc) csv_path = argv[++i];
        else if (arg == "--out-dir" && i + 1 < argc) out_parts_dir = argv[++i];
        else if (arg == "--results-dir" && i + 1 < argc) results_dir = argv[++i];
        else if (arg == "--event-type" && i + 1 < argc) target_event = argv[++i];
        else die_unknown_flag(arg, "preprocess");
    }

    if (!fs::exists(csv_path)) {
        std::cerr << "ERROR: CSV file not found: " << csv_path << "\n";
        return 1;
    }

    Timer total_timer;
    fs::create_directories(out_parts_dir);
    fs::create_directories(results_dir);

    const double file_size_gb = static_cast<double>(fs::file_size(csv_path)) / (1024.0 * 1024.0 * 1024.0);
    std::cout << "[C++ Preprocess] Streaming " << csv_path.string()
              << " (" << std::fixed << std::setprecision(3) << file_size_gb << " GB)...\n";

    // Open 24 temporary shard spill files with 1 MB buffers each
    std::array<std::ofstream, NUM_PARTITIONS> raw_files;
    std::array<std::vector<RawEventPair>, NUM_PARTITIONS> raw_bufs;
    for (int p = 0; p < NUM_PARTITIONS; ++p) {
        char buf[32];
        std::snprintf(buf, sizeof(buf), "part_%02d.raw", p);
        raw_files[p].open(out_parts_dir / buf, std::ios::binary);
        raw_bufs[p].reserve(65536);
    }

    auto flush_buf = [&](int p) {
        if (!raw_bufs[p].empty()) {
            raw_files[p].write(
                reinterpret_cast<const char*>(raw_bufs[p].data()),
                static_cast<std::streamsize>(raw_bufs[p].size() * sizeof(RawEventPair))
            );
            raw_bufs[p].clear();
        }
    };

    // 9-column profiling structures
    int64_t total_rows = 0;
    int64_t non_null[9] = {0};
    int64_t ev_views = 0, ev_carts = 0, ev_purchases = 0;
    double val_views = 0.0, val_carts = 0.0, val_purchases = 0.0;
    double price_min = 1e18, price_max = 0.0, price_sum = 0.0;
    int64_t price_pos_cnt = 0;
    int64_t price_buckets[6] = {0}; // $0, 0-50, 50-150, 150-500, 500-1000, 1000+

    std::map<std::string, DayStat> daily;
    std::array<DayStat, 24> hourly{};
    std::unordered_map<std::string, AggStat> brand_stats;
    std::unordered_map<std::string, AggStat> cat_stats;
    std::unordered_map<int32_t, ProductMeta> prod_catalog;
    prod_catalog.reserve(200000);
    std::unordered_set<std::string> uniq_cat_ids;
    std::unordered_set<int64_t> uniq_users;
    uniq_users.reserve(3500000);

    std::string date_min = "9999-99-99", date_max = "0000-00-00";
    std::vector<SampleEvent> sample_views, sample_carts, sample_purchases;
    sample_views.reserve(100);
    sample_carts.reserve(100);
    sample_purchases.reserve(100);

    // Fast 4 MB buffered file reading via std::FILE
    std::FILE* fp = std::fopen(csv_path.string().c_str(), "rb");
    if (!fp) {
        std::cerr << "ERROR: Failed to fopen CSV.\n";
        return 1;
    }
    std::vector<char> io_buf(4 * 1024 * 1024);
    std::setvbuf(fp, io_buf.data(), _IOFBF, io_buf.size());

    char line[2048];
    // Skip header
    if (!std::fgets(line, sizeof(line), fp)) {
        std::fclose(fp);
        return 1;
    }

    char* f[9];
    while (std::fgets(line, sizeof(line), fp)) {
        if (split_csv_9(line, f) < 9) continue;
        ++total_rows;

        for (int c = 0; c < 9; ++c) {
            if (f[c][0] != '\0') ++non_null[c];
        }

        const char* ev_time = f[0];
        const char* ev_type = f[1];
        int32_t prod_id = static_cast<int32_t>(std::strtol(f[2], nullptr, 10));
        const char* cat_id = f[3];
        const char* cat_code = f[4];
        const char* brand = f[5];
        double price = std::strtod(f[6], nullptr);
        int64_t user_id = std::strtoll(f[7], nullptr, 10);
        const char* sess = f[8];
        size_t sess_len = std::strlen(sess);

        bool is_view = (ev_type[0] == 'v');
        bool is_cart = (ev_type[0] == 'c');
        bool is_purchase = (ev_type[0] == 'p');

        if (is_view) { ++ev_views; val_views += price; }
        else if (is_cart) { ++ev_carts; val_carts += price; }
        else if (is_purchase) { ++ev_purchases; val_purchases += price; }

        // Date & hour from "2019-10-01 00:00:00 UTC"
        if (std::strlen(ev_time) >= 13) {
            std::string day(ev_time, 10);
            if (day < date_min) date_min = day;
            if (day > date_max) date_max = day;
            auto& ds = daily[day];
            int hr = (ev_time[11] - '0') * 10 + (ev_time[12] - '0');
            if (hr < 0 || hr > 23) hr = 0;
            auto& hs = hourly[hr];
            if (is_view) { ++ds.views; ++hs.views; }
            else if (is_cart) { ++ds.carts; ++hs.carts; }
            else if (is_purchase) { ++ds.purchases; ds.revenue += price; ++hs.purchases; }
        }

        // Price stats
        if (price > 0.0) {
            if (price < price_min) price_min = price;
            if (price > price_max) price_max = price;
            price_sum += price;
            ++price_pos_cnt;
        }
        if (price <= 0.0) ++price_buckets[0];
        else if (price <= 50.0) ++price_buckets[1];
        else if (price <= 150.0) ++price_buckets[2];
        else if (price <= 500.0) ++price_buckets[3];
        else if (price <= 1000.0) ++price_buckets[4];
        else ++price_buckets[5];

        uniq_users.insert(user_id);
        if (cat_id[0] != '\0') uniq_cat_ids.insert(cat_id);

        if (brand[0] != '\0') {
            auto& bs = brand_stats[brand];
            ++bs.events;
            bs.price_sum += price;
            if (is_purchase) { ++bs.purchases; bs.revenue += price; }
        }
        if (cat_code[0] != '\0') {
            auto& cs = cat_stats[cat_code];
            ++cs.events;
            cs.price_sum += price;
            if (is_purchase) { ++cs.purchases; cs.revenue += price; }
        }

        // Product catalog (all 166k unique products)
        auto& pm = prod_catalog[prod_id];
        if (pm.product_id == 0) {
            pm.product_id = prod_id;
            pm.category_id = cat_id;
            pm.category_code = cat_code;
            pm.brand = brand;
            pm.price = price;
        }
        if (is_view) ++pm.views;
        else if (is_cart) ++pm.carts;
        else if (is_purchase) { ++pm.purchases; pm.revenue += price; }

        // Deterministic session partition
        uint64_t sh = hash_session_64(sess, sess_len);
        int pid = static_cast<int>(sh % static_cast<uint64_t>(NUM_PARTITIONS));

        // Spill target event type into shard buffer
        if (sess_len > 0 && ((target_event == "view" && is_view) || (target_event == "cart_purchase" && (is_cart || is_purchase)))) {
            raw_bufs[pid].push_back({sh, prod_id});
            if (raw_bufs[pid].size() >= 65536) flush_buf(pid);
        }

        // Collect 100 diverse samples per event_type (spread across the file)
        if (brand[0] != '\0' && cat_code[0] != '\0' && sess_len > 0) {
            if (is_purchase && sample_purchases.size() < 100 && (total_rows % 7000 == 0)) {
                sample_purchases.push_back({ev_time, ev_type, prod_id, cat_id, cat_code, brand, price, user_id, sess, pid});
            } else if (is_cart && sample_carts.size() < 100 && (total_rows % 8500 == 0)) {
                sample_carts.push_back({ev_time, ev_type, prod_id, cat_id, cat_code, brand, price, user_id, sess, pid});
            } else if (is_view && sample_views.size() < 100 && (total_rows % 400000 == 0)) {
                sample_views.push_back({ev_time, ev_type, prod_id, cat_id, cat_code, brand, price, user_id, sess, pid});
            }
        }

        if (total_rows % 10000000 == 0) {
            std::cout << "  streamed " << total_rows << " rows in " << std::fixed << std::setprecision(1)
                      << total_timer.elapsed() << "s...\n" << std::flush;
        }
    }
    std::fclose(fp);
    for (int p = 0; p < NUM_PARTITIONS; ++p) {
        flush_buf(p);
        raw_files[p].close();
    }
    std::cout << "[C++ Preprocess] Pass 1 complete (" << total_rows << " rows in "
              << std::fixed << std::setprecision(2) << total_timer.elapsed() << "s). Building 24 binary shards...\n";

    // Pass 2: Sort each shard by (sess_hash, product_id), deduplicate per session, write part_XX.bin
    std::ofstream stats_csv(results_dir / "preprocessing_stats.csv");
    stats_csv << "partition_id,num_baskets,baskets_ge2,pct_ge2,total_items,mean_size,median_size,p90_size,p99_size,max_size,total_pair_work,size_bytes\n";

    int64_t grand_baskets = 0, grand_ge2 = 0, grand_items = 0, grand_pair_work = 0;

    for (int p = 0; p < NUM_PARTITIONS; ++p) {
        char raw_name[32], bin_name[32];
        std::snprintf(raw_name, sizeof(raw_name), "part_%02d.raw", p);
        std::snprintf(bin_name, sizeof(bin_name), "part_%02d.bin", p);
        fs::path raw_p = out_parts_dir / raw_name;
        fs::path bin_p = out_parts_dir / bin_name;

        size_t sz = fs::file_size(raw_p);
        size_t n_rec = sz / sizeof(RawEventPair);
        std::vector<RawEventPair> recs(n_rec);
        {
            std::ifstream in(raw_p, std::ios::binary);
            if (n_rec > 0) in.read(reinterpret_cast<char*>(recs.data()), static_cast<std::streamsize>(sz));
        }
        fs::remove(raw_p);

        std::sort(recs.begin(), recs.end(), [](const RawEventPair& a, const RawEventPair& b) {
            return a.sess_hash != b.sess_hash ? a.sess_hash < b.sess_hash : a.product_id < b.product_id;
        });

        std::vector<int32_t> items;
        std::vector<int64_t> offsets;
        std::vector<int32_t> sizes;
        items.reserve(n_rec);
        offsets.push_back(0);

        int64_t ge2 = 0, pair_work = 0;
        size_t idx = 0;
        while (idx < n_rec) {
            uint64_t cur_s = recs[idx].sess_hash;
            int32_t prev_prod = -1;
            int32_t k = 0;
            while (idx < n_rec && recs[idx].sess_hash == cur_s) {
                int32_t pr = recs[idx].product_id;
                if (k == 0 || pr != prev_prod) {
                    items.push_back(pr);
                    prev_prod = pr;
                    ++k;
                }
                ++idx;
            }
            offsets.push_back(static_cast<int64_t>(items.size()));
            sizes.push_back(k);
            if (k >= 2) {
                ++ge2;
                pair_work += static_cast<int64_t>(k) * (k - 1) / 2;
            }
        }

        save_partition(bin_p, items, offsets);
        int64_t bin_bytes = static_cast<int64_t>(fs::file_size(bin_p));
        int64_t nb = static_cast<int64_t>(sizes.size());

        std::sort(sizes.begin(), sizes.end());
        double mean_sz = nb > 0 ? static_cast<double>(items.size()) / nb : 0.0;
        int32_t med_sz = nb > 0 ? sizes[nb / 2] : 0;
        int32_t p90_sz = nb > 0 ? sizes[static_cast<size_t>(0.90 * (nb - 1))] : 0;
        int32_t p99_sz = nb > 0 ? sizes[static_cast<size_t>(0.99 * (nb - 1))] : 0;
        int32_t max_sz = nb > 0 ? sizes.back() : 0;
        double pct_ge2 = nb > 0 ? (100.0 * ge2 / nb) : 0.0;

        stats_csv << p << "," << nb << "," << ge2 << "," << std::fixed << std::setprecision(2) << pct_ge2
                  << "," << items.size() << "," << std::setprecision(4) << mean_sz << ","
                  << med_sz << "," << p90_sz << "," << p99_sz << "," << max_sz << ","
                  << pair_work << "," << bin_bytes << "\n";

        grand_baskets += nb;
        grand_ge2 += ge2;
        grand_items += static_cast<int64_t>(items.size());
        grand_pair_work += pair_work;
    }
    stats_csv.close();

    // Write product_categories.csv (product_id,category_code) for category-level rules
    {
        std::ofstream cf(out_parts_dir / "product_categories.csv");
        cf << "product_id,category_code\n";
        for (const auto& kv : prod_catalog) {
            if (!kv.second.category_code.empty()) {
                cf << kv.first << "," << kv.second.category_code << "\n";
            }
        }
    }

    // Write product_catalog.json (all products with views >= 200 or purchases >= 10 -> covers 100% of frequent items)
    {
        std::ofstream jf(results_dir / "product_catalog.json");
        jf << "{";
        bool first = true;
        for (const auto& kv : prod_catalog) {
            const auto& pm = kv.second;
            if (pm.views < 200 && pm.purchases < 10) continue;
            if (!first) jf << ",";
            first = false;
            jf << "\"" << pm.product_id << "\":{"
               << "\"product_id\":" << pm.product_id
               << ",\"category_id\":\"" << json_escape(pm.category_id) << "\""
               << ",\"category_code\":\"" << json_escape(pm.category_code) << "\""
               << ",\"brand\":\"" << json_escape(pm.brand) << "\""
               << ",\"price\":" << std::fixed << std::setprecision(2) << pm.price
               << ",\"views\":" << pm.views
               << ",\"carts\":" << pm.carts
               << ",\"purchases\":" << pm.purchases
               << ",\"revenue\":" << pm.revenue << "}";
        }
        jf << "}\n";
    }

    // Write sample_events.json (300 real rows with all 9 columns + exact C++ FNV-1a partition_id)
    {
        std::vector<SampleEvent> all_s;
        all_s.insert(all_s.end(), sample_purchases.begin(), sample_purchases.end());
        all_s.insert(all_s.end(), sample_carts.begin(), sample_carts.end());
        all_s.insert(all_s.end(), sample_views.begin(), sample_views.end());
        std::ofstream sf(results_dir / "sample_events.json");
        sf << "[\n";
        for (size_t i = 0; i < all_s.size(); ++i) {
            const auto& e = all_s[i];
            sf << "  {\"event_time\":\"" << json_escape(e.event_time) << "\""
               << ",\"event_type\":\"" << json_escape(e.event_type) << "\""
               << ",\"product_id\":" << e.product_id
               << ",\"category_id\":\"" << json_escape(e.category_id) << "\""
               << ",\"category_code\":\"" << json_escape(e.category_code) << "\""
               << ",\"brand\":\"" << json_escape(e.brand) << "\""
               << ",\"price\":" << std::fixed << std::setprecision(2) << e.price
               << ",\"user_id\":" << e.user_id
               << ",\"user_session\":\"" << json_escape(e.user_session) << "\""
               << ",\"partition_id\":" << e.partition_id << "}"
               << (i + 1 < all_s.size() ? ",\n" : "\n");
        }
        sf << "]\n";
    }

    // Build top brands, top categories, top products
    std::vector<std::pair<std::string, AggStat>> top_b(brand_stats.begin(), brand_stats.end());
    std::sort(top_b.begin(), top_b.end(), [](const auto& a, const auto& b) { return a.second.events > b.second.events; });
    if (top_b.size() > 20) top_b.resize(20);

    std::vector<std::pair<std::string, AggStat>> top_c(cat_stats.begin(), cat_stats.end());
    std::sort(top_c.begin(), top_c.end(), [](const auto& a, const auto& b) { return a.second.events > b.second.events; });
    if (top_c.size() > 20) top_c.resize(20);

    std::vector<ProductMeta> top_p;
    top_p.reserve(prod_catalog.size());
    for (const auto& kv : prod_catalog) top_p.push_back(kv.second);
    std::sort(top_p.begin(), top_p.end(), [](const auto& a, const auto& b) {
        return a.purchases != b.purchases ? a.purchases > b.purchases : a.views > b.views;
    });
    if (top_p.size() > 30) top_p.resize(30);

    double elapsed_s = total_timer.elapsed();
    double avg_price = price_pos_cnt > 0 ? price_sum / price_pos_cnt : 0.0;

    // Write dataset_rich_profile.json
    {
        std::ofstream pf(results_dir / "dataset_rich_profile.json");
        pf << std::fixed << std::setprecision(2);
        pf << "{\n"
           << "  \"dataset_name\": \"REES46 eCommerce Behavior Data (2019-Oct.csv)\",\n"
           << "  \"file_size_gb\": " << std::setprecision(3) << file_size_gb << ",\n"
           << "  \"total_rows\": " << total_rows << ",\n"
           << "  \"date_min\": \"" << date_min << "\",\n"
           << "  \"date_max\": \"" << date_max << "\",\n"
           << "  \"profile_time_s\": " << std::setprecision(2) << elapsed_s << ",\n"
           << "  \"unique_counts\": {\"products\": " << prod_catalog.size()
           << ", \"category_ids\": " << uniq_cat_ids.size()
           << ", \"category_codes\": " << cat_stats.size()
           << ", \"brands\": " << brand_stats.size()
           << ", \"users\": " << uniq_users.size()
           << ", \"sessions\": " << grand_baskets << "},\n"
           << "  \"event_funnel\": {\n"
           << "    \"view\": {\"count\": " << ev_views << ", \"value_usd\": " << val_views << "},\n"
           << "    \"cart\": {\"count\": " << ev_carts << ", \"value_usd\": " << val_carts << "},\n"
           << "    \"purchase\": {\"count\": " << ev_purchases << ", \"value_usd\": " << val_purchases << "}\n"
           << "  },\n"
           << "  \"price_stats\": {\n"
           << "    \"min\": " << (price_min < 1e17 ? price_min : 0.0) << ", \"avg\": " << avg_price
           << ", \"max\": " << price_max << ", \"total_purchase_revenue\": " << val_purchases << ",\n"
           << "    \"buckets\": {\"$0\": " << price_buckets[0] << ", \"$0.01 - $50\": " << price_buckets[1]
           << ", \"$50 - $150\": " << price_buckets[2] << ", \"$150 - $500\": " << price_buckets[3]
           << ", \"$500 - $1,000\": " << price_buckets[4] << ", \"$1,000+\": " << price_buckets[5] << "}\n"
           << "  },\n";

        const char* col_names[9] = {"event_time","event_type","product_id","category_id","category_code","brand","price","user_id","user_session"};
        const char* col_types[9] = {"UTC Timestamp","Categorical (3)","int32","int64","Hierarchical String","String","float64 (USD)","int64","UUID String"};
        const char* col_roles[9] = {
            "Daily and hourly traffic profiling",
            "Funnel counts and basket event filter",
            "Primary item key for Apriori and SON",
            "Numeric taxonomy key for unlabelled items",
            "Category-level association rules",
            "Brand analytics and rule labelling",
            "Revenue, price tiers, and item labels",
            "Unique shopper reach analysis",
            "Basket grouping and fnv1a_64 % 24 sharding"
        };
        pf << "  \"columns\": [\n";
        for (int c = 0; c < 9; ++c) {
            double pct = total_rows > 0 ? (100.0 * non_null[c] / total_rows) : 0.0;
            pf << "    {\"column\":\"" << col_names[c] << "\",\"dtype\":\"" << col_types[c]
               << "\",\"non_null\":" << non_null[c] << ",\"pct_present\":" << pct
               << ",\"role\":\"" << col_roles[c] << "\",\"how_used\":\"" << col_roles[c] << "\"}"
               << (c < 8 ? ",\n" : "\n");
        }
        pf << "  ],\n";

        pf << "  \"daily_events\": [\n";
        size_t di = 0;
        for (const auto& kv : daily) {
            pf << "    {\"date\":\"" << kv.first << "\",\"views\":" << kv.second.views
               << ",\"carts\":" << kv.second.carts << ",\"purchases\":" << kv.second.purchases
               << ",\"revenue\":" << kv.second.revenue << "}" << (++di < daily.size() ? ",\n" : "\n");
        }
        pf << "  ],\n  \"hourly_events\": [\n";
        for (int h = 0; h < 24; ++h) {
            pf << "    {\"hour\":" << h << ",\"views\":" << hourly[h].views
               << ",\"carts\":" << hourly[h].carts << ",\"purchases\":" << hourly[h].purchases << "}"
               << (h < 23 ? ",\n" : "\n");
        }
        pf << "  ],\n  \"top_brands\": [\n";
        for (size_t i = 0; i < top_b.size(); ++i) {
            const auto& b = top_b[i];
            pf << "    {\"brand\":\"" << json_escape(b.first) << "\",\"events\":" << b.second.events
               << ",\"purchases\":" << b.second.purchases << ",\"revenue\":" << b.second.revenue
               << ",\"avg_price\":" << (b.second.price_sum / std::max<int64_t>(b.second.events, 1)) << "}"
               << (i + 1 < top_b.size() ? ",\n" : "\n");
        }
        pf << "  ],\n  \"top_categories\": [\n";
        for (size_t i = 0; i < top_c.size(); ++i) {
            const auto& c = top_c[i];
            pf << "    {\"category_code\":\"" << json_escape(c.first) << "\",\"events\":" << c.second.events
               << ",\"purchases\":" << c.second.purchases << ",\"revenue\":" << c.second.revenue
               << ",\"avg_price\":" << (c.second.price_sum / std::max<int64_t>(c.second.events, 1)) << "}"
               << (i + 1 < top_c.size() ? ",\n" : "\n");
        }
        pf << "  ],\n  \"top_products\": [\n";
        for (size_t i = 0; i < top_p.size(); ++i) {
            const auto& pm = top_p[i];
            pf << "    {\"product_id\":" << pm.product_id << ",\"category_id\":\"" << json_escape(pm.category_id)
               << "\",\"category_code\":\"" << json_escape(pm.category_code) << "\",\"brand\":\"" << json_escape(pm.brand)
               << "\",\"price\":" << pm.price << ",\"views\":" << pm.views << ",\"carts\":" << pm.carts
               << ",\"purchases\":" << pm.purchases << ",\"revenue\":" << pm.revenue << "}"
               << (i + 1 < top_p.size() ? ",\n" : "\n");
        }
        pf << "  ]\n}\n";
    }

    std::cout << "[C++ Preprocess] DONE in " << std::fixed << std::setprecision(2) << elapsed_s << " s!\n"
              << "  Baskets: " << grand_baskets << " (" << grand_ge2 << " with >=2 items, "
              << (100.0 * grand_ge2 / std::max<int64_t>(grand_baskets, 1)) << "%)\n"
              << "  Distinct basket items: " << grand_items << " | Total pair ops: " << grand_pair_work << "\n"
              << "  Products: " << prod_catalog.size() << " | Brands: " << brand_stats.size()
              << " | Users: " << uniq_users.size() << " | Revenue: $" << val_purchases << "\n";
    return 0;
}
