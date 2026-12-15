#pragma once

#include <algorithm>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <iomanip>
#include <iostream>
#include <map>
#include <sstream>
#include <stdexcept>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

namespace cobuy {

namespace fs = std::filesystem;

constexpr uint32_t SHARD_MAGIC = 0x434F4259u; // "COBY"
constexpr int NUM_PARTITIONS = 24;
constexpr double DEFAULT_SUPPORT_RATIO = 0.0001;

// Deterministic 64-bit FNV-1a hash (matches C# HashSession64 bit-for-bit)
inline uint64_t hash_session_64(const char* data, size_t len) {
    uint64_t h = 14695981039346656037ULL;
    for (size_t i = 0; i < len; ++i) {
        h ^= static_cast<uint8_t>(data[i]);
        h *= 1099511628211ULL;
    }
    return h;
}

inline int partition_for_session(const std::string& session, int num_parts = NUM_PARTITIONS) {
    return static_cast<int>(hash_session_64(session.data(), session.size()) % static_cast<uint64_t>(num_parts));
}

struct Timer {
    std::chrono::steady_clock::time_point t0 = std::chrono::steady_clock::now();
    double elapsed() const {
        auto now = std::chrono::steady_clock::now();
        return std::chrono::duration<double>(now - t0).count();
    }
    void reset() { t0 = std::chrono::steady_clock::now(); }
};

struct PartitionData {
    std::vector<int32_t> items;
    std::vector<int64_t> offsets; // length = num_baskets + 1

    int64_t num_baskets() const {
        return offsets.size() > 1 ? static_cast<int64_t>(offsets.size() - 1) : 0;
    }
};

inline void save_partition(const fs::path& path, const std::vector<int32_t>& items, const std::vector<int64_t>& offsets) {
    fs::create_directories(path.parent_path());
    std::ofstream out(path, std::ios::binary);
    if (!out) throw std::runtime_error("Cannot open for write: " + path.string());
    uint32_t magic = SHARD_MAGIC;
    int64_t nb = offsets.size() > 1 ? static_cast<int64_t>(offsets.size() - 1) : 0;
    int64_t ni = static_cast<int64_t>(items.size());
    out.write(reinterpret_cast<const char*>(&magic), sizeof(magic));
    out.write(reinterpret_cast<const char*>(&nb), sizeof(nb));
    out.write(reinterpret_cast<const char*>(&ni), sizeof(ni));
    if (!offsets.empty()) {
        out.write(reinterpret_cast<const char*>(offsets.data()), static_cast<std::streamsize>(offsets.size() * sizeof(int64_t)));
    }
    if (!items.empty()) {
        out.write(reinterpret_cast<const char*>(items.data()), static_cast<std::streamsize>(items.size() * sizeof(int32_t)));
    }
}

inline PartitionData load_partition(const fs::path& path, int basket_cap = 0) {
    std::ifstream in(path, std::ios::binary);
    if (!in) throw std::runtime_error("Cannot open partition: " + path.string());
    uint32_t magic = 0;
    int64_t nb = 0, ni = 0;
    in.read(reinterpret_cast<char*>(&magic), sizeof(magic));
    in.read(reinterpret_cast<char*>(&nb), sizeof(nb));
    in.read(reinterpret_cast<char*>(&ni), sizeof(ni));
    if (magic != SHARD_MAGIC) throw std::runtime_error("Invalid shard magic in " + path.string());

    PartitionData pd;
    pd.offsets.resize(static_cast<size_t>(nb + 1));
    pd.items.resize(static_cast<size_t>(ni));
    if (nb >= 0) {
        in.read(reinterpret_cast<char*>(pd.offsets.data()), static_cast<std::streamsize>((nb + 1) * sizeof(int64_t)));
    }
    if (ni > 0) {
        in.read(reinterpret_cast<char*>(pd.items.data()), static_cast<std::streamsize>(ni * sizeof(int32_t)));
    }

    if (basket_cap > 0 && nb > 0) {
        PartitionData capped;
        capped.offsets.reserve(static_cast<size_t>(nb + 1));
        capped.items.reserve(static_cast<size_t>(ni));
        capped.offsets.push_back(0);
        for (int64_t b = 0; b < nb; ++b) {
            int64_t s = pd.offsets[b];
            int64_t e = pd.offsets[b + 1];
            int64_t take = std::min<int64_t>(e - s, basket_cap);
            for (int64_t p = 0; p < take; ++p) capped.items.push_back(pd.items[s + p]);
            capped.offsets.push_back(static_cast<int64_t>(capped.items.size()));
        }
        return capped;
    }
    return pd;
}

inline std::vector<fs::path> list_partition_paths(const fs::path& dir, int max_parts = 0) {
    std::vector<fs::path> paths;
    for (int i = 0; i < NUM_PARTITIONS; ++i) {
        char buf[32];
        std::snprintf(buf, sizeof(buf), "part_%02d.bin", i);
        fs::path p = dir / buf;
        if (fs::exists(p)) paths.push_back(p);
    }
    if (max_parts > 0 && static_cast<int>(paths.size()) > max_parts) {
        paths.resize(static_cast<size_t>(max_parts));
    }
    return paths;
}

inline PartitionData concat_partitions(const std::vector<PartitionData>& parts) {
    PartitionData all;
    int64_t total_b = 0, total_i = 0;
    for (const auto& p : parts) {
        total_b += p.num_baskets();
        total_i += static_cast<int64_t>(p.items.size());
    }
    all.offsets.reserve(static_cast<size_t>(total_b + 1));
    all.items.reserve(static_cast<size_t>(total_i));
    all.offsets.push_back(0);
    int64_t running = 0;
    for (const auto& p : parts) {
        if (p.num_baskets() == 0) continue;
        all.items.insert(all.items.end(), p.items.begin(), p.items.end());
        for (size_t k = 1; k < p.offsets.size(); ++k) {
            all.offsets.push_back(p.offsets[k] + running);
        }
        running += static_cast<int64_t>(p.items.size());
    }
    return all;
}

// ---------------------------------------------------------------------------
// Shared hot-path helpers. The sequential baseline and the OpenMP kernel call
// exactly the same functions, so the 1-thread OpenMP run and the baseline do the
// same work per basket and the measured speedup comes only from parallelism.
// ---------------------------------------------------------------------------

inline int32_t bsearch_freq(const int32_t* arr, int32_t n, int32_t target) {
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

// Writes the sorted dense indices of the frequent items of one basket into buf.
// Returns k (number of frequent items in the basket).
inline int gather_frequent(const int32_t* items, int64_t s, int64_t e,
                           const int32_t* freq_ids, int32_t m, std::vector<int32_t>& buf) {
    if (static_cast<int64_t>(buf.size()) < e - s) buf.resize(static_cast<size_t>(e - s));
    int k = 0;
    for (int64_t pos = s; pos < e; ++pos) {
        int32_t idx = bsearch_freq(freq_ids, m, items[pos]);
        if (idx >= 0) buf[k++] = idx;
    }
    if (k > 1) std::sort(buf.begin(), buf.begin() + k);
    return k;
}

// Adds +1 to every (i < j) pair of the k frequent indices in the flat
// upper-triangular table of size m(m-1)/2.
inline void add_basket_pairs(const int32_t* __restrict f, int k, int64_t m, int32_t* __restrict tri) {
    for (int a = 0; a < k - 1; ++a) {
        const int64_t ia = f[a];
        int32_t* __restrict row = tri + (ia * (2 * m - ia - 1) / 2 - (ia + 1));
        for (int c = a + 1; c < k; ++c) row[f[c]] += 1;
    }
}

// Open-addressing (linear probing) counter for product ids >= 0.
// Much faster than std::unordered_map for 27.8M increments over ~167k keys,
// and used identically by the baseline (one table) and the OpenMP kernel
// (one private table per thread, merged at the end).
struct OpenHashCounter {
    int log2 = 19;
    uint32_t mask = 0;
    std::vector<int32_t> keys;
    std::vector<int32_t> counts;
    int64_t used = 0;

    explicit OpenHashCounter(int log2_cap = 19) { reset(log2_cap); }

    void reset(int log2_cap) {
        log2 = log2_cap;
        mask = (1u << log2) - 1u;
        keys.assign(static_cast<size_t>(1u) << log2, -1);
        counts.assign(static_cast<size_t>(1u) << log2, 0);
        used = 0;
    }

    inline uint32_t slot_of(int32_t key) const {
        return (static_cast<uint32_t>(key) * 2654435761u) >> (32 - log2);
    }

    void grow() {
        std::vector<int32_t> ok = std::move(keys);
        std::vector<int32_t> oc = std::move(counts);
        reset(log2 + 1);
        for (size_t i = 0; i < ok.size(); ++i) {
            if (ok[i] >= 0) add(ok[i], oc[i]);
        }
    }

    inline void add(int32_t key, int32_t c = 1) {
        uint32_t s = slot_of(key);
        while (true) {
            int32_t k = keys[s];
            if (k == key) { counts[s] += c; return; }
            if (k < 0) {
                keys[s] = key;
                counts[s] = c;
                if (++used * 10 > static_cast<int64_t>(mask + 1u) * 7) grow();
                return;
            }
            s = (s + 1u) & mask;
        }
    }
};

// Strict command-line parsing: every runner rejects unknown flags instead of
// silently ignoring them (a mistyped flag must never change results quietly).
[[noreturn]] inline void die_unknown_flag(const std::string& flag, const char* usage) {
    std::cerr << "ERROR: unknown or incomplete option '" << flag << "'\n" << usage << "\n";
    std::exit(2);
}

struct PairKey {
    int32_t a;
    int32_t b;
    bool operator==(const PairKey& o) const { return a == o.a && b == o.b; }
    bool operator<(const PairKey& o) const { return a < o.a || (a == o.a && b < o.b); }
};

struct Rule {
    int32_t ant;
    int32_t cons;
    int32_t support;
    double confidence;
    double lift;
};

inline std::vector<Rule> build_rules(
    const std::unordered_map<int32_t, int32_t>& freq_items,
    const std::vector<std::pair<PairKey, int32_t>>& freq_pairs,
    int64_t total_baskets
) {
    std::vector<Rule> rules;
    rules.reserve(freq_pairs.size() * 2);
    const double N = static_cast<double>(total_baskets);
    for (const auto& kv : freq_pairs) {
        int32_t a = kv.first.a;
        int32_t b = kv.first.b;
        int32_t sup = kv.second;
        auto it_a = freq_items.find(a);
        auto it_b = freq_items.find(b);
        if (it_a == freq_items.end() || it_b == freq_items.end()) continue;
        double ca = static_cast<double>(it_a->second);
        double cb = static_cast<double>(it_b->second);
        double s = static_cast<double>(sup);
        rules.push_back({a, b, sup, s / ca, (s * N) / (ca * cb)});
        rules.push_back({b, a, sup, s / cb, (s * N) / (ca * cb)});
    }
    std::sort(rules.begin(), rules.end(), [](const Rule& x, const Rule& y) {
        if (x.support != y.support) return x.support > y.support;
        if (x.ant != y.ant) return x.ant < y.ant;
        return x.cons < y.cons;
    });
    return rules;
}

inline void write_outputs(
    const fs::path& out_dir,
    const std::unordered_map<int32_t, int32_t>& freq_items,
    const std::vector<std::pair<PairKey, int32_t>>& freq_pairs,
    const std::vector<Rule>& rules
) {
    fs::create_directories(out_dir);

    // frequent_items.csv (count desc, product_id asc)
    std::vector<std::pair<int32_t, int32_t>> items_vec(freq_items.begin(), freq_items.end());
    std::sort(items_vec.begin(), items_vec.end(), [](const auto& x, const auto& y) {
        return x.second != y.second ? x.second > y.second : x.first < y.first;
    });
    {
        std::ofstream f(out_dir / "frequent_items.csv");
        f << "product_id,count\n";
        for (const auto& kv : items_vec) f << kv.first << "," << kv.second << "\n";
    }

    // frequent_pairs.csv (count desc, item_a asc, item_b asc)
    auto pairs_sorted = freq_pairs;
    std::sort(pairs_sorted.begin(), pairs_sorted.end(), [](const auto& x, const auto& y) {
        if (x.second != y.second) return x.second > y.second;
        return x.first < y.first;
    });
    {
        std::ofstream f(out_dir / "frequent_pairs.csv");
        f << "item_a,item_b,count\n";
        for (const auto& kv : pairs_sorted) f << kv.first.a << "," << kv.first.b << "," << kv.second << "\n";
    }

    // rules.csv
    {
        std::ofstream f(out_dir / "rules.csv");
        f << "antecedent,consequent,support,confidence,lift\n";
        f << std::setprecision(15);
        for (const auto& r : rules) {
            f << r.ant << "," << r.cons << "," << r.support << "," << r.confidence << "," << r.lift << "\n";
        }
    }
}

inline std::pair<bool, std::string> compare_output_dirs(const fs::path& ref_dir, const fs::path& cand_dir, double tol = 1e-12) {
    auto read_all_lines = [](const fs::path& p) {
        std::ifstream f(p);
        if (!f) throw std::runtime_error("Missing file: " + p.string());
        std::vector<std::string> lines;
        std::string line;
        while (std::getline(f, line)) {
            if (!line.empty() && line.back() == '\r') line.pop_back();
            lines.push_back(line);
        }
        return lines;
    };

    try {
        for (const char* exact_name : {"frequent_items.csv", "frequent_pairs.csv"}) {
            auto a = read_all_lines(ref_dir / exact_name);
            auto b = read_all_lines(cand_dir / exact_name);
            if (a != b) {
                return {false, std::string("Exact mismatch in ") + exact_name + " (rows: " + std::to_string(a.size()) + " vs " + std::to_string(b.size()) + ")"};
            }
        }
        auto ra = read_all_lines(ref_dir / "rules.csv");
        auto rb = read_all_lines(cand_dir / "rules.csv");
        if (ra.size() != rb.size()) {
            return {false, "rules.csv row count mismatch: " + std::to_string(ra.size()) + " vs " + std::to_string(rb.size())};
        }
        double max_diff = 0.0;
        for (size_t i = 1; i < ra.size(); ++i) {
            int a1 = 0, a2 = 0, s1 = 0, b1 = 0, b2 = 0, s2 = 0;
            double c1 = 0, l1 = 0, c2 = 0, l2 = 0;
            std::sscanf(ra[i].c_str(), "%d,%d,%d,%lf,%lf", &a1, &a2, &s1, &c1, &l1);
            std::sscanf(rb[i].c_str(), "%d,%d,%d,%lf,%lf", &b1, &b2, &s2, &c2, &l2);
            if (a1 != b1 || a2 != b2 || s1 != s2) {
                return {false, "Rule key/support mismatch at row " + std::to_string(i)};
            }
            max_diff = std::max(max_diff, std::fabs(c1 - c2));
            max_diff = std::max(max_diff, std::fabs(l1 - l2));
            if (max_diff > tol) {
                return {false, "Float diff exceeded tolerance: " + std::to_string(max_diff)};
            }
        }
        std::ostringstream oss;
        oss << "EXACT MATCH (items, pairs, and " << (ra.size() > 0 ? ra.size() - 1 : 0)
            << " rules; max float diff = " << std::scientific << std::setprecision(2) << max_diff << ")";
        return {true, oss.str()};
    } catch (const std::exception& ex) {
        return {false, ex.what()};
    }
}

inline double median_of(std::vector<double> vals) {
    if (vals.empty()) return 0.0;
    std::sort(vals.begin(), vals.end());
    size_t n = vals.size();
    return (n % 2 == 1) ? vals[n / 2] : 0.5 * (vals[n / 2 - 1] + vals[n / 2]);
}

inline std::string json_escape(const std::string& s) {
    std::string out;
    out.reserve(s.size() + 4);
    for (char c : s) {
        if (c == '\\') out += "\\\\";
        else if (c == '"') out += "\\\"";
        else if (c == '\n') out += "\\n";
        else if (c == '\r') out += "\\r";
        else out += c;
    }
    return out;
}

} // namespace cobuy
