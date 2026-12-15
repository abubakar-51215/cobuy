#pragma once
// Runtime hardware detection (physical cores, logical threads, RAM).
// Used by the C++ runners and exported through count_pairs.dll so the C# cluster
// reports the same numbers instead of guessing "logical / 2".

#include <algorithm>
#include <cstdint>
#include <thread>

#ifdef _WIN32
#ifndef NOMINMAX
#define NOMINMAX
#endif
#ifndef _WIN32_WINNT
#define _WIN32_WINNT 0x0601
#endif
#include <windows.h>
#include <vector>
#else
#include <fstream>
#include <set>
#include <string>
#include <unistd.h>
#endif

namespace cobuy {

inline int detect_logical_threads() {
    unsigned n = std::thread::hardware_concurrency();
    return n == 0 ? 1 : static_cast<int>(n);
}

inline int detect_physical_cores() {
    const int fallback = std::max(1, detect_logical_threads() / 2);
#ifdef _WIN32
    DWORD len = 0;
    GetLogicalProcessorInformationEx(RelationProcessorCore, nullptr, &len);
    if (len == 0) return fallback;
    std::vector<char> buf(len);
    auto* base = reinterpret_cast<PSYSTEM_LOGICAL_PROCESSOR_INFORMATION_EX>(buf.data());
    if (!GetLogicalProcessorInformationEx(RelationProcessorCore, base, &len)) return fallback;
    int cores = 0;
    DWORD off = 0;
    while (off < len) {
        auto* info = reinterpret_cast<PSYSTEM_LOGICAL_PROCESSOR_INFORMATION_EX>(buf.data() + off);
        if (info->Relationship == RelationProcessorCore) ++cores;
        off += info->Size;
    }
    return cores > 0 ? cores : fallback;
#else
    std::ifstream f("/proc/cpuinfo");
    if (!f) return fallback;
    std::set<std::pair<int, int>> cores;
    int phys = 0, core = -1;
    std::string line;
    while (std::getline(f, line)) {
        auto colon = line.find(':');
        if (colon == std::string::npos) {
            if (core >= 0) cores.insert({phys, core});
            phys = 0;
            core = -1;
            continue;
        }
        std::string key = line.substr(0, colon);
        int val = std::atoi(line.substr(colon + 1).c_str());
        if (key.rfind("physical id", 0) == 0) phys = val;
        else if (key.rfind("core id", 0) == 0) core = val;
    }
    if (core >= 0) cores.insert({phys, core});
    return cores.empty() ? fallback : static_cast<int>(cores.size());
#endif
}

inline double detect_ram_gb() {
#ifdef _WIN32
    MEMORYSTATUSEX ms;
    ms.dwLength = sizeof(ms);
    if (!GlobalMemoryStatusEx(&ms)) return 0.0;
    return static_cast<double>(ms.ullTotalPhys) / (1024.0 * 1024.0 * 1024.0);
#else
    long pages = sysconf(_SC_PHYS_PAGES);
    long page = sysconf(_SC_PAGE_SIZE);
    if (pages <= 0 || page <= 0) return 0.0;
    return static_cast<double>(pages) * static_cast<double>(page) / (1024.0 * 1024.0 * 1024.0);
#endif
}

} // namespace cobuy
