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

#include <cstdio>
#include <string>

inline std::string detect_ac_power() {
#ifdef _WIN32
    SYSTEM_POWER_STATUS sps;
    if (GetSystemPowerStatus(&sps)) {
        if (sps.ACLineStatus == 1) return "AC";
        if (sps.ACLineStatus == 0) return "Battery";
    }
    return "Unknown";
#else
    return "Unknown";
#endif
}

inline std::string detect_power_plan() {
#ifdef _WIN32
    // Check Windows 11 Modern Standby AC Power Mode overlay first (Settings -> Power mode -> Best performance)
    HKEY hKey = nullptr;
    if (RegOpenKeyExA(HKEY_LOCAL_MACHINE,
            "SYSTEM\\CurrentControlSet\\Control\\Power\\User\\PowerSchemes",
            0, KEY_READ, &hKey) == ERROR_SUCCESS) {
        char val[128] = {0};
        DWORD sz = sizeof(val);
        DWORD type = 0;
        if (RegQueryValueExA(hKey, "ActiveOverlayAcPowerScheme", nullptr, &type,
                reinterpret_cast<LPBYTE>(val), &sz) == ERROR_SUCCESS && type == REG_SZ) {
            RegCloseKey(hKey);
            std::string guid(val);
            if (guid == "ded574b5-45a0-4f42-8737-46345c09c238") return "Best performance";
            if (guid == "961cc777-2547-4f9d-8174-7d86181b8a7a") return "Best power efficiency";
        } else {
            RegCloseKey(hKey);
        }
    }
    FILE* fp = _popen("powercfg /getactivescheme", "r");
    if (!fp) return "Unknown";
    char buf[256];
    std::string out;
    while (std::fgets(buf, sizeof(buf), fp)) out += buf;
    _pclose(fp);
    auto lp = out.find('(');
    auto rp = out.find(')', lp == std::string::npos ? 0 : lp);
    if (lp != std::string::npos && rp != std::string::npos && rp > lp + 1) {
        return out.substr(lp + 1, rp - lp - 1);
    }
    return "Unknown";
#else
    return "Linux_default";
#endif
}

inline void pin_current_thread_cpu(int logical_cpu) {
#ifdef _WIN32
    if (logical_cpu >= 0 && logical_cpu < 64) {
        SetThreadAffinityMask(GetCurrentThread(), static_cast<DWORD_PTR>(1ULL) << logical_cpu);
    }
#else
    (void)logical_cpu;
#endif
}

// Spreads OpenMP threads across distinct physical cores first, starting at core 1
// (logical CPU 2 on 4C/8T) so sequential & 1T runs avoid Windows core-0 interrupt jitter:
// tid 0..3 -> logical CPUs 2, 4, 6, 0; tid 4..7 -> logical CPUs 3, 5, 7, 1.
inline void pin_thread_spread(int tid, int phys_cores, int logical_threads) {
    if (logical_threads <= 0 || phys_cores <= 0) return;
    const int stride = std::max(1, logical_threads / phys_cores);
    const int core_idx = (tid + 1) % phys_cores; // start at physical core 1 (CPU 2 on 4C/8T)
    const int sibling_idx = (tid / phys_cores) % stride;
    const int target_cpu = (core_idx * stride + sibling_idx) % logical_threads;
    pin_current_thread_cpu(target_cpu);
}

} // namespace cobuy
