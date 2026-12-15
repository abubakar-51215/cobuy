using System.Runtime.InteropServices;

namespace CoBuy.Common;

// P/Invoke bridge from C# (.NET 10) to our compiled C++17 OpenMP kernel (cpp/bin/count_pairs.dll)
public static class NativeKernel
{
    private static bool _resolverSet;
    private static readonly object _initLock = new();

    public static void EnsureInitialized()
    {
        if (_resolverSet) return;
        lock (_initLock)
        {
            if (_resolverSet) return;
            string root = PartitionReader.FindProjectRoot();
            string binDir = Path.Combine(root, "cpp", "bin");
            if (OperatingSystem.IsWindows())
            {
                // Add cpp/bin to DLL search path so libgomp-1.dll & libstdc++-6.dll resolve cleanly
                string curPath = Environment.GetEnvironmentVariable("PATH") ?? "";
                if (!curPath.Contains(binDir, StringComparison.OrdinalIgnoreCase))
                    Environment.SetEnvironmentVariable("PATH", binDir + ";" + curPath);
            }

            NativeLibrary.SetDllImportResolver(typeof(NativeKernel).Assembly, (name, asm, path) =>
            {
                if (name == "count_pairs")
                {
                    string fname = OperatingSystem.IsWindows() ? "count_pairs.dll" : "libcount_pairs.so";
                    string candidate = Path.Combine(binDir, fname);
                    if (File.Exists(candidate))
                        return NativeLibrary.Load(candidate);
                }
                return IntPtr.Zero;
            });
            _resolverSet = true;
        }
    }

    [DllImport("count_pairs", CallingConvention = CallingConvention.Cdecl)]
    private static extern int cobuy_physical_cores();

    [DllImport("count_pairs", CallingConvention = CallingConvention.Cdecl)]
    private static extern int cobuy_logical_threads();

    [DllImport("count_pairs", CallingConvention = CallingConvention.Cdecl)]
    private static extern double cobuy_ram_gb();

    public static int GetPhysicalCores()
    {
        EnsureInitialized();
        try { return Math.Max(1, cobuy_physical_cores()); }
        catch { return Math.Max(1, Environment.ProcessorCount / 2); }
    }

    public static int GetLogicalThreads()
    {
        EnsureInitialized();
        try { return Math.Max(1, cobuy_logical_threads()); }
        catch { return Environment.ProcessorCount; }
    }

    [DllImport("count_pairs", CallingConvention = CallingConvention.Cdecl)]
    private static extern int cobuy_ac_power();

    public static string GetPowerSource()
    {
        EnsureInitialized();
        try
        {
            int v = cobuy_ac_power();
            return v == 1 ? "AC" : v == 0 ? "Battery" : "Unknown";
        }
        catch { return "Unknown"; }
    }

    public static string GetPowerPlan()
    {
        if (!OperatingSystem.IsWindows()) return "Linux_default";
        try
        {
            // Check Windows 11 Modern Standby AC Power Mode overlay first
            var psiReg = new System.Diagnostics.ProcessStartInfo("reg",
                @"query HKLM\SYSTEM\CurrentControlSet\Control\Power\User\PowerSchemes /v ActiveOverlayAcPowerScheme")
            {
                RedirectStandardOutput = true, UseShellExecute = false, CreateNoWindow = true
            };
            using var pr = System.Diagnostics.Process.Start(psiReg);
            string regOut = pr?.StandardOutput.ReadToEnd() ?? "";
            pr?.WaitForExit(1500);
            if (regOut.Contains("ded574b5-45a0-4f42-8737-46345c09c238", StringComparison.OrdinalIgnoreCase))
                return "Best performance";
            if (regOut.Contains("961cc777-2547-4f9d-8174-7d86181b8a7a", StringComparison.OrdinalIgnoreCase))
                return "Best power efficiency";

            var psi = new System.Diagnostics.ProcessStartInfo("powercfg", "/getactivescheme")
            {
                RedirectStandardOutput = true, UseShellExecute = false, CreateNoWindow = true
            };
            using var p = System.Diagnostics.Process.Start(psi);
            string outStr = p?.StandardOutput.ReadToEnd() ?? "";
            p?.WaitForExit(1500);
            int lp = outStr.IndexOf('(');
            int rp = lp >= 0 ? outStr.IndexOf(')', lp) : -1;
            if (lp >= 0 && rp > lp + 1) return outStr.Substring(lp + 1, rp - lp - 1).Trim();
        }
        catch { }
        return "Unknown";
    }

    public static double GetRamGb()
    {
        EnsureInitialized();
        try { return cobuy_ram_gb(); }
        catch { return GC.GetGCMemoryInfo().TotalAvailableMemoryBytes / (1024.0 * 1024.0 * 1024.0); }
    }

    [DllImport("count_pairs", CallingConvention = CallingConvention.Cdecl)]
    private static extern int count_pairs_omp(
        int[] items,
        long[] offsets,
        long numBaskets,
        int[] freqIds,
        int m,
        int numThreads,
        int scheduleType,
        int chunkSize,
        int[] outTri,
        long[] outThreadWork,
        out double outComputeSec,
        out double outReduceSec
    );

    [DllImport("count_pairs", CallingConvention = CallingConvention.Cdecl)]
    private static extern int count_candidates_omp(
        int[] items,
        long[] offsets,
        long numBaskets,
        int[] candItems,
        int mCand,
        int[] candPairFlat,
        int numCandPairs,
        int numThreads,
        int[] outCounts,
        out double outComputeSec
    );

    public static (int[] Tri, long[] ThreadWork, double ComputeSec, double ReduceSec) CountPairsOmp(
        PartitionData data, int[] freqIds, int numThreads, string schedule = "dynamic", int chunkSize = 1024)
    {
        int[]? scratch = null;
        return CountPairsOmpReuse(data, freqIds, numThreads, schedule, chunkSize, ref scratch);
    }

    public static (int[] Tri, long[] ThreadWork, double ComputeSec, double ReduceSec) CountPairsOmpReuse(
        PartitionData data, int[] freqIds, int numThreads, string schedule, int chunkSize, ref int[]? outTriBuf)
    {
        EnsureInitialized();
        int m = freqIds.Length;
        if (m < 2 || data.NumBaskets == 0)
            return (Array.Empty<int>(), new long[Math.Max(1, numThreads)], 0.0, 0.0);

        long triSize = (long)m * (m - 1) / 2;
        if (outTriBuf == null || outTriBuf.Length < triSize)
            outTriBuf = new int[triSize];
        var work = new long[Math.Max(1, numThreads)];
        int schedCode = schedule.ToLowerInvariant() switch { "static" => 0, "dynamic" => 1, _ => 2 };

        count_pairs_omp(
            data.Items, data.Offsets, data.NumBaskets,
            freqIds, m, numThreads, schedCode, chunkSize,
            outTriBuf, work, out double compSec, out double redSec
        );
        return (outTriBuf, work, compSec, redSec);
    }

    public static (int[] Counts, double ComputeSec) CountCandidatesOmp(
        PartitionData data, int[] candItems, int[] candPairFlat, int numCandPairs, int numThreads)
    {
        EnsureInitialized();
        if (numCandPairs == 0 || candItems.Length < 2 || data.NumBaskets == 0)
            return (Array.Empty<int>(), 0.0);

        var outCounts = new int[numCandPairs];
        count_candidates_omp(
            data.Items, data.Offsets, data.NumBaskets,
            candItems, candItems.Length,
            candPairFlat, numCandPairs,
            numThreads, outCounts, out double compSec
        );
        return (outCounts, compSec);
    }

    public static List<(int A, int B, int Count)> DecodeFrequentPairs(int[] tri, int[] freqIds, int minCount)
    {
        int m = freqIds.Length;
        var result = new List<(int, int, int)>();
        for (int i = 0; i < m - 1; i++)
        {
            long baseOff = (long)i * (2L * m - i - 1) / 2 - (i + 1);
            for (int j = i + 1; j < m; j++)
            {
                int c = tri[baseOff + j];
                if (c >= minCount)
                    result.Add((freqIds[i], freqIds[j], c));
            }
        }
        return result;
    }
}
