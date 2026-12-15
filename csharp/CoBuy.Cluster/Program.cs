using System.Globalization;
using CoBuy.Common;

namespace CoBuy.Cluster;

public static class Program
{
    public static int Main(string[] args)
    {
        string root = PartitionReader.FindProjectRoot();
        string mode = args.Length > 0 ? args[0].ToLowerInvariant() : "help";

        string host = "0.0.0.0";
        string masterHost = "127.0.0.1";
        int port = Protocol.DefaultMasterPort;
        string workerId = "";
        string partitionsDir = Path.Combine(root, "data", "partitions_bin");
        string outDir = Path.Combine(root, "results", "distributed_full");
        string? checkpointPath = null;
        string? statusFile = null;
        string checkpointMode = "pass";
        string runLabel = "run";
        double supportRatio = PartitionReader.DefaultSupportRatio;
        int threads = 4;
        int numPartitions = 0;
        int repeats = 1;
        bool repeatsExplicit = false;
        double demoDelay = 0.0;
        double crashAtPct = 0.0;
        double reconnectTimeout = 60.0;
        bool resume = false;
        bool probeServer = false;
        string? probeClientHost = null;

        for (int i = 1; i < args.Length; i++)
        {
            switch (args[i])
            {
                case "--host": host = args[++i]; break;
                case "--master-host": masterHost = args[++i]; break;
                case "--port":
                case "--master-port": port = int.Parse(args[++i]); break;
                case "--worker-id": workerId = args[++i]; break;
                case "--partitions-dir": partitionsDir = args[++i]; break;
                case "--out": outDir = args[++i]; break;
                case "--checkpoint": checkpointPath = args[++i]; break;
                case "--checkpoint-mode": checkpointMode = args[++i]; break;
                case "--label": runLabel = args[++i]; break;
                case "--status-file": statusFile = args[++i]; break;
                case "--support": supportRatio = double.Parse(args[++i], CultureInfo.InvariantCulture); break;
                case "--threads": threads = int.Parse(args[++i]); break;
                case "--num-partitions": numPartitions = int.Parse(args[++i]); break;
                case "--repeats": repeats = int.Parse(args[++i]); repeatsExplicit = true; break;
                case "--demo-delay": demoDelay = double.Parse(args[++i], CultureInfo.InvariantCulture); break;
                case "--crash-at-pct": crashAtPct = double.Parse(args[++i], CultureInfo.InvariantCulture); break;
                case "--reconnect-timeout": reconnectTimeout = double.Parse(args[++i], CultureInfo.InvariantCulture); break;
                case "--resume": resume = true; break;
                case "--server": probeServer = true; break;
                case "--client": probeClientHost = args[++i]; break;
                default:
                    Console.Error.WriteLine($"ERROR: unknown option '{args[i]}'");
                    return 2;
            }
        }

        switch (mode)
        {
            case "master":
            {
                var m = new MasterNode(
                    host, port, partitionsDir, outDir,
                    checkpointPath: checkpointPath,
                    statusFile: statusFile,
                    supportRatio: supportRatio,
                    numPartitions: numPartitions,
                    resume: resume,
                    checkpointMode: checkpointMode,
                    repeats: repeats,
                    runLabel: runLabel,
                    appendPhysicalCsv: true,
                    verbose: true);
                m.Run();
                return 0;
            }
            case "summarize-physical":
            case "--summarize-physical":
                return SummarizePhysicalRuns(root);
            case "worker":
            {
                WorkerNode.Run(masterHost, port, workerId, partitionsDir, threads,
                    demoDelaySec: demoDelay, crashMidCompute: true, crashAtPct: crashAtPct,
                    reconnectTimeoutSec: reconnectTimeout, verbose: true);
                return 0;
            }
            case "--env-check":
            case "env-check":
            {
                NativeKernel.EnsureInitialized();
                int phys = NativeKernel.GetPhysicalCores();
                int logi = NativeKernel.GetLogicalThreads();
                double ramGb = NativeKernel.GetRamGb();
                string pwr = NativeKernel.GetPowerSource();
                string plan = NativeKernel.GetPowerPlan();
                Console.WriteLine("=== CoBuy Runtime Hardware & Environment Check ===");
                Console.WriteLine($"  Machine Name    : {Environment.MachineName}");
                Console.WriteLine($"  OS              : {System.Runtime.InteropServices.RuntimeInformation.OSDescription}");
                Console.WriteLine($"  Architecture    : {System.Runtime.InteropServices.RuntimeInformation.OSArchitecture}");
                Console.WriteLine($"  Physical Cores  : {phys}");
                Console.WriteLine($"  Logical Threads : {logi}");
                Console.WriteLine($"  RAM Total       : {ramGb:F1} GB");
                Console.WriteLine($"  Power Source    : {pwr}");
                Console.WriteLine($"  Power Plan      : {plan}");
                Console.WriteLine($"  .NET Runtime    : {Environment.Version}");
                Console.WriteLine("  C++ OpenMP DLL  : cpp/bin/count_pairs.dll loaded OK");
                if (pwr == "Battery")
                    Console.WriteLine("  WARNING: Running on BATTERY! Plug in AC charger and set Best Performance before benchmarking.");
                return 0;
            }
            case "--test-fault":
            case "test-fault":
                return Benchmarks.RunFaultSuite(root, repeatsExplicit ? repeats : 5);
            case "--bench-scaling":
            case "bench-scaling":
                return Benchmarks.RunScalingSuite(root, repeatsExplicit ? repeats : 5, threads);
            case "--net-probe":
            case "net-probe":
                if (probeServer) return Benchmarks.RunNetProbeServer(port == Protocol.DefaultMasterPort ? 5190 : port);
                if (!string.IsNullOrEmpty(probeClientHost))
                    return Benchmarks.RunNetProbeClient(root, probeClientHost, port == Protocol.DefaultMasterPort ? 5190 : port, tag: "wifi");
                return Benchmarks.RunNetProbe(root, port == Protocol.DefaultMasterPort ? 5190 : port);
            case "--demo-failure":
            case "demo-failure":
            {
                Console.WriteLine("=== One-Command Live Crash Recovery Demo (C# Cluster + C++ OpenMP DLL) ===");
                string demoOut = Path.Combine(root, "results", "demo_fail");
                var r = Benchmarks.RunLocalCluster(partitionsDir, demoOut, 5150, 3, 2, failWorker3AfterTasks: 4, verbose: true);
                var (ok, msg) = RulesAndVerifier.CompareOutputDirs(Path.Combine(root, "results", "baseline_full"), demoOut);
                Console.WriteLine($"[DEMO VERIFY] {(ok ? "PASS" : "FAIL")}: {msg} (wall={r.WallSec:F2}s, failures={r.FailuresDetected}, detect_lat={r.FirstDetectionLatencySec:F3}s)");
                return ok ? 0 : 1;
            }
            default:
                Console.WriteLine("CoBuy.Cluster — C# .NET 10 Distributed SON Master/Worker");
                Console.WriteLine("Usage:");
                Console.WriteLine("  CoBuy.Cluster master --host 0.0.0.0 --port 5000 --label 3laptops --repeats 5 --out results/distributed_full");
                Console.WriteLine("  CoBuy.Cluster worker --master-host <IP> --master-port 5000 --worker-id W2_Ahmad --threads 12");
                Console.WriteLine("  CoBuy.Cluster summarize-physical");
                Console.WriteLine("  CoBuy.Cluster net-probe [--server | --client <MASTER_IP>] [--port 5190]");
                Console.WriteLine("  CoBuy.Cluster test-fault | bench-scaling | env-check | demo-failure");
                return 0;
        }
    }

    private static int SummarizePhysicalRuns(string root)
    {
        string inCsv = Path.Combine(root, "results", "physical_runs.csv");
        string outCsv = Path.Combine(root, "results", "physical_runs_summary.csv");
        if (!File.Exists(inCsv))
        {
            Console.Error.WriteLine($"ERROR: {inCsv} not found. Run physical cluster jobs first.");
            return 1;
        }

        double seqT1 = MasterNode.LoadCanonicalT1(root);

        var groups = new Dictionary<string, List<(int Workers, int TotalThr, int Shards, double Wall, double Comp, double CommPct, double Mb, bool Exact)>>(StringComparer.OrdinalIgnoreCase);
        foreach (string line in File.ReadAllLines(inCsv).Skip(1))
        {
            if (string.IsNullOrWhiteSpace(line)) continue;
            var p = line.Split(',');
            if (p.Length < 18) continue;
            string lbl = p[1];
            int nw = int.Parse(p[3], CultureInfo.InvariantCulture);
            int tt = int.Parse(p[7], CultureInfo.InvariantCulture);
            int sh = int.Parse(p[8], CultureInfo.InvariantCulture);
            double w = double.Parse(p[9], CultureInfo.InvariantCulture);
            double comp = double.Parse(p[10], CultureInfo.InvariantCulture);
            double cp = double.Parse(p[12], CultureInfo.InvariantCulture);
            double mb = double.Parse(p[13], CultureInfo.InvariantCulture);
            bool ex = bool.Parse(p[17]);
            if (!groups.ContainsKey(lbl)) groups[lbl] = new();
            groups[lbl].Add((nw, tt, sh, w, comp, cp, mb, ex));
        }

        static double Med(List<double> v)
        {
            v.Sort();
            return v.Count % 2 == 1 ? v[v.Count / 2] : 0.5 * (v[v.Count / 2 - 1] + v[v.Count / 2]);
        }

        double base1Laptop = 0.0;
        if (groups.TryGetValue("1laptop", out var g1) && g1.Count > 0)
            base1Laptop = Med(g1.Select(x => x.Wall).ToList());

        var rows = new List<string>
        {
            "label,runs,num_workers,total_threads,partitions,min_wall_s,median_wall_s,median_comp_s,median_comm_pct,median_traffic_mb,speedup_vs_seq,speedup_vs_1laptop,efficiency_vs_1laptop_pct,karp_flatt_e,all_exact"
        };
        Console.WriteLine("=== Physical 3-Laptop Runs Summary ===");
        foreach (var kv in groups)
        {
            var g = kv.Value;
            double medW = Med(g.Select(x => x.Wall).ToList());
            double minW = g.Min(x => x.Wall);
            double medComp = Med(g.Select(x => x.Comp).ToList());
            double medComm = Med(g.Select(x => x.CommPct).ToList());
            double medMb = Med(g.Select(x => x.Mb).ToList());
            int nw = g[^1].Workers;
            int tt = g[^1].TotalThr;
            int sh = g[^1].Shards;
            bool allEx = g.All(x => x.Exact);
            double spdSeq = seqT1 > 0 ? seqT1 / medW : 0.0;
            double spd1 = base1Laptop > 0 ? base1Laptop / medW : 0.0;
            double eff1 = (base1Laptop > 0 && nw > 0) ? 100.0 * spd1 / nw : 0.0;
            double kf = (base1Laptop > 0 && nw > 1 && spd1 > 0) ? ((1.0 / spd1) - (1.0 / nw)) / (1.0 - (1.0 / nw)) : 0.0;
            rows.Add(string.Format(CultureInfo.InvariantCulture,
                "{0},{1},{2},{3},{4},{5:F4},{6:F4},{7:F4},{8:F2},{9:F3},{10:F3},{11:F3},{12:F1},{13:F4},{14}",
                kv.Key, g.Count, nw, tt, sh, minW, medW, medComp, medComm, medMb, spdSeq, spd1, eff1, kf, allEx));
            Console.WriteLine($"  {kv.Key,-18} | n={g.Count} | W={nw} ({tt}T, {sh}sh) | med={medW:F3}s (min={minW:F3}s) | comm={medComm:F1}% | vs1L={spd1:F2}x ({eff1:F1}%, KF={kf:F3}) | exact={allEx}");
        }
        File.WriteAllLines(outCsv, rows);
        Console.WriteLine($"Saved {outCsv}");
        return 0;
    }
}
