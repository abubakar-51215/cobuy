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
        double supportRatio = PartitionReader.DefaultSupportRatio;
        int threads = 4;
        int numPartitions = 0;
        int repeats = 5;
        double demoDelay = 0.0;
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
                case "--status-file": statusFile = args[++i]; break;
                case "--support": supportRatio = double.Parse(args[++i], CultureInfo.InvariantCulture); break;
                case "--threads": threads = int.Parse(args[++i]); break;
                case "--num-partitions": numPartitions = int.Parse(args[++i]); break;
                case "--repeats": repeats = int.Parse(args[++i]); break;
                case "--demo-delay": demoDelay = double.Parse(args[++i], CultureInfo.InvariantCulture); break;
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
                    verbose: true);
                m.Run();
                return 0;
            }
            case "worker":
            {
                WorkerNode.Run(masterHost, port, workerId, partitionsDir, threads,
                    demoDelaySec: demoDelay, reconnectTimeoutSec: reconnectTimeout, verbose: true);
                return 0;
            }
            case "--env-check":
            case "env-check":
            {
                NativeKernel.EnsureInitialized();
                int phys = NativeKernel.GetPhysicalCores();
                int logi = NativeKernel.GetLogicalThreads();
                double ramGb = NativeKernel.GetRamGb();
                Console.WriteLine("=== CoBuy Runtime Hardware & Environment Check ===");
                Console.WriteLine($"  Machine Name    : {Environment.MachineName}");
                Console.WriteLine($"  OS              : {System.Runtime.InteropServices.RuntimeInformation.OSDescription}");
                Console.WriteLine($"  Architecture    : {System.Runtime.InteropServices.RuntimeInformation.OSArchitecture}");
                Console.WriteLine($"  Physical Cores  : {phys}");
                Console.WriteLine($"  Logical Threads : {logi}");
                Console.WriteLine($"  RAM Total       : {ramGb:F1} GB");
                Console.WriteLine($"  .NET Runtime    : {Environment.Version}");
                Console.WriteLine("  C++ OpenMP DLL  : cpp/bin/count_pairs.dll loaded OK");
                return 0;
            }
            case "--test-fault":
            case "test-fault":
                return Benchmarks.RunFaultSuite(root);
            case "--bench-scaling":
            case "bench-scaling":
                return Benchmarks.RunScalingSuite(root, repeats, threads);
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
                Console.WriteLine("  CoBuy.Cluster master --host 0.0.0.0 --port 5000 --out results/distributed_full [--checkpoint-mode pass|task]");
                Console.WriteLine("  CoBuy.Cluster worker --master-host <IP> --master-port 5000 --worker-id W2_Ahmad --threads 6");
                Console.WriteLine("  CoBuy.Cluster net-probe [--server | --client <MASTER_IP>] [--port 5190]");
                Console.WriteLine("  CoBuy.Cluster test-fault | bench-scaling | env-check | demo-failure");
                return 0;
        }
    }
}
