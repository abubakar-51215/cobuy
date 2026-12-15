using System.Diagnostics;
using System.Globalization;
using System.Net;
using System.Net.Sockets;
using System.Text.Json;
using CoBuy.Common;

namespace CoBuy.Cluster;

public static class Benchmarks
{
    private static double Median(List<double> v)
    {
        v.Sort();
        int n = v.Count;
        return n % 2 == 1 ? v[n / 2] : 0.5 * (v[n / 2 - 1] + v[n / 2]);
    }

    public static MasterResult RunLocalCluster(
        string partitionsDir, string outDir, int port, int numWorkers, int threadsPerWorker,
        int numPartitions = 0, string? checkpointPath = null, bool resume = false,
        int stopMasterAfterDone = 0, int failWorker3AfterTasks = 0,
        int delayWorker3Task = 0, double delayWorker3Sec = 0.0,
        string checkpointMode = "pass", double reconnectTimeoutSec = 10.0, bool verbose = false)
    {
        double? crashAtSec = null;
        MasterNode? masterRef = null;

        var master = new MasterNode(
            "127.0.0.1", port, partitionsDir, outDir,
            checkpointPath: checkpointPath,
            numPartitions: numPartitions,
            resume: resume,
            stopAfterDone: stopMasterAfterDone,
            checkpointMode: checkpointMode,
            verbose: verbose,
            getCrashAtSec: () => crashAtSec);
        masterRef = master;

        var masterTask = Task.Run(() => master.Run());
        Thread.Sleep(200);

        string[] names = { "W1_Abubakar", "W2_Ahmad", "W3_Umer" };
        var workerTasks = new List<Task>();
        for (int i = 0; i < numWorkers; i++)
        {
            string wid = i < names.Length ? names[i] : $"W{i + 1}";
            int failAfter = (i == numWorkers - 1) ? failWorker3AfterTasks : 0;
            int dTask = (i == numWorkers - 1) ? delayWorker3Task : 0;
            double dSec = (i == numWorkers - 1) ? delayWorker3Sec : 0.0;
            Action? onCrash = (failAfter > 0) ? (() => { crashAtSec = masterRef!.CurrentRunElapsedSec(); }) : null;
            workerTasks.Add(Task.Run(() => WorkerNode.Run(
                "127.0.0.1", port, wid, partitionsDir, threadsPerWorker,
                failAfterTasks: failAfter, delayOnTaskNum: dTask, delaySec: dSec,
                reconnectTimeoutSec: reconnectTimeoutSec, verbose: verbose, onSimulatedCrash: onCrash)));
        }

        var res = masterTask.GetAwaiter().GetResult();
        Task.WaitAll(workerTasks.ToArray(), 5000);
        return res;
    }

    // Tests Master crash + restart with --resume while the SAME 3 workers auto-reconnect!
    public static MasterResult RunMasterResumeWithAutoReconnect(
        string partitionsDir, string outDir, int port, int threadsPerWorker,
        string checkpointPath, int stopAfterDone = 12, bool verbose = false)
    {
        if (File.Exists(checkpointPath)) File.Delete(checkpointPath);

        var m1 = new MasterNode(
            "127.0.0.1", port, partitionsDir, outDir,
            checkpointPath: checkpointPath,
            stopAfterDone: stopAfterDone,
            checkpointMode: "task",
            verbose: verbose);

        var m1Task = Task.Run(() => m1.Run());
        Thread.Sleep(200);

        string[] names = { "W1_Abubakar", "W2_Ahmad", "W3_Umer" };
        var workerTasks = new List<Task>();
        foreach (string wid in names)
        {
            workerTasks.Add(Task.Run(() => WorkerNode.Run(
                "127.0.0.1", port, wid, partitionsDir, threadsPerWorker,
                reconnectTimeoutSec: 20.0, verbose: verbose)));
        }

        var r1 = m1Task.GetAwaiter().GetResult();
        Thread.Sleep(350); // brief simulated master downtime

        // Restart Master on the SAME port with --resume; existing workers reconnect automatically
        var m2 = new MasterNode(
            "127.0.0.1", port, partitionsDir, outDir,
            checkpointPath: checkpointPath,
            resume: true,
            checkpointMode: "task",
            verbose: verbose);
        var r2 = m2.Run();
        Task.WaitAll(workerTasks.ToArray(), 5000);

        r2.WallSec = Math.Round(r1.WallSec + r2.WallSec, 4);
        r2.CommSec = Math.Round(Math.Min(r2.WallSec, r1.CommSec + r2.CommSec), 4);
        r2.BytesTotal += r1.BytesTotal;
        return r2;
    }

    public static int RunFaultSuite(string root)
    {
        Console.WriteLine("=== C# Distributed SON Fault-Tolerance Verification Suite (6 Scenarios) ===");
        string partsDir = Path.Combine(root, "data", "partitions_bin");
        string refDir = Path.Combine(root, "results", "baseline_full");
        string csvPath = Path.Combine(root, "results", "bench_fault_tolerance.csv");

        var rows = new List<string>
        {
            "scenario,wall_s,overhead_vs_healthy_pct,failures_detected,detected_at_s,detection_latency_s,duplicates_ignored,resumed_done_tasks,traffic_mb,comm_share_pct,exact_match"
        };

        double healthyWall = 0.0;
        bool allOk = true;

        void Record(string name, MasterResult r, string outDir)
        {
            var (ok, msg) = RulesAndVerifier.CompareOutputDirs(refDir, outDir);
            if (!ok) allOk = false;
            if (name == "healthy_3workers") healthyWall = r.WallSec;
            double ov = healthyWall > 0 ? 100.0 * (r.WallSec - healthyWall) / healthyWall : 0.0;
            double mb = r.BytesTotal / (1024.0 * 1024.0);
            double commPct = r.WallSec > 0 ? Math.Min(99.9, 100.0 * (r.CommSec / r.WallSec)) : 0.0;
            rows.Add(string.Format(CultureInfo.InvariantCulture,
                "{0},{1:F3},{2:F1},{3},{4:F3},{5:F3},{6},{7},{8:F3},{9:F2},{10}",
                name, r.WallSec, ov, r.FailuresDetected, r.FirstDetectionSec, r.FirstDetectionLatencySec,
                r.DuplicatesIgnored, r.ResumedDoneTasks, mb, commPct, ok));
            Console.WriteLine($"  [{name}] {(ok ? "PASS" : "FAIL")} | wall={r.WallSec:F2}s ({ov:+0.0;-0.0}%) | fail={r.FailuresDetected} | lat={r.FirstDetectionLatencySec:F3}s | comm={commPct:F1}% | dup={r.DuplicatesIgnored} | resumed={r.ResumedDoneTasks} | {msg}");
        }

        // 1. Healthy 3-worker baseline
        string d1 = Path.Combine(root, "results", "fault_healthy");
        var r1 = RunLocalCluster(partsDir, d1, 5101, 3, 2);
        Record("healthy_3workers", r1, d1);

        // 2. Worker 3 crash in Pass 1 (~25% progress)
        string d2 = Path.Combine(root, "results", "fault_pass1");
        var r2 = RunLocalCluster(partsDir, d2, 5102, 3, 2, failWorker3AfterTasks: 3);
        Record("fail_pass1_25pct", r2, d2);

        // 3. Worker 3 crash at ~50% progress (T7 target test)
        string d3 = Path.Combine(root, "results", "fault_50pct");
        var r3 = RunLocalCluster(partsDir, d3, 5103, 3, 2, failWorker3AfterTasks: 8);
        Record("fail_mid_50pct", r3, d3);

        // 4. Worker 3 crash in Pass 2 (~75% progress)
        string d4 = Path.Combine(root, "results", "fault_pass2");
        var r4 = RunLocalCluster(partsDir, d4, 5104, 3, 2, failWorker3AfterTasks: 11);
        Record("fail_pass2_75pct", r4, d4);

        // 5. Late duplicate result (> 6s heartbeat pause -> timeout detection + reassigned + duplicate ignored)
        string d5 = Path.Combine(root, "results", "fault_dup");
        var r5 = RunLocalCluster(partsDir, d5, 5105, 3, 2, delayWorker3Task: 2, delayWorker3Sec: 8.5);
        Record("late_duplicate_gt6s", r5, d5);

        // 6. Master crash after 12 tasks + restart with --resume + automatic worker reconnect!
        string d6 = Path.Combine(root, "results", "fault_resume");
        string ckpt = Path.Combine(root, "checkpoints", "test_resume.json");
        var r6 = RunMasterResumeWithAutoReconnect(partsDir, d6, 5106, 2, ckpt, stopAfterDone: 12);
        Record("master_checkpoint_resume", r6, d6);

        File.WriteAllLines(csvPath, rows);
        Console.WriteLine(allOk ? "\n[PASS] All 6 C# distributed fault-tolerance scenarios verified 100% exact!" : "\n[FAIL] One or more fault scenarios failed!");
        return allOk ? 0 : 1;
    }

    public static int RunScalingSuite(string root, int repeats = 5, int threadsPerWorker = 2)
    {
        Console.WriteLine($"=== C# Distributed Strong & Weak Scaling (1, 2, 3 TCP Workers x {repeats} repeats) ===");
        string partsDir = Path.Combine(root, "data", "partitions_bin");
        string refDir = Path.Combine(root, "results", "baseline_full");

        // Strong scaling: fixed 24 partitions on 1, 2, 3 TCP workers
        var strongRows = new List<string>
        {
            "env,workers,threads_per_worker,partitions,median_wall_s,avg_worker_compute_s,comm_s,traffic_mb,comm_share_pct,speedup_vs_1w,efficiency_pct,karp_flatt_e,exact_match"
        };
        double t1Strong = 0.0;
        int port = 5120;
        foreach (int w in new[] { 1, 2, 3 })
        {
            var walls = new List<double>();
            var comms = new List<double>();
            var comps = new List<double>();
            MasterResult last = new();
            string outDir = Path.Combine(root, "results", $"scale_strong_{w}w");
            for (int r = 0; r < repeats; r++)
            {
                last = RunLocalCluster(partsDir, outDir, port++, w, threadsPerWorker);
                walls.Add(last.WallSec);
                comms.Add(last.CommSec);
                comps.Add(last.AvgWorkerComputeSec);
            }
            var (ok, _) = RulesAndVerifier.CompareOutputDirs(refDir, outDir);
            double med = Median(walls);
            double medComm = Median(comms);
            double medComp = Median(comps);
            if (w == 1) t1Strong = med;
            double spd = t1Strong / med;
            double eff = 100.0 * spd / w;
            double kf = w > 1 ? ((1.0 / spd) - (1.0 / w)) / (1.0 - (1.0 / w)) : 0.0;
            double mb = last.BytesTotal / (1024.0 * 1024.0);
            double commPct = med > 0 ? Math.Min(99.9, 100.0 * (medComm / med)) : 0.0;
            strongRows.Add(string.Format(CultureInfo.InvariantCulture,
                "local_loopback_csharp,{0},{1},24,{2:F3},{3:F3},{4:F4},{5:F3},{6:F2},{7:F3},{8:F1},{9:F4},{10}",
                w, threadsPerWorker, med, medComp, medComm, mb, commPct, spd, eff, kf, ok));
            Console.WriteLine($"  Strong {w}W (24 shards): median={med:F2}s | comp={medComp:F2}s | comm={medComm:F3}s ({commPct:F1}%) | speedup={spd:F2}x | eff={eff:F1}% | KF={kf:F3} | exact={ok}");
        }
        File.WriteAllLines(Path.Combine(root, "results", "bench_scaling_local_strong.csv"), strongRows);

        // Weak scaling: 8, 16, 24 partitions on 1, 2, 3 TCP workers (8 shards per worker)
        var weakRows = new List<string>
        {
            "env,workers,threads_per_worker,partitions,median_wall_s,time_growth_pct,scaled_speedup,weak_efficiency_pct,traffic_mb"
        };
        double t1Weak = 0.0;
        foreach (int w in new[] { 1, 2, 3 })
        {
            int nParts = 8 * w;
            var walls = new List<double>();
            MasterResult last = new();
            string outDir = Path.Combine(root, "results", $"scale_weak_{w}w");
            for (int r = 0; r < repeats; r++)
            {
                last = RunLocalCluster(partsDir, outDir, port++, w, threadsPerWorker, numPartitions: nParts);
                walls.Add(last.WallSec);
            }
            double med = Median(walls);
            if (w == 1) t1Weak = med;
            double growth = 100.0 * (med - t1Weak) / t1Weak;
            double weakEff = 100.0 * (t1Weak / med);
            double scaledSpd = w * (t1Weak / med);
            double mb = last.BytesTotal / (1024.0 * 1024.0);
            weakRows.Add(string.Format(CultureInfo.InvariantCulture,
                "local_loopback_csharp,{0},{1},{2},{3:F3},{4:F1},{5:F3},{6:F1},{7:F3}",
                w, threadsPerWorker, nParts, med, growth, scaledSpd, weakEff, mb));
            Console.WriteLine($"  Weak {w}W ({nParts} shards): median={med:F2}s | growth=+{growth:F1}% | weak_eff={weakEff:F1}%");
        }
        File.WriteAllLines(Path.Combine(root, "results", "bench_scaling_local_weak.csv"), weakRows);
        return 0;
    }

    public static int RunNetProbeServer(int port = 5190)
    {
        Console.WriteLine($"=== C# TCP Net-Probe SERVER listening on 0.0.0.0:{port} ===");
        var listener = new TcpListener(IPAddress.Any, port);
        listener.Start();
        using var c = listener.AcceptTcpClient();
        c.NoDelay = true;
        using var s = c.GetStream();
        for (int i = 0; i < 100; i++)
        {
            var (node, _, _) = Protocol.RecvJson(s);
            if (node == null) break;
            Protocol.SendJson(s, new { type = "PONG" });
        }
        var (bulk, _, _) = Protocol.RecvJson(s);
        Protocol.SendJson(s, new { type = "BULK_ACK", len = bulk?["data"]?.GetValue<string>().Length ?? 0 });
        listener.Stop();
        Console.WriteLine("  Server finished probe session.");
        return 0;
    }

    public static int RunNetProbeClient(string root, string host, int port = 5190, string tag = "wifi")
    {
        Console.WriteLine($"=== C# TCP Net-Probe CLIENT -> {host}:{port} ({tag}) ===");
        var rtts = new List<double>();
        double bulkMbps = 0.0;
        using (var c = new TcpClient())
        {
            c.NoDelay = true;
            c.Connect(host, port);
            using var s = c.GetStream();
            for (int i = 0; i < 100; i++)
            {
                var sw = Stopwatch.StartNew();
                Protocol.SendJson(s, new { type = "PING", seq = i });
                Protocol.RecvJson(s);
                sw.Stop();
                rtts.Add(sw.Elapsed.TotalMilliseconds / 2.0);
            }
            string payload = new string('A', 4 * 1024 * 1024);
            var bsw = Stopwatch.StartNew();
            var (sent, _) = Protocol.SendJson(s, new { type = "BULK", data = payload });
            Protocol.RecvJson(s);
            bsw.Stop();
            bulkMbps = (sent / (1024.0 * 1024.0)) / Math.Max(bsw.Elapsed.TotalSeconds, 1e-6);
        }

        double alphaMs = Median(rtts);
        string envName = tag == "loopback" ? "csharp_loopback" : $"csharp_{tag}";
        var result = new
        {
            env = envName,
            target_host = host,
            alpha_ms = Math.Round(alphaMs, 4),
            bandwidth_mb_per_s = Math.Round(bulkMbps, 2),
        };
        string baseName = tag == "loopback" ? "net_probe_loopback" : $"net_probe_{tag}";
        File.WriteAllText(Path.Combine(root, "results", baseName + ".json"),
            JsonSerializer.Serialize(result, new JsonSerializerOptions { WriteIndented = true }));
        File.WriteAllLines(Path.Combine(root, "results", baseName + ".csv"), new[]
        {
            "env,target_host,alpha_ms,bandwidth_mb_per_s",
            string.Format(CultureInfo.InvariantCulture, "{0},{1},{2:F4},{3:F2}", envName, host, alphaMs, bulkMbps)
        });
        Console.WriteLine($"  alpha (one-way latency) = {alphaMs:F4} ms | bandwidth = {bulkMbps:F2} MB/s (saved {baseName}.json & .csv)");
        return 0;
    }

    public static int RunNetProbe(string root, int port = 5190)
    {
        Console.WriteLine("=== C# TCP Network Latency (alpha) & Bandwidth (beta) Probe (Loopback) ===");
        var srv = Task.Run(() => RunNetProbeServer(port));
        Thread.Sleep(150);
        int rc = RunNetProbeClient(root, "127.0.0.1", port, tag: "loopback");
        srv.Wait(2000);
        return rc;
    }
}
