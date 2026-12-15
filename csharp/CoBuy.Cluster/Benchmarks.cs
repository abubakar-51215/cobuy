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
        int delayWorker3Task = 0, double delayWorker3Sec = 0.0, bool verbose = false)
    {
        var master = new MasterNode(
            "127.0.0.1", port, partitionsDir, outDir,
            checkpointPath: checkpointPath,
            numPartitions: numPartitions,
            resume: resume,
            stopAfterDone: stopMasterAfterDone,
            verbose: verbose);

        var masterTask = Task.Run(() => master.Run());
        Thread.Sleep(250);

        string[] names = { "W1_Abubakar", "W2_Ahmad", "W3_Umer" };
        var workerTasks = new List<Task>();
        for (int i = 0; i < numWorkers; i++)
        {
            string wid = i < names.Length ? names[i] : $"W{i + 1}";
            int failAfter = (i == numWorkers - 1) ? failWorker3AfterTasks : 0;
            int dTask = (i == numWorkers - 1) ? delayWorker3Task : 0;
            double dSec = (i == numWorkers - 1) ? delayWorker3Sec : 0.0;
            workerTasks.Add(Task.Run(() => WorkerNode.Run(
                "127.0.0.1", port, wid, partitionsDir, threadsPerWorker,
                failAfterTasks: failAfter, delayOnTaskNum: dTask, delaySec: dSec, verbose: verbose)));
        }

        var res = masterTask.GetAwaiter().GetResult();
        Task.WaitAll(workerTasks.ToArray(), 5000);
        return res;
    }

    public static int RunFaultSuite(string root)
    {
        Console.WriteLine("=== C# Distributed SON Fault-Tolerance Verification Suite (5 Scenarios) ===");
        string partsDir = Path.Combine(root, "data", "partitions_bin");
        string refDir = Path.Combine(root, "results", "baseline_full");
        string csvPath = Path.Combine(root, "results", "bench_fault_tolerance.csv");

        var rows = new List<string>
        {
            "scenario,wall_s,overhead_vs_healthy_pct,failures_detected,detection_time_s,duplicates_ignored,resumed_done_tasks,traffic_mb,comm_share_pct,exact_match"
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
            double commPct = r.WallSec > 0 ? 100.0 * (r.CommSec / r.WallSec) : 0.0;
            rows.Add(string.Format(CultureInfo.InvariantCulture,
                "{0},{1:F3},{2:F1},{3},{4:F3},{5},{6},{7:F3},{8:F2},{9}",
                name, r.WallSec, ov, r.FailuresDetected, r.FirstDetectionSec,
                r.DuplicatesIgnored, r.ResumedDoneTasks, mb, commPct, ok));
            Console.WriteLine($"  [{name}] {(ok ? "PASS" : "FAIL")} | wall={r.WallSec:F2}s ({ov:+0.0;-0.0}%) | fail={r.FailuresDetected} | dup={r.DuplicatesIgnored} | resumed={r.ResumedDoneTasks} | {msg}");
        }

        // 1. Healthy 3-worker baseline
        string d1 = Path.Combine(root, "results", "fault_healthy");
        var r1 = RunLocalCluster(partsDir, d1, 5101, 3, 2);
        Record("healthy_3workers", r1, d1);

        // 2. Worker 3 crash in Pass 1 (~25% progress)
        string d2 = Path.Combine(root, "results", "fault_pass1");
        var r2 = RunLocalCluster(partsDir, d2, 5102, 3, 2, failWorker3AfterTasks: 3);
        Record("fail_pass1_25pct", r2, d2);

        // 3. Worker 3 crash in Pass 2 (~75% progress)
        string d3 = Path.Combine(root, "results", "fault_pass2");
        var r3 = RunLocalCluster(partsDir, d3, 5103, 3, 2, failWorker3AfterTasks: 11);
        Record("fail_pass2_75pct", r3, d3);

        // 4. Late duplicate result (> 6s heartbeat pause -> reassigned + duplicate ignored)
        string d4 = Path.Combine(root, "results", "fault_dup");
        var r4 = RunLocalCluster(partsDir, d4, 5104, 3, 2, delayWorker3Task: 2, delayWorker3Sec: 8.5);
        Record("late_duplicate_gt6s", r4, d4);

        // 5. Master crash after 12 tasks + resume from checkpoint
        string d5 = Path.Combine(root, "results", "fault_resume");
        string ckpt = Path.Combine(root, "checkpoints", "test_resume.json");
        if (File.Exists(ckpt)) File.Delete(ckpt);
        var r5a = RunLocalCluster(partsDir, d5, 5105, 3, 2, checkpointPath: ckpt, stopMasterAfterDone: 12);
        var r5b = RunLocalCluster(partsDir, d5, 5106, 3, 2, checkpointPath: ckpt, resume: true);
        r5b.WallSec = Math.Round(r5a.WallSec + r5b.WallSec, 4);
        r5b.BytesTotal += r5a.BytesTotal;
        Record("master_checkpoint_resume", r5b, d5);

        File.WriteAllLines(csvPath, rows);
        Console.WriteLine(allOk ? "\n[PASS] All 5 C# distributed fault-tolerance scenarios verified 100% exact!" : "\n[FAIL] One or more fault scenarios failed!");
        return allOk ? 0 : 1;
    }

    public static int RunScalingSuite(string root, int repeats = 3, int threadsPerWorker = 2)
    {
        Console.WriteLine($"=== C# Distributed Strong & Weak Scaling (1, 2, 3 TCP Workers x {repeats} repeats) ===");
        string partsDir = Path.Combine(root, "data", "partitions_bin");
        string refDir = Path.Combine(root, "results", "baseline_full");

        // Strong scaling: fixed 24 partitions on 1, 2, 3 TCP workers
        var strongRows = new List<string>
        {
            "env,workers,threads_per_worker,partitions,median_wall_s,avg_worker_compute_s,master_comm_s,traffic_mb,comm_share_pct,speedup_vs_1w,efficiency_pct,karp_flatt_e,exact_match"
        };
        double t1Strong = 0.0;
        int port = 5120;
        foreach (int w in new[] { 1, 2, 3 })
        {
            var walls = new List<double>();
            MasterResult last = new();
            string outDir = Path.Combine(root, "results", $"scale_strong_{w}w");
            for (int r = 0; r < repeats; r++)
            {
                last = RunLocalCluster(partsDir, outDir, port++, w, threadsPerWorker);
                walls.Add(last.WallSec);
            }
            var (ok, _) = RulesAndVerifier.CompareOutputDirs(refDir, outDir);
            double med = Median(walls);
            if (w == 1) t1Strong = med;
            double spd = t1Strong / med;
            double eff = 100.0 * spd / w;
            double kf = w > 1 ? ((1.0 / spd) - (1.0 / w)) / (1.0 - (1.0 / w)) : 0.0;
            double mb = last.BytesTotal / (1024.0 * 1024.0);
            double commPct = med > 0 ? 100.0 * (last.CommSec / med) : 0.0;
            strongRows.Add(string.Format(CultureInfo.InvariantCulture,
                "local_loopback_csharp,{0},{1},24,{2:F3},{3:F3},{4:F4},{5:F3},{6:F2},{7:F3},{8:F1},{9:F4},{10}",
                w, threadsPerWorker, med, med / w, last.CommSec, mb, commPct, spd, eff, kf, ok));
            Console.WriteLine($"  Strong {w}W (24 shards): median={med:F2}s | speedup={spd:F2}x | eff={eff:F1}% | KF={kf:F3} | exact={ok}");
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

    public static int RunNetProbe(string root)
    {
        Console.WriteLine("=== C# TCP Network Latency (alpha) & Bandwidth (beta) Probe ===");
        int port = 5190;
        var listener = new TcpListener(IPAddress.Loopback, port);
        listener.Start();

        var srv = Task.Run(() =>
        {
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
        });

        Thread.Sleep(100);
        var rtts = new List<double>();
        double bulkMbps = 0.0;
        using (var c = new TcpClient())
        {
            c.NoDelay = true;
            c.Connect("127.0.0.1", port);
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
        srv.Wait(2000);
        listener.Stop();

        double alphaMs = Median(rtts);
        var result = new
        {
            env = "csharp_loopback",
            alpha_ms = Math.Round(alphaMs, 4),
            bandwidth_mb_per_s = Math.Round(bulkMbps, 2),
        };
        string outPath = Path.Combine(root, "results", "net_probe_loopback.json");
        File.WriteAllText(outPath, JsonSerializer.Serialize(result, new JsonSerializerOptions { WriteIndented = true }));
        Console.WriteLine($"  alpha (one-way latency) = {alphaMs:F4} ms | bandwidth = {bulkMbps:F2} MB/s");
        return 0;
    }
}
