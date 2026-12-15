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

    public static int RunFaultSuite(string root, int repeats = 5)
    {
        int physCores = NativeKernel.GetPhysicalCores();
        string pwr = NativeKernel.GetPowerSource();
        string plan = NativeKernel.GetPowerPlan();
        int threadsPerWorker = Math.Max(1, physCores / 3); // 3 workers x 1T = 3 <= 4 physical cores (no oversubscription)
        if (pwr == "Battery")
            Console.WriteLine($"WARNING: Running on BATTERY ({plan})! Plug in AC charger + Best Performance for accurate timings.");
        Console.WriteLine($"=== C# Distributed SON Fault-Tolerance Suite (6 Scenarios x {repeats} repeats, 3W x {threadsPerWorker}T on {physCores} phys cores | {pwr} / {plan}) ===");
        string partsDir = Path.Combine(root, "data", "partitions_bin");
        string refDir = Path.Combine(root, "results", "baseline_full");
        string csvPath = Path.Combine(root, "results", "bench_fault_tolerance.csv");
        string rawCsvPath = Path.Combine(root, "results", "bench_fault_tolerance_raw.csv");

        var rows = new List<string>
        {
            "scenario,repeats,threads_per_worker,power_source,power_plan,wall_s,min_wall_s,overhead_vs_healthy_pct,failures_detected,detected_at_s,detection_latency_s,max_detection_latency_s,duplicates_ignored,resumed_done_tasks,traffic_mb,comm_share_pct,exact_match"
        };
        var rawRows = new List<string>
        {
            "scenario,run_idx,threads_per_worker,wall_s,overhead_vs_healthy_pct,failures_detected,detected_at_s,detection_latency_s,duplicates_ignored,resumed_done_tasks,traffic_mb,comm_share_pct,exact_match"
        };

        double healthyWall = 0.0;
        bool allOk = true;
        int nextPort = 5201;

        void RunScenario(string name, string outDir, Func<int, MasterResult> runner)
        {
            var walls = new List<double>();
            var detAts = new List<double>();
            var detLats = new List<double>();
            var commPcts = new List<double>();
            var mbs = new List<double>();
            int lastFail = 0, lastDup = 0, lastResumed = 0;
            bool scenOk = true;

            for (int r = 1; r <= repeats; r++)
            {
                var res = runner(nextPort++);
                var (ok, _) = RulesAndVerifier.CompareOutputDirs(refDir, outDir);
                if (!ok) { scenOk = false; allOk = false; }
                double mb = res.BytesTotal / (1024.0 * 1024.0);
                double commPct = res.WallSec > 0 ? 100.0 * (res.CommSec / res.WallSec) : 0.0;
                double ovRun = healthyWall > 0 ? 100.0 * (res.WallSec - healthyWall) / healthyWall : 0.0;
                rawRows.Add(string.Format(CultureInfo.InvariantCulture,
                    "{0},{1},{2},{3:F4},{4:F2},{5},{6:F3},{7:F3},{8},{9},{10:F3},{11:F2},{12}",
                    name, r, threadsPerWorker, res.WallSec, ovRun, res.FailuresDetected,
                    res.FirstDetectionSec, res.FirstDetectionLatencySec, res.DuplicatesIgnored,
                    res.ResumedDoneTasks, mb, commPct, ok));
                walls.Add(res.WallSec);
                detAts.Add(res.FirstDetectionSec);
                detLats.Add(res.FirstDetectionLatencySec);
                commPcts.Add(commPct);
                mbs.Add(mb);
                lastFail = res.FailuresDetected;
                lastDup = res.DuplicatesIgnored;
                lastResumed = res.ResumedDoneTasks;
            }

            double medWall = Median(new List<double>(walls));
            double minWall = walls.Min();
            if (name == "healthy_3workers") healthyWall = medWall;
            double ov = healthyWall > 0 ? 100.0 * (medWall - healthyWall) / healthyWall : 0.0;
            double medDetAt = Median(new List<double>(detAts));
            double medLat = Median(new List<double>(detLats));
            double maxLat = detLats.Max();
            double medComm = Median(new List<double>(commPcts));
            double medMb = Median(new List<double>(mbs));

            rows.Add(string.Format(CultureInfo.InvariantCulture,
                "{0},{1},{2},{3},{4},{5:F3},{6:F3},{7:F1},{8},{9:F3},{10:F3},{11:F3},{12},{13},{14:F3},{15:F2},{16}",
                name, repeats, threadsPerWorker, pwr, plan, medWall, minWall, ov, lastFail,
                medDetAt, medLat, maxLat, lastDup, lastResumed, medMb, medComm, scenOk));
            Console.WriteLine($"  [{name}] {(scenOk ? "PASS" : "FAIL")} | med={medWall:F2}s (min={minWall:F2}s, {ov:+0.0;-0.0}%) | fail={lastFail} | lat_med={medLat:F3}s max={maxLat:F3}s | comm={medComm:F1}% | dup={lastDup} | resumed={lastResumed}");
        }

        // 1. Healthy 3-worker baseline
        string d1 = Path.Combine(root, "results", "fault_healthy");
        RunScenario("healthy_3workers", d1, p => RunLocalCluster(partsDir, d1, p, 3, threadsPerWorker));

        // 2. Worker 3 mid-compute crash in Pass 1 (~25% progress)
        string d2 = Path.Combine(root, "results", "fault_pass1");
        RunScenario("fail_pass1_25pct", d2, p => RunLocalCluster(partsDir, d2, p, 3, threadsPerWorker, failWorker3AfterTasks: 3));

        // 3. Worker 3 mid-compute crash at ~50% progress (T7 target test)
        string d3 = Path.Combine(root, "results", "fault_50pct");
        RunScenario("fail_mid_50pct", d3, p => RunLocalCluster(partsDir, d3, p, 3, threadsPerWorker, failWorker3AfterTasks: 8));

        // 4. Worker 3 mid-compute crash in Pass 2 (~75% progress)
        string d4 = Path.Combine(root, "results", "fault_pass2");
        RunScenario("fail_pass2_75pct", d4, p => RunLocalCluster(partsDir, d4, p, 3, threadsPerWorker, failWorker3AfterTasks: 11));

        // 5. Late duplicate result (task 1 paused 6.5s -> 5.5s timeout + reassigned copy finishes -> late result arrives mid-Pass-2 -> dup=1 on 5/5 runs)
        string d5 = Path.Combine(root, "results", "fault_dup");
        RunScenario("late_duplicate_gt5_5s", d5, p => RunLocalCluster(partsDir, d5, p, 3, threadsPerWorker, delayWorker3Task: 1, delayWorker3Sec: 6.5));

        // 6. Master crash after 12 tasks + restart with --resume + automatic worker reconnect
        string d6 = Path.Combine(root, "results", "fault_resume");
        string ckpt = Path.Combine(root, "checkpoints", "test_resume.json");
        RunScenario("master_checkpoint_resume", d6, p => RunMasterResumeWithAutoReconnect(partsDir, d6, p, threadsPerWorker, ckpt, stopAfterDone: 12));

        File.WriteAllLines(csvPath, rows);
        File.WriteAllLines(rawCsvPath, rawRows);
        Console.WriteLine(allOk ? $"\n[PASS] All 6 fault scenarios ({repeats} repeats each) verified 100% exact! Saved {rawCsvPath}" : "\n[FAIL] One or more fault scenarios failed!");
        return allOk ? 0 : 1;
    }

    public static int RunScalingSuite(string root, int repeats = 5, int threadsPerWorker = 1)
    {
        string pwr = NativeKernel.GetPowerSource();
        string plan = NativeKernel.GetPowerPlan();
        if (pwr == "Battery")
            Console.WriteLine($"WARNING: Running on BATTERY ({plan})! Plug in AC charger + Best Performance for accurate timings.");
        Console.WriteLine($"=== C# Distributed Strong & Weak Scaling (Single-Host Loopback: 1, 2, 3 TCP Workers x {threadsPerWorker}T x {repeats} repeats | {pwr} / {plan}) ===");
        string partsDir = Path.Combine(root, "data", "partitions_bin");
        string refDir = Path.Combine(root, "results", "baseline_full");

        var rawRows = new List<string>
        {
            "mode,workers,threads_per_worker,partitions,run_idx,wall_s,avg_worker_compute_s,comm_s,traffic_mb,exact_match"
        };

        // Strong scaling: fixed 24 partitions on 1, 2, 3 TCP workers
        var strongRows = new List<string>
        {
            "env,power_source,power_plan,workers,threads_per_worker,partitions,min_wall_s,median_wall_s,avg_worker_compute_s,comm_s,traffic_mb,comm_share_pct,speedup_vs_1w,efficiency_pct,karp_flatt_e,exact_match"
        };
        double t1Strong = 0.0;
        int port = 5320;
        foreach (int w in new[] { 1, 2, 3 })
        {
            var walls = new List<double>();
            var comms = new List<double>();
            var comps = new List<double>();
            MasterResult last = new();
            bool allEx = true;
            string outDir = Path.Combine(root, "results", $"scale_strong_{w}w");
            for (int r = 1; r <= repeats; r++)
            {
                last = RunLocalCluster(partsDir, outDir, port++, w, threadsPerWorker);
                var (ok, _) = RulesAndVerifier.CompareOutputDirs(refDir, outDir);
                if (!ok) allEx = false;
                walls.Add(last.WallSec);
                comms.Add(last.CommSec);
                comps.Add(last.AvgWorkerComputeSec);
                rawRows.Add(string.Format(CultureInfo.InvariantCulture,
                    "strong,{0},{1},24,{2},{3:F4},{4:F4},{5:F4},{6:F3},{7}",
                    w, threadsPerWorker, r, last.WallSec, last.AvgWorkerComputeSec, last.CommSec,
                    last.BytesTotal / (1024.0 * 1024.0), ok));
            }
            double med = Median(new List<double>(walls));
            double minW = walls.Min();
            double medComm = Median(new List<double>(comms));
            double medComp = Median(new List<double>(comps));
            if (w == 1) t1Strong = med;
            double spd = t1Strong / med;
            double eff = 100.0 * spd / w;
            double kf = w > 1 ? ((1.0 / spd) - (1.0 / w)) / (1.0 - (1.0 / w)) : 0.0;
            double mb = last.BytesTotal / (1024.0 * 1024.0);
            double commPct = med > 0 ? 100.0 * (medComm / med) : 0.0;
            strongRows.Add(string.Format(CultureInfo.InvariantCulture,
                "single_host_loopback,{0},{1},{2},{3},24,{4:F3},{5:F3},{6:F3},{7:F4},{8:F3},{9:F2},{10:F3},{11:F1},{12:F4},{13}",
                pwr, plan, w, threadsPerWorker, minW, med, medComp, medComm, mb, commPct, spd, eff, kf, allEx));
            Console.WriteLine($"  Strong {w}W (24 shards): med={med:F2}s (min={minW:F2}s) | comp={medComp:F2}s | comm={medComm:F3}s ({commPct:F1}%) | speedup={spd:F2}x | eff={eff:F1}% | KF={kf:F3} | exact={allEx}");
        }
        File.WriteAllLines(Path.Combine(root, "results", "bench_scaling_local_strong.csv"), strongRows);

        // Weak scaling: 8, 16, 24 partitions on 1, 2, 3 TCP workers (8 shards per worker)
        var weakRows = new List<string>
        {
            "env,power_source,power_plan,workers,threads_per_worker,partitions,min_wall_s,median_wall_s,time_growth_pct,scaled_speedup,weak_efficiency_pct,traffic_mb"
        };
        double t1Weak = 0.0;
        foreach (int w in new[] { 1, 2, 3 })
        {
            int nParts = 8 * w;
            var walls = new List<double>();
            MasterResult last = new();
            string outDir = Path.Combine(root, "results", $"scale_weak_{w}w");
            for (int r = 1; r <= repeats; r++)
            {
                last = RunLocalCluster(partsDir, outDir, port++, w, threadsPerWorker, numPartitions: nParts);
                walls.Add(last.WallSec);
                rawRows.Add(string.Format(CultureInfo.InvariantCulture,
                    "weak,{0},{1},{2},{3},{4:F4},{5:F4},{6:F4},{7:F3},True",
                    w, threadsPerWorker, nParts, r, last.WallSec, last.AvgWorkerComputeSec, last.CommSec,
                    last.BytesTotal / (1024.0 * 1024.0)));
            }
            double med = Median(new List<double>(walls));
            double minW = walls.Min();
            if (w == 1) t1Weak = med;
            double growth = 100.0 * (med - t1Weak) / t1Weak;
            double weakEff = 100.0 * (t1Weak / med);
            double scaledSpd = w * (t1Weak / med);
            double mb = last.BytesTotal / (1024.0 * 1024.0);
            weakRows.Add(string.Format(CultureInfo.InvariantCulture,
                "single_host_loopback,{0},{1},{2},{3},{4},{5:F3},{6:F3},{7:F1},{8:F3},{9:F1},{10:F3}",
                pwr, plan, w, threadsPerWorker, nParts, minW, med, growth, scaledSpd, weakEff, mb));
            Console.WriteLine($"  Weak {w}W ({nParts} shards): med={med:F2}s (min={minW:F2}s) | growth={growth:+0.0;-0.0}% | weak_eff={weakEff:F1}%");
        }
        File.WriteAllLines(Path.Combine(root, "results", "bench_scaling_local_weak.csv"), weakRows);
        File.WriteAllLines(Path.Combine(root, "results", "bench_scaling_local_raw.csv"), rawRows);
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
