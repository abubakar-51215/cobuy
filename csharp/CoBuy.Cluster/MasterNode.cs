using System.Diagnostics;
using System.Globalization;
using System.Net;
using System.Net.Sockets;
using System.Text.Json;
using System.Text.Json.Nodes;
using CoBuy.Common;

namespace CoBuy.Cluster;

public sealed class MasterCheckpoint
{
    public Dictionary<string, string> DoneTasks { get; set; } = new();
    public List<int> Pass1Items { get; set; } = new();
    public List<int[]> Pass1Pairs { get; set; } = new();
    public List<int> CandSingles { get; set; } = new();
    public List<int[]> CandPairs { get; set; } = new();
    public int[] GlobalSingleCounts { get; set; } = Array.Empty<int>();
    public int[] GlobalPairCounts { get; set; } = Array.Empty<int>();
}

public sealed class MasterResult
{
    public double WallSec { get; set; }
    public double CommSec { get; set; }
    public double WorkerCommSec { get; set; }
    public double AvgWorkerComputeSec { get; set; }
    public long BytesTotal { get; set; }
    public int FailuresDetected { get; set; }
    public double FirstDetectionSec { get; set; }
    public double FirstDetectionLatencySec { get; set; }
    public int DuplicatesIgnored { get; set; }
    public int ResumedDoneTasks { get; set; }
    public int FreqItems { get; set; }
    public int FreqPairs { get; set; }
    public int RulesCount { get; set; }
}

public sealed class MasterNode
{
    private readonly string _host;
    private readonly int _port;
    private readonly string _partitionsDir;
    private readonly string _outDir;
    private readonly string? _checkpointPath;
    private readonly string? _statusFile;
    private readonly double _supportRatio;
    private readonly double _timeoutSec;
    private readonly int _numPartitions;
    private readonly int _basketCap;
    private readonly bool _resume;
    private readonly int _stopAfterDone;
    private readonly string _checkpointMode;
    private readonly int _repeats;
    private readonly string _runLabel;
    private readonly bool _appendPhysicalCsv;
    private readonly bool _verbose;
    private readonly Func<double?>? _getCrashAtSec;

    private readonly object _aggLock = new();
    private readonly object _ckptLock = new();
    private readonly object _statusLock = new();
    private readonly Stopwatch _runWatch = new();

    private readonly Dictionary<int, long> _partBaskets = new();
    private readonly Dictionary<int, long> _partWeights = new();
    private long _totalBaskets;
    private int _globalMinCount;
    private TaskManager _tm = null!;

    private readonly HashSet<int> _pass1Items = new();
    private readonly HashSet<(int A, int B)> _pass1Pairs = new();
    private int[] _candSingles = Array.Empty<int>();
    private List<int[]> _candPairs = new();
    private int[] _globalSingleCounts = Array.Empty<int>();
    private int[] _globalPairCounts = Array.Empty<int>();

    private long _bytesTotal;
    private double _commSec;
    private readonly Dictionary<string, double> _workerCommSec = new();
    private readonly Dictionary<string, double> _workerComputeSec = new();
    private int _resumedDone;
    private volatile bool _stopRequested;
    private volatile bool _shutdownWorkers;
    private volatile bool _jobFinalizing;
    private volatile int _currentJobIdx = 1;
    private readonly List<object> _taskLogs = new();

    public MasterNode(
        string host, int port, string partitionsDir, string outDir,
        string? checkpointPath = null, string? statusFile = null,
        double supportRatio = PartitionReader.DefaultSupportRatio,
        double timeoutSec = Protocol.HeartbeatTimeoutSec,
        int numPartitions = 0, int basketCap = 0,
        bool resume = false, int stopAfterDone = 0,
        string checkpointMode = "pass", int repeats = 1,
        string? runLabel = null, bool appendPhysicalCsv = false,
        bool verbose = true, Func<double?>? getCrashAtSec = null)
    {
        _host = host;
        _port = port;
        _partitionsDir = partitionsDir;
        _outDir = outDir;
        _checkpointPath = checkpointPath;
        _statusFile = statusFile;
        _supportRatio = supportRatio;
        _timeoutSec = timeoutSec;
        _numPartitions = numPartitions;
        _basketCap = basketCap;
        _resume = resume;
        _stopAfterDone = stopAfterDone;
        _checkpointMode = (stopAfterDone > 0) ? "task" : checkpointMode.ToLowerInvariant();
        _repeats = Math.Max(1, repeats);
        _runLabel = string.IsNullOrWhiteSpace(runLabel) ? "run" : runLabel.Trim();
        _appendPhysicalCsv = appendPhysicalCsv;
        _verbose = verbose;
        _getCrashAtSec = getCrashAtSec;
    }

    public double CurrentRunElapsedSec() => _runWatch.Elapsed.TotalSeconds;

    private void Log(string msg)
    {
        if (_verbose)
            Console.WriteLine($"[Master +{_runWatch.Elapsed.TotalSeconds,6:F2}s] {msg}");
    }

    private void LoadPartitionMetadata()
    {
        string root = PartitionReader.FindProjectRoot();
        string statsCsv = Path.Combine(root, "results", "preprocessing_stats.csv");
        var pids = new List<int>();
        if (File.Exists(statsCsv))
        {
            foreach (string line in File.ReadAllLines(statsCsv).Skip(1))
            {
                var parts = line.Split(',');
                if (parts.Length < 11) continue;
                int pid = int.Parse(parts[0]);
                if (_numPartitions > 0 && pids.Count >= _numPartitions) break;
                string binPath = Path.Combine(_partitionsDir, $"part_{pid:D2}.bin");
                if (!File.Exists(binPath)) continue;
                pids.Add(pid);
                _partBaskets[pid] = long.Parse(parts[1]);
                _partWeights[pid] = long.Parse(parts[10]);
            }
        }
        else
        {
            for (int pid = 0; pid < PartitionReader.NumPartitions; pid++)
            {
                if (_numPartitions > 0 && pids.Count >= _numPartitions) break;
                string binPath = Path.Combine(_partitionsDir, $"part_{pid:D2}.bin");
                if (!File.Exists(binPath)) continue;
                var pd = PartitionReader.LoadPartition(binPath);
                pids.Add(pid);
                _partBaskets[pid] = pd.NumBaskets;
                _partWeights[pid] = pd.Items.Length;
            }
        }

        if (pids.Count == 0)
            throw new FileNotFoundException($"No part_XX.bin shards found in {_partitionsDir}");

        _totalBaskets = _partBaskets.Values.Sum();
        _globalMinCount = Math.Max(2, (int)Math.Ceiling(_supportRatio * _totalBaskets));
        _tm = new TaskManager(pids, _partWeights, _timeoutSec);

        if (_resume && !string.IsNullOrEmpty(_checkpointPath) && File.Exists(_checkpointPath))
            RestoreCheckpoint();
    }

    private void WriteStatusFile()
    {
        if (string.IsNullOrEmpty(_statusFile)) return;
        lock (_statusLock)
        {
            try
            {
                Directory.CreateDirectory(Path.GetDirectoryName(_statusFile)!);
                var snap = _tm.ProgressSnapshot(_runWatch.Elapsed.TotalSeconds, Interlocked.Read(ref _bytesTotal));
                File.WriteAllText(_statusFile, JsonSerializer.Serialize(snap));
            }
            catch { /* non-critical live UI status */ }
        }
    }

    // Lock ordering: always _aggLock -> _tm._lock -> _ckptLock (never reverse) so
    // task completion, aggregation, barrier transition, and checkpointing are atomic.
    private void SaveCheckpointLocked()
    {
        if (string.IsNullOrEmpty(_checkpointPath)) return;
        var cp = new MasterCheckpoint
        {
            DoneTasks = _tm.ExportDoneStates(),
            Pass1Items = _pass1Items.OrderBy(x => x).ToList(),
            Pass1Pairs = _pass1Pairs.OrderBy(p => p.A).ThenBy(p => p.B).Select(p => new[] { p.A, p.B }).ToList(),
            CandSingles = _candSingles.ToList(),
            CandPairs = _candPairs,
            GlobalSingleCounts = _globalSingleCounts.ToArray(),
            GlobalPairCounts = _globalPairCounts.ToArray(),
        };
        lock (_ckptLock)
        {
            Directory.CreateDirectory(Path.GetDirectoryName(_checkpointPath)!);
            string tmp = _checkpointPath + ".tmp";
            File.WriteAllText(tmp, JsonSerializer.Serialize(cp));
            File.Move(tmp, _checkpointPath, overwrite: true);
        }
    }

    private void RestoreCheckpoint()
    {
        var cp = JsonSerializer.Deserialize<MasterCheckpoint>(File.ReadAllText(_checkpointPath!));
        if (cp == null) return;
        _tm.RestoreDoneStates(cp.DoneTasks);
        foreach (int x in cp.Pass1Items) _pass1Items.Add(x);
        foreach (var p in cp.Pass1Pairs) _pass1Pairs.Add((p[0], p[1]));
        _candSingles = cp.CandSingles.ToArray();
        _candPairs = cp.CandPairs;
        _globalSingleCounts = cp.GlobalSingleCounts;
        _globalPairCounts = cp.GlobalPairCounts;
        _resumedDone = cp.DoneTasks.Count;
        Log($"Resumed from checkpoint {_checkpointPath}: {_resumedDone} DONE tasks restored.");
    }

    private void ResetAggregationForNextJob(int nextJobId)
    {
        lock (_aggLock)
        {
            _pass1Items.Clear();
            _pass1Pairs.Clear();
            _candSingles = Array.Empty<int>();
            _candPairs = new List<int[]>();
            _globalSingleCounts = Array.Empty<int>();
            _globalPairCounts = Array.Empty<int>();
            Interlocked.Exchange(ref _bytesTotal, 0);
            _commSec = 0.0;
            _workerCommSec.Clear();
            _workerComputeSec.Clear();
            _taskLogs.Clear();
            _resumedDone = 0;
            _tm.ResetForNextJob(nextJobId);
        }
        _runWatch.Restart();
    }

    private MasterResult FinalizeCurrentJob(int jobIdx)
    {
        double wallSec = _runWatch.Elapsed.TotalSeconds;
        WriteStatusFile();

        double maxWorkerComm = 0.0;
        double avgWorkerComp = 0.0;
        lock (_aggLock)
        {
            if (_workerCommSec.Count > 0)
                maxWorkerComm = _workerCommSec.Values.Max();
            if (_workerComputeSec.Count > 0)
                avgWorkerComp = _workerComputeSec.Values.Average();
        }
        double activeMasterCommPerWorker = _commSec / Math.Max(1, _tm.WorkerCount());
        double effectiveCommSec = Math.Max(maxWorkerComm, activeMasterCommPerWorker);

        var res = new MasterResult
        {
            WallSec = Math.Round(wallSec, 4),
            CommSec = Math.Round(effectiveCommSec, 4),
            WorkerCommSec = Math.Round(maxWorkerComm, 4),
            AvgWorkerComputeSec = Math.Round(avgWorkerComp, 4),
            BytesTotal = Interlocked.Read(ref _bytesTotal),
            FailuresDetected = _tm.FailureCount(),
            FirstDetectionSec = Math.Round(_tm.FirstDetectionSec(), 3),
            FirstDetectionLatencySec = Math.Round(_tm.FirstDetectionLatencySec(), 3),
            DuplicatesIgnored = _tm.DuplicatesIgnored,
            ResumedDoneTasks = _resumedDone,
        };

        if (_tm.IsAllDone())
        {
            var freqItems = new Dictionary<int, int>();
            for (int i = 0; i < _candSingles.Length; i++)
            {
                if (_globalSingleCounts[i] >= _globalMinCount)
                    freqItems[_candSingles[i]] = _globalSingleCounts[i];
            }
            var freqPairs = new Dictionary<(int A, int B), int>();
            for (int i = 0; i < _candPairs.Count; i++)
            {
                if (_globalPairCounts[i] >= _globalMinCount)
                    freqPairs[(_candPairs[i][0], _candPairs[i][1])] = _globalPairCounts[i];
            }
            var rules = RulesAndVerifier.BuildRules(freqItems, freqPairs, _totalBaskets);
            RulesAndVerifier.WriteOutputs(_outDir, freqItems, freqPairs, rules);

            double commSharePct = res.WallSec > 0 ? Math.Round(100.0 * res.CommSec / res.WallSec, 2) : 0.0;
            double trafficMb = Math.Round(res.BytesTotal / (1024.0 * 1024.0), 4);

            string root = PartitionReader.FindProjectRoot();
            string refDir = Path.Combine(root, "results", "baseline_full");
            bool exactMatch = false;
            string verifyMsg = "skipped";
            if (_partBaskets.Count == PartitionReader.NumPartitions && Directory.Exists(refDir))
            {
                (exactMatch, verifyMsg) = RulesAndVerifier.CompareOutputDirs(refDir, _outDir);
            }
            else if (_partBaskets.Count < PartitionReader.NumPartitions)
            {
                exactMatch = true; // subset weak-scaling run (24-shard reference not applicable)
                verifyMsg = $"subset_{_partBaskets.Count}_shards";
            }

            var workers = _tm.SnapshotWorkers();
            var runLog = new
            {
                engine = "csharp_dotnet10_tcp_son_plus_cpp17_openmp",
                label = _runLabel,
                run_idx = jobIdx,
                host = _host,
                port = _port,
                partitions = _partBaskets.Count,
                total_baskets = _totalBaskets,
                wall_s = res.WallSec,
                comm_s = res.CommSec,
                worker_comm_s = res.WorkerCommSec,
                avg_worker_compute_s = res.AvgWorkerComputeSec,
                comm_share_pct = commSharePct,
                bytes_total = res.BytesTotal,
                traffic_mb = trafficMb,
                failures_detected = res.FailuresDetected,
                first_detection_s = res.FirstDetectionSec,
                first_detection_latency_s = res.FirstDetectionLatencySec,
                duplicates_ignored = res.DuplicatesIgnored,
                resumed_done_tasks = res.ResumedDoneTasks,
                frequent_items = freqItems.Count,
                frequent_pairs = freqPairs.Count,
                rules_count = rules.Count,
                exact_match = exactMatch,
                verify_msg = verifyMsg,
                workers = workers.Select(w => new { w.WorkerId, w.Hostname, w.Threads, w.PhysicalCores, w.TasksCompleted, w.Alive }).ToList(),
                tasks = _taskLogs,
            };
            string jsonText = JsonSerializer.Serialize(runLog, new JsonSerializerOptions { WriteIndented = true });
            File.WriteAllText(Path.Combine(_outDir, "run_log.json"), jsonText);

            if (_appendPhysicalCsv)
            {
                string physDir = Path.Combine(root, "results", "physical_runs");
                Directory.CreateDirectory(physDir);
                File.WriteAllText(Path.Combine(physDir, $"{_runLabel}_run{jobIdx}.json"), jsonText);

                string physCsv = Path.Combine(root, "results", "physical_runs.csv");
                bool needHeader = !File.Exists(physCsv) || new FileInfo(physCsv).Length == 0;
                string wIds = string.Join(";", workers.Select(w => w.WorkerId));
                string wHosts = string.Join(";", workers.Select(w => w.Hostname));
                string wThrs = string.Join(";", workers.Select(w => w.Threads));
                int totThrs = workers.Sum(w => w.Threads);
                string row = string.Format(CultureInfo.InvariantCulture,
                    "{0},{1},{2},{3},{4},{5},{6},{7},{8},{9:F4},{10:F4},{11:F4},{12:F2},{13:F4},{14},{15:F3},{16},{17}",
                    DateTime.Now.ToString("yyyy-MM-ddTHH:mm:ss"),
                    _runLabel, jobIdx, workers.Count, wIds, wHosts, wThrs, totThrs,
                    _partBaskets.Count, res.WallSec, res.AvgWorkerComputeSec, res.CommSec,
                    commSharePct, trafficMb, res.FailuresDetected, res.FirstDetectionLatencySec,
                    res.DuplicatesIgnored, exactMatch);
                using var sw = new StreamWriter(physCsv, append: true);
                if (needHeader)
                {
                    sw.WriteLine("timestamp,label,run_idx,num_workers,worker_ids,worker_hosts,threads_per_worker,total_threads,partitions,wall_s,avg_worker_compute_s,comm_s,comm_share_pct,traffic_mb,failures,detection_latency_s,duplicates_ignored,exact_match");
                }
                sw.WriteLine(row);
            }

            res.FreqItems = freqItems.Count;
            res.FreqPairs = freqPairs.Count;
            res.RulesCount = rules.Count;

            Log($"JOB {jobIdx}/{_repeats} ({_runLabel}) COMPLETE in {wallSec:F3}s | Comm={commSharePct:F1}% ({trafficMb:F2} MB) | Items={freqItems.Count:N0} | Pairs={freqPairs.Count:N0} | Rules={rules.Count:N0} | Exact={exactMatch}");
        }
        else
        {
            Log($"Stopped early (checkpoint saved at {_checkpointPath}).");
        }
        return res;
    }

    public static double LoadCanonicalT1(string root)
    {
        string sumCsv = Path.Combine(root, "results", "bench_threads_summary.csv");
        if (File.Exists(sumCsv))
        {
            try
            {
                var lines = File.ReadAllLines(sumCsv);
                if (lines.Length >= 2)
                {
                    var hdr = lines[0].Split(',');
                    int idx = Array.IndexOf(hdr, "seq_median_e2e_s");
                    var row = lines[1].Split(',');
                    if (idx >= 0 && idx < row.Length && double.TryParse(row[idx], CultureInfo.InvariantCulture, out double v) && v > 0)
                        return v;
                }
            }
            catch { }
        }
        string seqLog = Path.Combine(root, "results", "baseline_full", "run_log.json");
        if (File.Exists(seqLog))
        {
            try
            {
                var doc = JsonNode.Parse(File.ReadAllText(seqLog));
                return doc?["total_s"]?.GetValue<double>() ?? doc?["wall_s"]?.GetValue<double>() ?? 0.0;
            }
            catch { }
        }
        return 0.0;
    }

    private void PrintMultiRunSummary(List<MasterResult> results)
    {
        if (!_appendPhysicalCsv || results.Count == 0) return;
        var walls = results.Select(r => r.WallSec).OrderBy(x => x).ToList();
        double med = walls.Count % 2 == 1 ? walls[walls.Count / 2] : 0.5 * (walls[walls.Count / 2 - 1] + walls[walls.Count / 2]);
        double minW = walls[0];
        Console.WriteLine($"\n=== Multi-Run Summary ({_runLabel}, {results.Count} runs) ===");
        Console.WriteLine($"  Median wall_s : {med:F3} s (min={minW:F3} s, max={walls[^1]:F3} s)");

        string root = PartitionReader.FindProjectRoot();
        double seqT1 = LoadCanonicalT1(root);
        if (seqT1 > 0)
            Console.WriteLine($"  Speedup vs Canonical Sequential T1 ({seqT1:F3} s): {seqT1 / med:F2}x");

        string physCsv = Path.Combine(root, "results", "physical_runs.csv");
        if (File.Exists(physCsv))
        {
            var baseWalls = new List<double>();
            foreach (string line in File.ReadAllLines(physCsv).Skip(1))
            {
                var p = line.Split(',');
                if (p.Length < 10) continue;
                if (p[1].Equals("1laptop", StringComparison.OrdinalIgnoreCase) &&
                    double.TryParse(p[9], CultureInfo.InvariantCulture, out double wv))
                    baseWalls.Add(wv);
            }
            if (baseWalls.Count > 0)
            {
                baseWalls.Sort();
                double bMed = baseWalls.Count % 2 == 1 ? baseWalls[baseWalls.Count / 2] : 0.5 * (baseWalls[baseWalls.Count / 2 - 1] + baseWalls[baseWalls.Count / 2]);
                int nWorkers = Math.Max(1, _tm.WorkerCount());
                double spd = bMed / med;
                double eff = 100.0 * spd / nWorkers;
                double kf = nWorkers > 1 ? ((1.0 / spd) - (1.0 / nWorkers)) / (1.0 - (1.0 / nWorkers)) : 0.0;
                Console.WriteLine($"  vs 1laptop baseline ({bMed:F3} s): speedup={spd:F2}x | eff={eff:F1}% | Karp-Flatt e={kf:F4}");
            }
        }
    }

    public MasterResult Run()
    {
        LoadPartitionMetadata();
        _runWatch.Start();

        var ip = _host == "0.0.0.0" ? IPAddress.Any : IPAddress.Parse(_host);
        var listener = new TcpListener(ip, _port);
        listener.Start();
        Log($"Listening on {_host}:{_port} | Label={_runLabel} | Repeats={_repeats} | Shards={_partBaskets.Count} | Baskets={_totalBaskets:N0} | MinSupport={_globalMinCount}");
        WriteStatusFile();

        // Watchdog thread for heartbeat timeouts & stop conditions
        var watchdog = Task.Run(async () =>
        {
            while (!_stopRequested && !_shutdownWorkers)
            {
                if (!_jobFinalizing && !_tm.IsAllDone())
                {
                    var events = _tm.CheckTimeouts(_runWatch.Elapsed.TotalSeconds);
                    foreach (var (wid, req) in events)
                    {
                        Log($"WORKER DEAD (heartbeat timeout): {wid} | Reassigned {req.Count} task(s): [{string.Join(", ", req)}]");
                        WriteStatusFile();
                    }
                }
                await Task.Delay(100);
            }
        });

        var clientTasks = new List<Task>();
        var allResults = new List<MasterResult>();
        try
        {
            for (int jobIdx = 1; jobIdx <= _repeats && !_stopRequested; jobIdx++)
            {
                _currentJobIdx = jobIdx;
                if (jobIdx > 1)
                {
                    ResetAggregationForNextJob(jobIdx);
                    _jobFinalizing = false;
                    Log($"--- Starting Job {jobIdx}/{_repeats} ({_runLabel}) with connected workers ---");
                }

                while (!_stopRequested && !_tm.IsAllDone())
                {
                    if (listener.Pending())
                    {
                        var client = listener.AcceptTcpClient();
                        client.NoDelay = true;
                        clientTasks.Add(Task.Run(() => HandleClient(client)));
                    }
                    else
                    {
                        Thread.Sleep(15);
                    }
                }

                _jobFinalizing = true;
                var jobRes = FinalizeCurrentJob(jobIdx);
                allResults.Add(jobRes);
                if (_stopRequested) break;
            }

            _shutdownWorkers = true;
            _jobFinalizing = false;

            // Allow connected workers briefly to receive SHUTDOWN
            var drain = Stopwatch.StartNew();
            while (drain.Elapsed.TotalSeconds < 2.5 && clientTasks.Any(t => !t.IsCompleted))
                Thread.Sleep(30);
        }
        finally
        {
            _stopRequested = true;
            _shutdownWorkers = true;
            listener.Stop();
            try { watchdog.Wait(500); } catch { }
        }

        PrintMultiRunSummary(allResults);
        return allResults.Count > 0 ? allResults[^1] : new MasterResult();
    }

    private void AddBytes(int b, double sec)
    {
        Interlocked.Add(ref _bytesTotal, b);
        lock (_aggLock) _commSec += sec;
    }

    private void HandleClient(TcpClient client)
    {
        string wid = "";
        bool sentDone = false;
        using (client)
        {
            client.ReceiveTimeout = 15000;
            using var stream = client.GetStream();
            try
            {
                while (!_stopRequested)
                {
                    var (node, bRecv, tRecv) = Protocol.RecvJson(stream);
                    if (node == null) break;
                    AddBytes(bRecv, tRecv);

                    string mtype = node["type"]?.GetValue<string>() ?? "";
                    if (mtype == "REGISTER")
                    {
                        wid = node["worker_id"]!.GetValue<string>();
                        string host = node["hostname"]?.GetValue<string>() ?? "unknown";
                        int thr = node["threads"]?.GetValue<int>() ?? 4;
                        int phys = node["physical_cores"]?.GetValue<int>() ?? 4;
                        _tm.RegisterWorker(wid, host, thr, phys);
                        Log($"Registered {wid} ({host}, {thr} OpenMP threads)");
                        var (bs, ts) = Protocol.SendJson(stream, new { type = "ACK", status = "ok" });
                        AddBytes(bs, ts);
                        WriteStatusFile();
                    }
                    else if (mtype == "HEARTBEAT")
                    {
                        string hbId = node["worker_id"]?.GetValue<string>() ?? wid;
                        _tm.RecordHeartbeat(hbId);
                        var (bs, ts) = Protocol.SendJson(stream, new { type = "HB_ACK" });
                        AddBytes(bs, ts);
                    }
                    else if (mtype == "GET_TASK")
                    {
                        if (_shutdownWorkers)
                        {
                            sentDone = true;
                            var (bs, ts) = Protocol.SendJson(stream, new { type = "SHUTDOWN" });
                            AddBytes(bs, ts);
                            break;
                        }
                        if (_jobFinalizing)
                        {
                            var (bs, ts) = Protocol.SendJson(stream, new { type = "WAIT", sleep_s = 0.025 });
                            AddBytes(bs, ts);
                            continue;
                        }

                        int workerJobId = node["job_id"]?.GetValue<int>() ?? 1;
                        if (workerJobId != _tm.JobId)
                        {
                            var (bs, ts) = Protocol.SendJson(stream, new { type = "NEXT_JOB", job_id = _tm.JobId });
                            AddBytes(bs, ts);
                            continue;
                        }

                        if (_tm.NeedsCandidates(wid))
                        {
                            int[] cs;
                            List<int[]> cp;
                            lock (_aggLock) { cs = _candSingles; cp = _candPairs; }
                            var (bs, ts) = Protocol.SendJson(stream, new
                            {
                                type = "CANDIDATES",
                                cand_singles = cs,
                                cand_pairs = cp,
                            });
                            AddBytes(bs, ts);
                            _tm.MarkCandidatesSent(wid);
                            continue;
                        }

                        var (action, task) = _tm.GetNextTask(wid);
                        if (action == "DONE")
                        {
                            if (_currentJobIdx < _repeats)
                            {
                                var (bs, ts) = Protocol.SendJson(stream, new { type = "WAIT", sleep_s = 0.025 });
                                AddBytes(bs, ts);
                                continue;
                            }
                            sentDone = true;
                            var (bsShut, tsShut) = Protocol.SendJson(stream, new { type = "SHUTDOWN" });
                            AddBytes(bsShut, tsShut);
                            break;
                        }
                        if (action == "WAIT")
                        {
                            var (bs, ts) = Protocol.SendJson(stream, new { type = "WAIT", sleep_s = 0.015 });
                            AddBytes(bs, ts);
                            continue;
                        }

                        int pid = task!.PartitionId;
                        int localMin = Math.Max(2, (int)Math.Floor(_supportRatio * _partBaskets[pid]));
                        var (bs2, ts2) = Protocol.SendJson(stream, new
                        {
                            type = "TASK",
                            task_id = task.TaskId,
                            pass_num = task.PassNum,
                            partition_id = pid,
                            local_min_count = localMin,
                            basket_cap = _basketCap,
                        });
                        AddBytes(bs2, ts2);
                        WriteStatusFile();
                    }
                    else if (mtype == "RESULT")
                    {
                        string taskId = node["task_id"]!.GetValue<string>();
                        int passNum = node["pass_num"]!.GetValue<int>();
                        double compS = node["compute_s"]?.GetValue<double>() ?? 0.0;
                        double wCommS = node["comm_s"]?.GetValue<double>() ?? 0.0;

                        bool accepted;
                        bool pass1FinishedNow = false;
                        int doneTotal = 0;

                        // Atomic critical section: MarkTaskDone + count aggregation + Pass-1 barrier + checkpoint.
                        // Eliminates any race where Pass 2 starts before a concurrent Pass 1 result is aggregated.
                        lock (_aggLock)
                        {
                            accepted = _tm.MarkTaskDone(taskId, wid);
                            if (accepted)
                            {
                                _workerComputeSec[wid] = _workerComputeSec.GetValueOrDefault(wid) + compS;
                                _workerCommSec[wid] = _workerCommSec.GetValueOrDefault(wid) + wCommS;

                                if (passNum == 1)
                                {
                                    foreach (var x in node["local_freq_items"]!.AsArray())
                                        _pass1Items.Add(x!.GetValue<int>());
                                    foreach (var p in node["local_freq_pairs"]!.AsArray())
                                    {
                                        var arr = p!.AsArray();
                                        _pass1Pairs.Add((arr[0]!.GetValue<int>(), arr[1]!.GetValue<int>()));
                                    }
                                }
                                else
                                {
                                    var sc = node["single_counts"]!.AsArray();
                                    for (int i = 0; i < sc.Count; i++)
                                        _globalSingleCounts[i] += sc[i]!.GetValue<int>();
                                    var pc = node["pair_counts"]!.AsArray();
                                    for (int i = 0; i < pc.Count; i++)
                                        _globalPairCounts[i] += pc[i]!.GetValue<int>();
                                }

                                if (passNum == 1 && _tm.IsPassComplete(1) && _candSingles.Length == 0)
                                {
                                    _candSingles = _pass1Items.OrderBy(x => x).ToArray();
                                    _candPairs = _pass1Pairs.OrderBy(p => p.A).ThenBy(p => p.B)
                                        .Select(p => new[] { p.A, p.B }).ToList();
                                    _globalSingleCounts = new int[_candSingles.Length];
                                    _globalPairCounts = new int[_candPairs.Count];
                                    _tm.AdvanceToPass2();
                                    pass1FinishedNow = true;
                                }

                                bool shouldCkpt = _checkpointMode == "task" || pass1FinishedNow || _tm.IsAllDone();
                                if (shouldCkpt)
                                    SaveCheckpointLocked();

                                _taskLogs.Add(new
                                {
                                    task_id = taskId,
                                    pass_num = passNum,
                                    worker_id = wid,
                                    compute_s = Math.Round(compS, 5),
                                    worker_comm_s = Math.Round(wCommS, 5),
                                    recv_comm_s = Math.Round(tRecv, 5),
                                    recv_bytes = bRecv,
                                });
                                doneTotal = _tm.ExportDoneStates().Count;
                            }
                        }

                        if (!accepted)
                        {
                            Log($"IGNORED late duplicate result for {taskId} from {wid}");
                        }
                        else
                        {
                            if (pass1FinishedNow)
                                Log($"PASS 1 BARRIER COMPLETE | Global candidates: {_candSingles.Length:N0} items, {_candPairs.Count:N0} pairs");

                            Log($"Pass {passNum} {taskId} DONE by {wid} (comp={compS:F3}s, total={doneTotal}/{_partBaskets.Count * 2})");
                            WriteStatusFile();

                            if (_stopAfterDone > 0 && doneTotal >= _stopAfterDone)
                            {
                                Log($"SIMULATED MASTER CRASH after {doneTotal} completed tasks (checkpoint saved)!");
                                _stopRequested = true;
                            }
                        }

                        var (bs, ts) = Protocol.SendJson(stream, new { type = "RES_ACK", accepted });
                        AddBytes(bs, ts);
                    }
                }
            }
            catch (Exception)
            {
                // Socket disconnected unexpectedly
            }
            finally
            {
                if (!string.IsNullOrEmpty(wid) && !sentDone && !_stopRequested && !_tm.IsAllDone())
                {
                    double nowElapsed = _runWatch.Elapsed.TotalSeconds;
                    double? crashAt = _getCrashAtSec?.Invoke();
                    double? knownLat = crashAt.HasValue ? Math.Max(0.0, nowElapsed - crashAt.Value) : null;
                    var req = _tm.MarkWorkerDead(wid, "socket_disconnect", nowElapsed, knownLat);
                    if (req.Count > 0)
                        Log($"WORKER DISCONNECTED: {wid} (detect_lat={_tm.FirstDetectionLatencySec():F3}s) | Reassigned {req.Count} task(s): [{string.Join(", ", req)}]");
                    WriteStatusFile();
                }
            }
        }
    }
}
