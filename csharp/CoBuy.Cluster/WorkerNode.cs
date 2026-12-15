using System.Diagnostics;
using System.Net.Sockets;
using CoBuy.Common;

namespace CoBuy.Cluster;

public sealed class WorkerNode
{
    public static void Run(
        string masterHost, int masterPort, string workerId, string partitionsDir,
        int threads, string schedule = "dynamic", int chunkSize = 1024,
        double demoDelaySec = 0.0, int failAfterTasks = 0,
        int delayOnTaskNum = 0, double delaySec = 0.0, bool verbose = true)
    {
        NativeKernel.EnsureInitialized();
        if (string.IsNullOrEmpty(workerId))
            workerId = $"{Environment.MachineName}-{Environment.ProcessId}";

        void Log(string msg)
        {
            if (verbose) Console.WriteLine($"[Worker {workerId}] {msg}");
        }

        TcpClient? client = null;
        for (int attempt = 0; attempt < 30; attempt++)
        {
            try
            {
                client = new TcpClient();
                client.NoDelay = true;
                client.Connect(masterHost, masterPort);
                break;
            }
            catch
            {
                client?.Dispose();
                client = null;
                Thread.Sleep(200);
            }
        }
        if (client == null)
        {
            Log($"ERROR: Could not connect to master {masterHost}:{masterPort}");
            return;
        }

        using var mainClient = client;
        using var stream = mainClient.GetStream();
        using var hbCts = new CancellationTokenSource();
        var pauseHb = new ManualResetEventSlim(true); // signaled = heartbeats enabled

        // 1. Register
        Protocol.SendJson(stream, new
        {
            type = "REGISTER",
            worker_id = workerId,
            hostname = Environment.MachineName,
            threads,
            physical_cores = Math.Max(1, Environment.ProcessorCount / 2),
        });
        Protocol.RecvJson(stream);
        Log($"Registered with {masterHost}:{masterPort} ({threads} OpenMP threads)");

        // Background heartbeat sender on separate TCP connection (matches Part 1 design)
        var hbTask = Task.Run(() =>
        {
            try
            {
                using var hbClient = new TcpClient();
                hbClient.Connect(masterHost, masterPort);
                using var hbStream = hbClient.GetStream();
                while (!hbCts.IsCancellationRequested)
                {
                    pauseHb.Wait(hbCts.Token);
                    Protocol.SendJson(hbStream, new { type = "HEARTBEAT", worker_id = workerId });
                    Protocol.RecvJson(hbStream);
                    hbCts.Token.WaitHandle.WaitOne(TimeSpan.FromSeconds(Protocol.HeartbeatIntervalSec));
                }
            }
            catch { /* exits cleanly on stop */ }
        });

        var partCache = new Dictionary<int, PartitionData>();
        int[] candSingles = Array.Empty<int>();
        int[] candItems = Array.Empty<int>();
        int[] candPairFlat = Array.Empty<int>();
        int numCandPairs = 0;
        int tasksDone = 0;

        try
        {
            while (true)
            {
                Protocol.SendJson(stream, new { type = "GET_TASK", worker_id = workerId });
                var (msg, _, _) = Protocol.RecvJson(stream);
                if (msg == null) break;

                string mtype = msg["type"]?.GetValue<string>() ?? "";
                if (mtype == "DONE")
                {
                    Log($"Received DONE after {tasksDone} tasks.");
                    break;
                }
                if (mtype == "WAIT")
                {
                    int ms = (int)((msg["sleep_s"]?.GetValue<double>() ?? 0.12) * 1000);
                    Thread.Sleep(Math.Max(20, ms));
                    continue;
                }
                if (mtype == "CANDIDATES")
                {
                    candSingles = msg["cand_singles"]!.AsArray().Select(x => x!.GetValue<int>()).ToArray();
                    var rawPairs = msg["cand_pairs"]!.AsArray();
                    numCandPairs = rawPairs.Count;
                    var itemSet = new SortedSet<int>();
                    var pairList = new List<(int A, int B)>(numCandPairs);
                    foreach (var p in rawPairs)
                    {
                        var arr = p!.AsArray();
                        int a = arr[0]!.GetValue<int>(), b = arr[1]!.GetValue<int>();
                        pairList.Add((a, b));
                        itemSet.Add(a);
                        itemSet.Add(b);
                    }
                    candItems = itemSet.ToArray();
                    var idToIdx = new Dictionary<int, int>(candItems.Length);
                    for (int i = 0; i < candItems.Length; i++) idToIdx[candItems[i]] = i;
                    candPairFlat = new int[numCandPairs * 2];
                    for (int i = 0; i < numCandPairs; i++)
                    {
                        candPairFlat[2 * i] = idToIdx[pairList[i].A];
                        candPairFlat[2 * i + 1] = idToIdx[pairList[i].B];
                    }
                    Log($"Cached CANDIDATES: {candSingles.Length:N0} items, {numCandPairs:N0} pairs");
                    continue;
                }
                if (mtype == "TASK")
                {
                    string taskId = msg["task_id"]!.GetValue<string>();
                    int passNum = msg["pass_num"]!.GetValue<int>();
                    int partId = msg["partition_id"]!.GetValue<int>();
                    int localMin = msg["local_min_count"]!.GetValue<int>();
                    int basketCap = msg["basket_cap"]?.GetValue<int>() ?? 0;

                    if (failAfterTasks > 0 && tasksDone >= failAfterTasks)
                    {
                        Log($"SIMULATED CRASH before finishing {taskId}!");
                        hbCts.Cancel();
                        return;
                    }

                    if (!partCache.TryGetValue(partId, out var pd))
                    {
                        pd = PartitionReader.LoadPartition(Path.Combine(partitionsDir, $"part_{partId:D2}.bin"), basketCap);
                        partCache[partId] = pd;
                    }

                    if (delayOnTaskNum > 0 && (tasksDone + 1) == delayOnTaskNum && delaySec > 0)
                    {
                        Log($"SIMULATED PAUSE on {taskId} for {delaySec:F1}s (pausing heartbeats)...");
                        pauseHb.Reset();
                        Thread.Sleep((int)(delaySec * 1000));
                        pauseHb.Set();
                        Log($"Resumed after pause; sending late result for {taskId}");
                    }

                    if (demoDelaySec > 0)
                        Thread.Sleep((int)(demoDelaySec * 1000));

                    var sw = Stopwatch.StartNew();
                    if (passNum == 1)
                    {
                        var sc = new Dictionary<int, int>(65536);
                        foreach (int pid in pd.Items)
                            sc[pid] = sc.GetValueOrDefault(pid) + 1;
                        var localFreqIds = sc.Where(kv => kv.Value >= localMin).Select(kv => kv.Key).OrderBy(x => x).ToArray();
                        var (tri, _, _, _) = NativeKernel.CountPairsOmp(pd, localFreqIds, threads, schedule, chunkSize);
                        var localPairs = NativeKernel.DecodeFrequentPairs(tri, localFreqIds, localMin);
                        sw.Stop();

                        Protocol.SendJson(stream, new
                        {
                            type = "RESULT",
                            worker_id = workerId,
                            task_id = taskId,
                            pass_num = 1,
                            partition_id = partId,
                            local_freq_items = localFreqIds,
                            local_freq_pairs = localPairs.Select(p => new[] { p.A, p.B }).ToList(),
                            compute_s = Math.Round(sw.Elapsed.TotalSeconds, 5),
                        });
                    }
                    else
                    {
                        // Count candidate singles
                        var singleIdx = new Dictionary<int, int>(candSingles.Length);
                        for (int i = 0; i < candSingles.Length; i++) singleIdx[candSingles[i]] = i;
                        var singleCounts = new int[candSingles.Length];
                        foreach (int pid in pd.Items)
                        {
                            if (singleIdx.TryGetValue(pid, out int idx))
                                singleCounts[idx]++;
                        }

                        // Count candidate pairs via C++ OpenMP DLL
                        var (pairCounts, _) = NativeKernel.CountCandidatesOmp(pd, candItems, candPairFlat, numCandPairs, threads);
                        sw.Stop();

                        Protocol.SendJson(stream, new
                        {
                            type = "RESULT",
                            worker_id = workerId,
                            task_id = taskId,
                            pass_num = 2,
                            partition_id = partId,
                            single_counts = singleCounts,
                            pair_counts = pairCounts,
                            compute_s = Math.Round(sw.Elapsed.TotalSeconds, 5),
                        });
                    }

                    Protocol.RecvJson(stream); // RES_ACK
                    tasksDone++;
                }
            }
        }
        catch (IOException) { /* master stopped or restarted cleanly */ }
        catch (System.Net.Sockets.SocketException) { /* master stopped or restarted cleanly */ }
        finally
        {
            hbCts.Cancel();
            try { hbTask.Wait(300); } catch { }
        }
    }
}
