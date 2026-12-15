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
        bool crashMidCompute = true, double crashAtPct = 0.0,
        int delayOnTaskNum = 0, double delaySec = 0.0,
        double reconnectTimeoutSec = 60.0, bool verbose = true,
        Action? onSimulatedCrash = null)
    {
        NativeKernel.EnsureInitialized();
        int physCores = NativeKernel.GetPhysicalCores();
        if (string.IsNullOrEmpty(workerId))
            workerId = $"{Environment.MachineName}-{Environment.ProcessId}";

        void Log(string msg)
        {
            if (verbose) Console.WriteLine($"[Worker {workerId}] {msg}");
        }

        var partCache = new Dictionary<int, PartitionData>();
        var pass1Singles = new Dictionary<int, int>(65536);
        int[]? triScratch = null;
        int[] candSingles = Array.Empty<int>();
        var candSingleIdx = new Dictionary<int, int>();
        int[] candItems = Array.Empty<int>();
        int[] candPairFlat = Array.Empty<int>();
        int numCandPairs = 0;
        int tasksDone = 0;
        int currentJobId = 1;
        bool jobFinished = false;
        bool simulatedCrashTriggered = false;
        int reconnects = 0;

        // Outer auto-reconnect loop: if Master crashes and restarts (--resume),
        // workers automatically reconnect for up to reconnectTimeoutSec without manual restart.
        while (!jobFinished && !simulatedCrashTriggered)
        {
            TcpClient? client = null;
            var connectSw = Stopwatch.StartNew();
            while (connectSw.Elapsed.TotalSeconds < Math.Max(3.0, reconnectTimeoutSec))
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
                    Thread.Sleep(250);
                }
            }
            if (client == null)
            {
                Log($"ERROR: Could not connect to master {masterHost}:{masterPort} within {reconnectTimeoutSec:F0}s");
                return;
            }

            if (reconnects > 0)
                Log($"Reconnected to Master {masterHost}:{masterPort} (attempt #{reconnects})");

            using var mainClient = client;
            using var stream = mainClient.GetStream();
            using var hbCts = new CancellationTokenSource();
            var pauseHb = new ManualResetEventSlim(true); // signaled = heartbeats enabled

            // Background heartbeat sender on separate TCP connection
            Task? hbTask = null;
            try
            {
                // 1. Register (uses real OS physical core count from count_pairs.dll)
                var (_, regSendSec) = Protocol.SendJson(stream, new
                {
                    type = "REGISTER",
                    worker_id = workerId,
                    hostname = Environment.MachineName,
                    threads,
                    physical_cores = physCores,
                });
                var (ackNode, _, regRecvSec) = Protocol.RecvJson(stream);
                if (ackNode == null) throw new IOException("Master closed during REGISTER");
                Log($"Registered with {masterHost}:{masterPort} ({threads} OpenMP threads, {physCores} physical cores)");

                double pendingCommSec = regSendSec + regRecvSec;

                hbTask = Task.Run(() =>
                {
                    try
                    {
                        using var hbClient = new TcpClient();
                        hbClient.NoDelay = true;
                        hbClient.Connect(masterHost, masterPort);
                        using var hbStream = hbClient.GetStream();
                        while (!hbCts.IsCancellationRequested)
                        {
                            pauseHb.Wait(hbCts.Token);
                            Protocol.SendJson(hbStream, new { type = "HEARTBEAT", worker_id = workerId });
                            var (hbAck, _, _) = Protocol.RecvJson(hbStream);
                            if (hbAck == null) break;
                            hbCts.Token.WaitHandle.WaitOne(TimeSpan.FromSeconds(Protocol.HeartbeatIntervalSec));
                        }
                    }
                    catch { /* exits cleanly on stop or master restart */ }
                });

                while (true)
                {
                    var reqSw = Stopwatch.StartNew();
                    var (_, sGet) = Protocol.SendJson(stream, new { type = "GET_TASK", worker_id = workerId, job_id = currentJobId });
                    var (msg, _, rGet) = Protocol.RecvJson(stream);
                    reqSw.Stop();
                    if (msg == null) throw new IOException("Master closed connection");

                    string mtype = msg["type"]?.GetValue<string>() ?? "";
                    if (mtype == "DONE" || mtype == "SHUTDOWN")
                    {
                        Log($"Received {mtype} after {tasksDone} tasks.");
                        jobFinished = true;
                        break;
                    }
                    if (mtype == "NEXT_JOB")
                    {
                        currentJobId = msg["job_id"]?.GetValue<int>() ?? (currentJobId + 1);
                        candSingles = Array.Empty<int>();
                        candSingleIdx.Clear();
                        candItems = Array.Empty<int>();
                        candPairFlat = Array.Empty<int>();
                        numCandPairs = 0;
                        pendingCommSec = 0.0;
                        Log($"Switching to Job #{currentJobId} (staying connected, cleared cached candidates)");
                        continue;
                    }
                    if (mtype == "WAIT")
                    {
                        // Do not count barrier WAIT sleep as network transfer time
                        pendingCommSec += sGet + rGet;
                        int ms = (int)((msg["sleep_s"]?.GetValue<double>() ?? 0.015) * 1000);
                        Thread.Sleep(Math.Max(10, ms));
                        continue;
                    }
                    pendingCommSec += reqSw.Elapsed.TotalSeconds;

                    if (mtype == "CANDIDATES")
                    {
                        candSingles = msg["cand_singles"]!.AsArray().Select(x => x!.GetValue<int>()).ToArray();
                        candSingleIdx.Clear();
                        candSingleIdx.EnsureCapacity(candSingles.Length);
                        for (int i = 0; i < candSingles.Length; i++) candSingleIdx[candSingles[i]] = i;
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

                        int effectiveFailAfter = failAfterTasks;
                        if (effectiveFailAfter <= 0 && crashAtPct > 0.0)
                            effectiveFailAfter = Math.Max(1, (int)Math.Round(16.0 * crashAtPct / 100.0));

                        bool shouldCrashOnThisTask = effectiveFailAfter > 0 && tasksDone >= effectiveFailAfter;
                        if (shouldCrashOnThisTask && !crashMidCompute)
                        {
                            Log($"SIMULATED CRASH before starting {taskId}!");
                            simulatedCrashTriggered = true;
                            onSimulatedCrash?.Invoke();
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
                        double taskCommSec = pendingCommSec;
                        pendingCommSec = 0.0;

                        if (passNum == 1)
                        {
                            pass1Singles.Clear();
                            foreach (int pid in pd.Items)
                            {
                                ref int cnt = ref System.Runtime.InteropServices.CollectionsMarshal.GetValueRefOrAddDefault(pass1Singles, pid, out _);
                                cnt++;
                            }
                            var localFreqIds = pass1Singles.Where(kv => kv.Value >= localMin).Select(kv => kv.Key).OrderBy(x => x).ToArray();
                            var (tri, _, _, _) = NativeKernel.CountPairsOmpReuse(pd, localFreqIds, threads, schedule, chunkSize, ref triScratch);
                            var localPairs = NativeKernel.DecodeFrequentPairs(tri, localFreqIds, localMin);
                            sw.Stop();

                            if (shouldCrashOnThisTask && crashMidCompute)
                            {
                                Log($"SIMULATED MID-COMPUTE CRASH on {taskId} (after {sw.Elapsed.TotalSeconds:F3}s compute; dropping socket without sending RESULT)!");
                                simulatedCrashTriggered = true;
                                onSimulatedCrash?.Invoke();
                                hbCts.Cancel();
                                return;
                            }

                            var sendSw = Stopwatch.StartNew();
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
                                comm_s = Math.Round(taskCommSec, 5),
                            });
                            var (ack, _, _) = Protocol.RecvJson(stream);
                            sendSw.Stop();
                            pendingCommSec += sendSw.Elapsed.TotalSeconds;
                            if (ack == null) throw new IOException("Master closed before RES_ACK");
                        }
                        else
                        {
                            // Count candidate singles using pre-built candSingleIdx (built once per job)
                            var singleCounts = new int[candSingles.Length];
                            foreach (int pid in pd.Items)
                            {
                                if (candSingleIdx.TryGetValue(pid, out int idx))
                                    singleCounts[idx]++;
                            }

                            // Count candidate pairs via C++ OpenMP DLL
                            var (pairCounts, _) = NativeKernel.CountCandidatesOmp(pd, candItems, candPairFlat, numCandPairs, threads);
                            sw.Stop();

                            if (shouldCrashOnThisTask && crashMidCompute)
                            {
                                Log($"SIMULATED MID-COMPUTE CRASH on {taskId} (after {sw.Elapsed.TotalSeconds:F3}s compute; dropping socket without sending RESULT)!");
                                simulatedCrashTriggered = true;
                                onSimulatedCrash?.Invoke();
                                hbCts.Cancel();
                                return;
                            }

                            var sendSw = Stopwatch.StartNew();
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
                                comm_s = Math.Round(taskCommSec, 5),
                            });
                            var (ack, _, _) = Protocol.RecvJson(stream);
                            sendSw.Stop();
                            pendingCommSec += sendSw.Elapsed.TotalSeconds;
                            if (ack == null) throw new IOException("Master closed before RES_ACK");
                        }

                        tasksDone++;
                    }
                }
            }
            catch (IOException)
            {
                if (!jobFinished && !simulatedCrashTriggered)
                {
                    reconnects++;
                    Log($"Lost connection to Master — waiting to reconnect automatically...");
                    Thread.Sleep(300);
                }
            }
            catch (SocketException)
            {
                if (!jobFinished && !simulatedCrashTriggered)
                {
                    reconnects++;
                    Log($"Socket error with Master — waiting to reconnect automatically...");
                    Thread.Sleep(300);
                }
            }
            finally
            {
                hbCts.Cancel();
                if (hbTask != null) { try { hbTask.Wait(300); } catch { } }
            }
        }
    }
}
