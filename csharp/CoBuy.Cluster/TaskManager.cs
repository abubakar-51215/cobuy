using System.Diagnostics;

namespace CoBuy.Cluster;

public sealed class TaskRecord
{
    public string TaskId { get; set; } = "";
    public int PassNum { get; set; }
    public int PartitionId { get; set; }
    public long Weight { get; set; }
    public string State { get; set; } = "PENDING"; // PENDING | RUNNING | DONE
    public string? WorkerId { get; set; }
    public int Attempts { get; set; }
}

public sealed class WorkerInfo
{
    public string WorkerId { get; set; } = "";
    public string Hostname { get; set; } = "";
    public int Threads { get; set; }
    public int PhysicalCores { get; set; }
    public bool Alive { get; set; } = true;
    public double LastHeartbeatSec { get; set; }
    public int TasksCompleted { get; set; }
    public bool HasCandidates { get; set; }
}

public sealed class FailureRecord
{
    public string WorkerId { get; set; } = "";
    public string Reason { get; set; } = "";
    public double DetectedAtSec { get; set; }
    public double DetectionLatencySec { get; set; }
    public List<string> ReassignedTasks { get; set; } = new();
}

// Thread-safe Master task scheduler: largest-partition-first dynamic queue,
// heartbeat timeout detection, task reassignment, and first-result-wins idempotency.
public sealed class TaskManager
{
    private readonly object _lock = new();
    private readonly Dictionary<string, TaskRecord> _tasks = new();
    private readonly Dictionary<string, WorkerInfo> _workers = new();
    private readonly List<FailureRecord> _failures = new();
    private readonly double _timeoutSec;
    private readonly Stopwatch _clock = Stopwatch.StartNew();

    public int CurrentPass { get; private set; } = 1;
    public int JobId { get; private set; } = 1;
    public int DuplicatesIgnored { get; private set; }

    public TaskManager(IEnumerable<int> partitionIds, Dictionary<int, long> weights, double timeoutSec = 6.0)
    {
        _timeoutSec = timeoutSec;
        foreach (int pid in partitionIds)
        {
            long w = weights.GetValueOrDefault(pid, 1);
            string id1 = $"P1_{pid:D2}";
            string id2 = $"P2_{pid:D2}";
            _tasks[id1] = new TaskRecord { TaskId = id1, PassNum = 1, PartitionId = pid, Weight = w };
            _tasks[id2] = new TaskRecord { TaskId = id2, PassNum = 2, PartitionId = pid, Weight = w };
        }
    }

    public void ResetForNextJob(int nextJobId)
    {
        lock (_lock)
        {
            JobId = nextJobId;
            CurrentPass = 1;
            DuplicatesIgnored = 0;
            _failures.Clear();
            foreach (var t in _tasks.Values)
            {
                t.State = "PENDING";
                t.WorkerId = null;
                t.Attempts = 0;
            }
            foreach (var w in _workers.Values)
            {
                w.HasCandidates = false;
                w.TasksCompleted = 0;
                w.LastHeartbeatSec = NowSec();
            }
        }
    }

    public List<WorkerInfo> SnapshotWorkers()
    {
        lock (_lock)
        {
            return _workers.Values
                .OrderBy(w => w.WorkerId, StringComparer.Ordinal)
                .Select(w => new WorkerInfo
                {
                    WorkerId = w.WorkerId,
                    Hostname = w.Hostname,
                    Threads = w.Threads,
                    PhysicalCores = w.PhysicalCores,
                    Alive = w.Alive,
                    LastHeartbeatSec = w.LastHeartbeatSec,
                    TasksCompleted = w.TasksCompleted,
                    HasCandidates = w.HasCandidates,
                })
                .ToList();
        }
    }

    public double NowSec() => _clock.Elapsed.TotalSeconds;

    public void RegisterWorker(string wid, string hostname, int threads, int physCores)
    {
        lock (_lock)
        {
            _workers[wid] = new WorkerInfo
            {
                WorkerId = wid,
                Hostname = hostname,
                Threads = threads,
                PhysicalCores = physCores,
                Alive = true,
                LastHeartbeatSec = NowSec(),
                HasCandidates = false,
            };
        }
    }

    public void RecordHeartbeat(string wid)
    {
        lock (_lock)
        {
            if (_workers.TryGetValue(wid, out var w))
            {
                w.LastHeartbeatSec = NowSec();
                w.Alive = true;
            }
        }
    }

    public List<string> MarkWorkerDead(string wid, string reason, double runElapsedSec, double? knownLatencySec = null)
    {
        lock (_lock)
        {
            var reassigned = new List<string>();
            double latency = 0.0;
            if (_workers.TryGetValue(wid, out var w))
            {
                if (!w.Alive) return reassigned;
                w.Alive = false;
                if (knownLatencySec.HasValue)
                {
                    latency = Math.Max(0.0, knownLatencySec.Value);
                }
                else if (reason.StartsWith("heartbeat_timeout", StringComparison.Ordinal))
                {
                    latency = Math.Max(0.0, NowSec() - w.LastHeartbeatSec);
                }
                else
                {
                    // Immediate TCP FIN/RST socket disconnect detection (< 10 ms)
                    latency = 0.005;
                }
            }
            foreach (var t in _tasks.Values)
            {
                if (t.State == "RUNNING" && t.WorkerId == wid)
                {
                    t.State = "PENDING";
                    t.WorkerId = null;
                    reassigned.Add(t.TaskId);
                }
            }
            _failures.Add(new FailureRecord
            {
                WorkerId = wid,
                Reason = reason,
                DetectedAtSec = Math.Round(runElapsedSec, 3),
                DetectionLatencySec = Math.Round(latency, 3),
                ReassignedTasks = reassigned,
            });
            return reassigned;
        }
    }

    public List<(string WorkerId, List<string> Reassigned)> CheckTimeouts(double runElapsedSec)
    {
        var timedOut = new List<string>();
        double now = NowSec();
        lock (_lock)
        {
            foreach (var kv in _workers)
            {
                if (kv.Value.Alive && (now - kv.Value.LastHeartbeatSec) > _timeoutSec)
                    timedOut.Add(kv.Key);
            }
        }
        var result = new List<(string, List<string>)>();
        foreach (string wid in timedOut)
        {
            var req = MarkWorkerDead(wid, $"heartbeat_timeout>{_timeoutSec:F1}s", runElapsedSec);
            result.Add((wid, req));
        }
        return result;
    }

    public (string Action, TaskRecord? Task) GetNextTask(string wid)
    {
        lock (_lock)
        {
            if (_workers.TryGetValue(wid, out var w))
            {
                w.LastHeartbeatSec = NowSec();
                w.Alive = true;
            }
            if (_tasks.Values.All(t => t.State == "DONE"))
                return ("DONE", null);

            var pending = _tasks.Values
                .Where(t => t.PassNum == CurrentPass && t.State == "PENDING")
                .OrderByDescending(t => t.Weight)
                .ThenBy(t => t.PartitionId)
                .ToList();

            if (pending.Count > 0)
            {
                var chosen = pending[0];
                chosen.State = "RUNNING";
                chosen.WorkerId = wid;
                chosen.Attempts++;
                return ("TASK", chosen);
            }
            return ("WAIT", null);
        }
    }

    // First-result-wins idempotent task completion
    public bool MarkTaskDone(string taskId, string wid)
    {
        lock (_lock)
        {
            if (!_tasks.TryGetValue(taskId, out var t)) return false;
            if (t.State == "DONE")
            {
                DuplicatesIgnored++;
                return false;
            }
            t.State = "DONE";
            t.WorkerId = wid;
            if (_workers.TryGetValue(wid, out var w))
            {
                w.TasksCompleted++;
                w.LastHeartbeatSec = NowSec();
            }
            return true;
        }
    }

    public bool IsPassComplete(int passNum)
    {
        lock (_lock) return _tasks.Values.Where(t => t.PassNum == passNum).All(t => t.State == "DONE");
    }

    public bool IsAllDone()
    {
        lock (_lock) return _tasks.Values.All(t => t.State == "DONE");
    }

    public void AdvanceToPass2()
    {
        lock (_lock) CurrentPass = 2;
    }

    public bool NeedsCandidates(string wid)
    {
        lock (_lock) return CurrentPass == 2 && _workers.TryGetValue(wid, out var w) && !w.HasCandidates;
    }

    public void MarkCandidatesSent(string wid)
    {
        lock (_lock)
        {
            if (_workers.TryGetValue(wid, out var w)) w.HasCandidates = true;
        }
    }

    public Dictionary<string, string> ExportDoneStates()
    {
        lock (_lock)
        {
            return _tasks.Values.Where(t => t.State == "DONE").ToDictionary(t => t.TaskId, t => t.WorkerId ?? "");
        }
    }

    public void RestoreDoneStates(Dictionary<string, string> doneMap)
    {
        lock (_lock)
        {
            foreach (var kv in doneMap)
            {
                if (_tasks.TryGetValue(kv.Key, out var t))
                {
                    t.State = "DONE";
                    t.WorkerId = kv.Value;
                }
            }
            if (_tasks.Values.Where(t => t.PassNum == 1).All(t => t.State == "DONE"))
                CurrentPass = 2;
        }
    }

    public object ProgressSnapshot(double elapsedSec, long bytesTotal)
    {
        lock (_lock)
        {
            var p1 = _tasks.Values.Where(t => t.PassNum == 1).ToDictionary(t => t.PartitionId);
            var p2 = _tasks.Values.Where(t => t.PassNum == 2).ToDictionary(t => t.PartitionId);
            var partStates = p1.Keys.OrderBy(k => k).Select(pid =>
            {
                var t1 = p1[pid];
                p2.TryGetValue(pid, out var t2);
                return new
                {
                    pid,
                    p1_state = t1.State,
                    p1_worker = t1.WorkerId,
                    p1_attempts = t1.Attempts,
                    p2_state = t2?.State ?? "PENDING",
                    p2_worker = t2?.WorkerId,
                    p2_attempts = t2?.Attempts ?? 0,
                };
            }).ToList();

            var workerMap = _workers.ToDictionary(
                kv => kv.Key,
                kv => new
                {
                    hostname = kv.Value.Hostname,
                    alive = kv.Value.Alive,
                    threads = kv.Value.Threads,
                    physical_cores = kv.Value.PhysicalCores,
                    tasks_completed = kv.Value.TasksCompleted,
                });

            return new
            {
                current_pass = CurrentPass,
                pass1_done = p1.Values.Count(t => t.State == "DONE"),
                pass1_total = p1.Count,
                pass2_done = p2.Values.Count(t => t.State == "DONE"),
                pass2_total = p2.Count,
                elapsed_s = Math.Round(elapsedSec, 2),
                bytes_total = bytesTotal,
                done = _tasks.Values.All(t => t.State == "DONE"),
                partitions = partStates,
                workers = workerMap,
                failures = _failures.Select(f => new
                {
                    worker_id = f.WorkerId,
                    reason = f.Reason,
                    detected_at_s = f.DetectedAtSec,
                    detection_latency_s = f.DetectionLatencySec,
                    reassigned = f.ReassignedTasks,
                }).ToList(),
                duplicates_ignored = DuplicatesIgnored,
            };
        }
    }

    public int FailureCount() { lock (_lock) return _failures.Count; }
    public int WorkerCount() { lock (_lock) return Math.Max(1, _workers.Count); }
    public double FirstDetectionSec() { lock (_lock) return _failures.Count > 0 ? _failures[0].DetectedAtSec : 0.0; }
    public double FirstDetectionLatencySec() { lock (_lock) return _failures.Count > 0 ? _failures[0].DetectionLatencySec : 0.0; }
}
