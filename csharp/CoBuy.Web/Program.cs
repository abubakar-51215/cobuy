using System.Diagnostics;
using System.Globalization;
using System.Net;
using System.Net.Sockets;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Text.RegularExpressions;
using CoBuy.Common;

var builder = WebApplication.CreateBuilder(args);
builder.Logging.ClearProviders();

string portArg = "8080";
bool noBrowser = false;
for (int i = 0; i < args.Length; i++)
{
    if (args[i] == "--port" && i + 1 < args.Length) portArg = args[++i];
    if (args[i] == "--no-browser") noBrowser = true;
}

string url = $"http://127.0.0.1:{portArg}";
builder.WebHost.UseUrls(url);

var app = builder.Build();
string root = PartitionReader.FindProjectRoot();
string resultsDir = Path.Combine(root, "results");
string docsDir = Path.Combine(root, "docs");
string figuresDir = Path.Combine(docsDir, "figures");
string cppBinDir = Path.Combine(root, "cpp", "bin");
string clusterExe = Path.Combine(root, "csharp", "dist", "cluster",
    OperatingSystem.IsWindows() ? "CoBuy.Cluster.exe" : "CoBuy.Cluster");
string wwwrootDir = Path.Combine(root, "csharp", "CoBuy.Web", "wwwroot");

// Lazy caches
Dictionary<string, JsonNode>? catalogCache = null;
List<JsonNode>? samplesCache = null;

Dictionary<string, JsonNode> GetCatalog()
{
    if (catalogCache != null) return catalogCache;
    catalogCache = new Dictionary<string, JsonNode>();
    string p = Path.Combine(resultsDir, "product_catalog.json");
    if (File.Exists(p))
    {
        var obj = JsonNode.Parse(File.ReadAllText(p))?.AsObject();
        if (obj != null)
            foreach (var kv in obj)
                if (kv.Value != null) catalogCache[kv.Key] = kv.Value;
    }
    return catalogCache;
}

List<JsonNode> GetSamples()
{
    if (samplesCache != null) return samplesCache;
    samplesCache = new List<JsonNode>();
    string p = Path.Combine(resultsDir, "sample_events.json");
    if (File.Exists(p))
    {
        var arr = JsonNode.Parse(File.ReadAllText(p))?.AsArray();
        if (arr != null)
            foreach (var item in arr)
                if (item != null) samplesCache.Add(item);
    }
    return samplesCache;
}

static List<Dictionary<string, string>> ReadCsv(string path)
{
    var list = new List<Dictionary<string, string>>();
    if (!File.Exists(path)) return list;
    string[] lines = File.ReadAllLines(path);
    if (lines.Length < 2) return list;
    string[] headers = lines[0].Split(',');
    for (int i = 1; i < lines.Length; i++)
    {
        if (string.IsNullOrWhiteSpace(lines[i])) continue;
        string[] cols = lines[i].Split(',');
        var row = new Dictionary<string, string>();
        for (int c = 0; c < Math.Min(headers.Length, cols.Length); c++)
            row[headers[c].Trim()] = cols[c].Trim();
        list.Add(row);
    }
    return list;
}

static string GetLocalIp()
{
    try
    {
        using var s = new Socket(AddressFamily.InterNetwork, SocketType.Dgram, 0);
        s.Connect("8.8.8.8", 80);
        return ((IPEndPoint)s.LocalEndPoint!).Address.ToString();
    }
    catch { return "127.0.0.1"; }
}

List<object> ParseViva()
{
    var cards = new List<object>();
    string path = Path.Combine(docsDir, "VIVA.md");
    if (!File.Exists(path)) return cards;
    string text = File.ReadAllText(path);
    var sections = Regex.Split(text, @"^##\s+", RegexOptions.Multiline);
    for (int s = 1; s < sections.Length; s++)
    {
        var lines = sections[s].Split('\n');
        string heading = lines[0].Trim();
        string owner = heading.Contains("Abubakar") ? "Abubakar (233534)"
                     : heading.Contains("Ahmad") ? "Ahmad (233566)"
                     : heading.Contains("Umer") ? "Umer (233538)" : "";
        if (string.IsNullOrEmpty(owner)) continue;
        string body = string.Join("\n", lines.Skip(1));
        var matches = Regex.Matches(body, @"(?m)^(\d+)\.\s+\*\*(.+?)\*\*\s*\r?\n(.+?)(?=\r?\n\d+\.\s+\*\*|\r?\n---|\Z)", RegexOptions.Singleline);
        foreach (Match m in matches)
        {
            string q = CleanText(m.Groups[2].Value.Trim());
            string a = CleanText(Regex.Replace(m.Groups[3].Value, @"\s+", " ").Trim());
            cards.Add(new { owner, num = $"Q{m.Groups[1].Value}", question = q, answer = a });
        }
    }
    return cards;
}

static string CleanText(string s)
{
    string[] olds = { @"\ge", @"\le", @"\alpha", @"\beta", @"\lfloor", @"\rfloor", @"\times", @"\approx", @"\text{", "$", "`" };
    string[] news = { ">=", "<=", "alpha", "beta", "floor(", ")", "x", "~", "", "", "" };
    for (int i = 0; i < olds.Length; i++) s = s.Replace(olds[i], news[i]);
    return Regex.Replace(s, @"([A-Za-z0-9_]+)\}", "$1");
}

(string Brand, string Category, double? Price, string Label) EnrichProduct(string pid)
{
    var cat = GetCatalog();
    if (cat.TryGetValue(pid, out var meta))
    {
        string br = meta["brand"]?.GetValue<string>() ?? "";
        if (string.IsNullOrEmpty(br)) br = "Unbranded";
        string cc = meta["category_code"]?.GetValue<string>() ?? "";
        if (string.IsNullOrEmpty(cc)) cc = "cat#" + (meta["category_id"]?.GetValue<string>() ?? "?");
        double? pr = meta["price"]?.GetValue<double>();
        string shortCat = cc.Contains('.') ? cc.Split('.').Last() : cc;
        string lbl = $"{CultureInfo.InvariantCulture.TextInfo.ToTitleCase(br)} · {shortCat}";
        return (br, cc, pr, lbl);
    }
    return ("Unbranded", "", null, $"Product #{pid}");
}

var lab = new LabController(root, cppBinDir, resultsDir, EnrichProduct);
var cluster = new ClusterController(root, clusterExe, resultsDir);

// Routes
app.MapGet("/", () => Results.File(Path.Combine(wwwrootDir, "index.html"), "text/html; charset=utf-8"));

app.MapGet("/figures/{name}", (string name) =>
{
    string safe = Path.GetFileName(name);
    string full = Path.Combine(figuresDir, safe);
    return File.Exists(full) ? Results.File(full, "image/png") : Results.NotFound();
});

app.MapGet("/api/overview", () =>
{
    JsonNode? ReadJsonNode(string p) => File.Exists(p) ? JsonNode.Parse(File.ReadAllText(p)) : null;
    return Results.Json(new
    {
        local_ip = GetLocalIp(),
        baseline = ReadJsonNode(Path.Combine(resultsDir, "baseline_full", "run_log.json")),
        threads = ReadCsv(Path.Combine(resultsDir, "bench_threads_summary.csv")),
        scheduling = ReadCsv(Path.Combine(resultsDir, "bench_scheduling_summary.csv")),
        race = ReadCsv(Path.Combine(resultsDir, "bench_race_condition.csv")),
        false_sharing = ReadCsv(Path.Combine(resultsDir, "bench_false_sharing_summary.csv")),
        fault_tolerance = ReadCsv(Path.Combine(resultsDir, "bench_fault_tolerance.csv")),
        scaling_strong = ReadCsv(Path.Combine(resultsDir, "bench_scaling_local_strong.csv")),
        scaling_weak = ReadCsv(Path.Combine(resultsDir, "bench_scaling_local_weak.csv")),
        pcy = ReadCsv(Path.Combine(resultsDir, "ext_pcy_comparison.csv")),
        basket_cap = ReadCsv(Path.Combine(resultsDir, "ext_basket_cap.csv")),
        category_summary = ReadJsonNode(Path.Combine(resultsDir, "ext_category_summary.json")),
        net_loopback = ReadJsonNode(Path.Combine(resultsDir, "net_probe_loopback.json")),
        viva = ParseViva(),
    });
});

app.MapGet("/api/dataset", () =>
{
    string profPath = Path.Combine(resultsDir, "dataset_rich_profile.json");
    JsonNode? prof = File.Exists(profPath) ? JsonNode.Parse(File.ReadAllText(profPath)) : null;
    return Results.Json(new
    {
        profile = prof,
        partitions = ReadCsv(Path.Combine(resultsDir, "preprocessing_stats.csv")),
    });
});

app.MapGet("/api/events", (HttpRequest req) =>
{
    string et = (req.Query["type"].ToString() ?? "all").Trim().ToLowerInvariant();
    string partStr = (req.Query["partition"].ToString() ?? "").Trim();
    string q = (req.Query["q"].ToString() ?? "").Trim().ToLowerInvariant();
    int limit = int.TryParse(req.Query["limit"], out int l) ? Math.Clamp(l, 1, 300) : 35;
    int? pidFilter = int.TryParse(partStr, out int pf) ? pf : null;

    var samples = GetSamples();
    var matched = new List<JsonNode>();
    foreach (var row in samples)
    {
        if (et != "all" && !string.IsNullOrEmpty(et) && (row["event_type"]?.GetValue<string>() ?? "") != et) continue;
        if (pidFilter.HasValue && (row["partition_id"]?.GetValue<int>() ?? -1) != pidFilter.Value) continue;
        if (!string.IsNullOrEmpty(q))
        {
            string hay = $"{row["product_id"]} {row["brand"]} {row["category_code"]} {row["user_id"]} {row["user_session"]} {row["event_time"]}".ToLowerInvariant();
            if (!hay.Contains(q)) continue;
        }
        matched.Add(row);
    }
    return Results.Json(new { total_samples = samples.Count, matched = matched.Count, rows = matched.Take(limit).ToList() });
});

app.MapGet("/api/rules", (HttpRequest req) =>
{
    string rtype = (req.Query["type"].ToString() ?? "product").Trim().ToLowerInvariant();
    string q = (req.Query["q"].ToString() ?? "").Trim().ToLowerInvariant();
    double minLift = double.TryParse(req.Query["min_lift"], NumberStyles.Any, CultureInfo.InvariantCulture, out double ml) ? ml : 0.0;
    int limit = int.TryParse(req.Query["limit"], out int l) ? Math.Clamp(l, 1, 500) : 100;

    bool isCat = rtype == "category";
    string path = isCat ? Path.Combine(resultsDir, "ext_category_rules.csv") : Path.Combine(resultsDir, "baseline_full", "rules.csv");
    if (!File.Exists(path)) return Results.Json(new { rows = Array.Empty<object>(), total = 0, matched = 0 });

    var rows = new List<object>();
    int total = 0, matched = 0;
    foreach (string line in File.ReadLines(path).Skip(1))
    {
        var p = line.Split(',');
        if (p.Length < 5) continue;
        total++;
        string ant = p[0], cons = p[1];
        int sup = int.Parse(p[2]);
        double conf = double.Parse(p[3], CultureInfo.InvariantCulture);
        double lift = double.Parse(p[4], CultureInfo.InvariantCulture);
        if (lift < minLift) continue;

        if (isCat)
        {
            if (!string.IsNullOrEmpty(q) && !ant.ToLowerInvariant().Contains(q) && !cons.ToLowerInvariant().Contains(q)) continue;
            matched++;
            if (rows.Count < limit)
                rows.Add(new { antecedent = ant, consequent = cons, support = sup, confidence = Math.Round(conf, 4), lift = Math.Round(lift, 3) });
        }
        else
        {
            var ea = EnrichProduct(ant);
            var ec = EnrichProduct(cons);
            if (!string.IsNullOrEmpty(q))
            {
                string hay = $"{ant} {cons} {ea.Brand} {ea.Category} {ec.Brand} {ec.Category}".ToLowerInvariant();
                if (!hay.Contains(q)) continue;
            }
            matched++;
            if (rows.Count < limit)
                rows.Add(new
                {
                    antecedent = ant, consequent = cons,
                    ant_brand = ea.Brand, ant_category = ea.Category, ant_price = ea.Price,
                    cons_brand = ec.Brand, cons_category = ec.Category, cons_price = ec.Price,
                    support = sup, confidence = Math.Round(conf, 4), lift = Math.Round(lift, 3),
                });
        }
    }
    return Results.Json(new { rows, total, matched });
});

app.MapGet("/api/lab/status", () => Results.Json(lab.Status()));
app.MapPost("/api/lab/run", async (HttpRequest req) =>
{
    var body = await JsonNode.ParseAsync(req.Body);
    string mode = body?["mode"]?.GetValue<string>() ?? "openmp";
    int numParts = body?["num_partitions"]?.GetValue<int>() ?? 4;
    int threads = body?["threads"]?.GetValue<int>() ?? 8;
    string sched = body?["schedule"]?.GetValue<string>() ?? "dynamic";
    return Results.Json(lab.Start(mode, numParts, threads, sched));
});
app.MapPost("/api/lab/stop", () => Results.Json(lab.Stop()));

app.MapGet("/api/cluster/status", () => Results.Json(cluster.Status()));
app.MapPost("/api/cluster/start", async (HttpRequest req) =>
{
    var body = await JsonNode.ParseAsync(req.Body);
    string mode = body?["mode"]?.GetValue<string>() ?? "local";
    int threads = body?["threads"]?.GetValue<int>() ?? 2;
    bool demoPace = body?["demo_pace"]?.GetValue<bool>() ?? true;
    return Results.Json(cluster.Start(mode, threads, demoPace));
});
app.MapPost("/api/cluster/kill", async (HttpRequest req) =>
{
    var body = await JsonNode.ParseAsync(req.Body);
    string wid = body?["worker_id"]?.GetValue<string>() ?? "W3_Umer";
    return Results.Json(cluster.KillWorker(wid));
});
app.MapPost("/api/cluster/stop", () => Results.Json(cluster.Stop()));

Console.WriteLine("====================================================================");
Console.WriteLine("  CoBuy C# ASP.NET Core Web Dashboard is LIVE!");
Console.WriteLine($"  Open in browser: {url}");
Console.WriteLine("  Press Ctrl+C to stop.");
Console.WriteLine("====================================================================");

if (!noBrowser)
{
    _ = Task.Run(async () =>
    {
        await Task.Delay(600);
        try { Process.Start(new ProcessStartInfo(url) { UseShellExecute = true }); } catch { }
    });
}

app.Run();

// ==================== KILLABLE C++ EXECUTION LAB CONTROLLER ====================
sealed class LabController
{
    private readonly string _root, _cppBinDir, _resultsDir;
    private readonly Func<string, (string Brand, string Category, double? Price, string Label)> _enrich;
    private readonly object _lock = new();
    private bool _running;
    private bool _cancelled;
    private Process? _proc;
    private readonly Stopwatch _sw = new();
    private Dictionary<string, object?> _current = new();
    private readonly List<Dictionary<string, object?>> _history = new();

    public LabController(string root, string cppBinDir, string resultsDir,
        Func<string, (string Brand, string Category, double? Price, string Label)> enrich)
    {
        _root = root; _cppBinDir = cppBinDir; _resultsDir = resultsDir; _enrich = enrich;
    }

    public object Start(string mode, int numParts, int threads, string sched)
    {
        lock (_lock)
        {
            if (_running) return new { ok = false, error = "Lab process already running. Click Stop / Kill first." };
            _running = true;
            _cancelled = false;
            _sw.Restart();
            _current = new Dictionary<string, object?>
            {
                ["mode"] = mode, ["num_partitions"] = numParts,
                ["threads"] = mode == "sequential" ? 1 : threads,
                ["schedule"] = mode == "sequential" ? "single-thread" : sched,
                ["stage"] = mode == "sequential"
                    ? $"Running C++17 Sequential on {numParts} binary shards..."
                    : $"Running C++17 OpenMP ({threads}T, {sched}) on {numParts} binary shards...",
                ["progress_pct"] = 35, ["cancelled"] = false, ["error"] = null,
            };
        }

        string outDir = Path.Combine(_resultsDir, "web_lab_out");
        Directory.CreateDirectory(outDir);
        string exe = Path.Combine(_cppBinDir, mode == "sequential"
            ? (OperatingSystem.IsWindows() ? "sequential.exe" : "sequential")
            : (OperatingSystem.IsWindows() ? "openmp_runner.exe" : "openmp_runner"));

        string argStr = mode == "sequential"
            ? $"--num-partitions {numParts} --out \"{outDir}\""
            : $"--threads {threads} --schedule {sched} --chunk 1024 --num-partitions {numParts} --out \"{outDir}\"";

        var psi = new ProcessStartInfo(exe, argStr)
        {
            WorkingDirectory = _root,
            UseShellExecute = false,
            RedirectStandardOutput = true,
            RedirectStandardError = true,
            CreateNoWindow = true,
        };
        var p = Process.Start(psi)!;
        lock (_lock) _proc = p;

        _ = Task.Run(() => Watch(p, mode, numParts, threads, sched, outDir));
        return new { ok = true, pid = p.Id };
    }

    public object Stop()
    {
        Process? p;
        lock (_lock)
        {
            if (!_running || _proc == null) return new { ok = false, error = "No Lab process running." };
            _cancelled = true;
            _running = false;
            _current["stage"] = "Stopped by user.";
            _current["cancelled"] = true;
            _current["progress_pct"] = 0;
            p = _proc;
        }
        try { p.Kill(entireProcessTree: true); } catch { }
        return new { ok = true };
    }

    private void Watch(Process p, string mode, int numParts, int threads, string sched, string outDir)
    {
        p.WaitForExit();
        lock (_lock) { if (_cancelled) return; }

        string logPath = Path.Combine(outDir, "run_log.json");
        if (p.ExitCode != 0 || !File.Exists(logPath))
        {
            lock (_lock)
            {
                _current["stage"] = $"Exited with code {p.ExitCode}";
                _current["error"] = "Execution failed";
                _running = false;
            }
            return;
        }

        var log = JsonNode.Parse(File.ReadAllText(logPath))!;
        var tw = log["thread_work"]?.AsArray().Select(x => x!.GetValue<long>()).ToList() ?? new List<long>();
        int freqItems = log["frequent_items"]!.GetValue<int>();
        int freqPairs = log["frequent_pairs"]!.GetValue<int>();
        int rulesCount = log["rules_count"]!.GetValue<int>();
        double pairsS = Math.Round(log["pairs_s"]!.GetValue<double>(), 3);
        double totalS = Math.Round(log["total_s"]!.GetValue<double>(), 3);

        // Read top 8 rules by lift
        var topRules = new List<object>();
        string rulesCsv = Path.Combine(outDir, "rules.csv");
        if (File.Exists(rulesCsv))
        {
            var parsed = File.ReadLines(rulesCsv).Skip(1)
                .Select(l => l.Split(','))
                .Where(c => c.Length >= 5)
                .Select(c => (Ant: c[0], Cons: c[1], Sup: int.Parse(c[2]),
                    Conf: double.Parse(c[3], CultureInfo.InvariantCulture),
                    Lift: double.Parse(c[4], CultureInfo.InvariantCulture)))
                .OrderByDescending(r => r.Lift).ThenByDescending(r => r.Sup)
                .Take(8);
            foreach (var r in parsed)
            {
                var ea = _enrich(r.Ant);
                var ec = _enrich(r.Cons);
                topRules.Add(new
                {
                    ant_id = int.Parse(r.Ant), cons_id = int.Parse(r.Cons),
                    ant_label = ea.Label, ant_price = ea.Price,
                    cons_label = ec.Label, cons_price = ec.Price,
                    support = r.Sup, confidence = Math.Round(r.Conf, 4), lift = Math.Round(r.Lift, 2),
                });
            }
        }

        string label = mode == "sequential" ? "C++ Sequential (1T)" : $"C++ OpenMP ({threads}T · {sched})";
        lock (_lock)
        {
            string exactNote = "Baseline recorded for this shard slice";
            foreach (var prev in _history)
            {
                if ((int)prev["num_partitions"]! == numParts)
                {
                    bool same = (int)prev["freq_items"]! == freqItems && (int)prev["freq_pairs"]! == freqPairs && (int)prev["rules_count"]! == rulesCount;
                    double prevTot = (double)prev["total_s"]!;
                    double ratio = prevTot / Math.Max(totalS, 0.001);
                    string spd = ratio > 1.05 ? $" · {ratio:F2}x faster than {prev["label"]}" : ratio < 0.95 ? $" · {(1 / ratio):F2}x slower than {prev["label"]}" : "";
                    exactNote = same ? $"EXACT MATCH with {prev["label"]}{spd}" : "Mismatch!";
                    break;
                }
            }
            var entry = new Dictionary<string, object?>
            {
                ["mode"] = mode, ["label"] = label, ["num_partitions"] = numParts,
                ["total_baskets"] = log["total_baskets"]!.GetValue<long>(),
                ["pairs_s"] = pairsS, ["total_s"] = totalS,
                ["freq_items"] = freqItems, ["freq_pairs"] = freqPairs, ["rules_count"] = rulesCount,
                ["thread_work"] = tw, ["exact_note"] = exactNote, ["top_rules"] = topRules,
                ["stage"] = "Completed!", ["progress_pct"] = 100, ["cancelled"] = false, ["error"] = null,
            };
            _history.Insert(0, entry);
            if (_history.Count > 12) _history.RemoveAt(_history.Count - 1);
            _current = entry;
            _running = false;
        }
    }

    public object Status()
    {
        lock (_lock)
        {
            var cur = new Dictionary<string, object?>(_current);
            if (_running) cur["elapsed_s"] = Math.Round(_sw.Elapsed.TotalSeconds, 1);
            return new { running = _running, current = cur, history = _history.ToList() };
        }
    }
}

// ==================== KILLABLE C# 3-NODE CLUSTER CONTROLLER ====================
sealed class ClusterController
{
    private readonly string _root, _clusterExe, _resultsDir, _statusFile, _outDir;
    private readonly object _lock = new();
    private bool _running;
    private string _mode = "local";
    private Process? _masterProc;
    private readonly Dictionary<string, Process> _workerProcs = new();
    private readonly List<string> _killed = new();
    private readonly List<string> _logs = new();
    private readonly Stopwatch _sw = new();
    private bool? _verifiedOk;
    private string _verifiedMsg = "";

    public ClusterController(string root, string clusterExe, string resultsDir)
    {
        _root = root; _clusterExe = clusterExe; _resultsDir = resultsDir;
        _statusFile = Path.Combine(resultsDir, "web_live_status.json");
        _outDir = Path.Combine(resultsDir, "web_live_run");
    }

    private void AppendLog(string line)
    {
        lock (_lock)
        {
            _logs.Add(line);
            if (_logs.Count > 250) _logs.RemoveRange(0, _logs.Count - 250);
        }
    }

    public object Start(string mode, int threads, bool demoPace)
    {
        lock (_lock)
        {
            if (_running) return new { ok = false, error = "Cluster is already running. Click Stop All first." };
            _running = true;
            _mode = mode;
            _logs.Clear();
            _workerProcs.Clear();
            _killed.Clear();
            _verifiedOk = null;
            _verifiedMsg = "";
            _sw.Restart();
        }
        try { if (File.Exists(_statusFile)) File.Delete(_statusFile); } catch { }
        string ckpt = Path.Combine(_root, "checkpoints", "web_live.json");
        try { if (File.Exists(ckpt)) File.Delete(ckpt); } catch { }

        string host = mode == "local" ? "127.0.0.1" : "0.0.0.0";
        int port = mode == "local" ? 5065 : 5000;
        double delay = demoPace ? 0.45 : 0.0;

        string mArgs = $"master --host {host} --port {port} --out \"{_outDir}\" --checkpoint \"{ckpt}\" --status-file \"{_statusFile}\"";
        AppendLog($"[WebUI] Starting C# Master on {host}:{port} (threads/worker={threads}, demo_delay={delay:F2}s)");
        var mp = Process.Start(new ProcessStartInfo(_clusterExe, mArgs)
        {
            WorkingDirectory = _root, UseShellExecute = false,
            RedirectStandardOutput = true, RedirectStandardError = true, CreateNoWindow = true,
        })!;
        lock (_lock) _masterProc = mp;

        _ = Task.Run(() => WatchMaster(mp));
        _ = Task.Run(() => LaunchWorkers(mode, port, threads, delay));
        return new { ok = true, host, port, mode };
    }

    private void LaunchWorkers(string mode, int port, int threads, double delay)
    {
        Thread.Sleep(500);
        lock (_lock) { if (!_running) return; }
        string[] wids = mode == "local" ? new[] { "W1_Abubakar", "W2_Ahmad", "W3_Umer" } : new[] { "W1_Abubakar_Master" };
        foreach (string wid in wids)
        {
            string wArgs = $"worker --master-host 127.0.0.1 --master-port {port} --worker-id {wid} --threads {threads} --demo-delay {delay.ToString(CultureInfo.InvariantCulture)}";
            var wp = Process.Start(new ProcessStartInfo(_clusterExe, wArgs)
            {
                WorkingDirectory = _root, UseShellExecute = false,
                RedirectStandardOutput = true, RedirectStandardError = true, CreateNoWindow = true,
            })!;
            lock (_lock)
            {
                if (!_running) { try { wp.Kill(); } catch { } return; }
                _workerProcs[wid] = wp;
            }
            AppendLog($"[WebUI] Started C# Worker {wid} (PID {wp.Id}, {threads} OpenMP threads)");
        }
    }

    private void WatchMaster(Process mp)
    {
        while (!mp.StandardOutput.EndOfStream)
        {
            string? line = mp.StandardOutput.ReadLine();
            if (line != null) AppendLog(line);
        }
        mp.WaitForExit();

        List<Process> wps;
        bool wasRunning;
        lock (_lock) { wasRunning = _running; wps = _workerProcs.Values.ToList(); }
        foreach (var p in wps) { try { if (!p.HasExited && !p.WaitForExit(1500)) p.Kill(); } catch { } }
        if (!wasRunning) return;

        bool ok = false;
        string msg = $"Master exited with code {mp.ExitCode}";
        string refDir = Path.Combine(_resultsDir, "baseline_full");
        if (mp.ExitCode == 0 && File.Exists(Path.Combine(refDir, "rules.csv")) && File.Exists(Path.Combine(_outDir, "rules.csv")))
        {
            (ok, msg) = RulesAndVerifier.CompareOutputDirs(refDir, _outDir);
            AppendLog($"[VERIFY] {(ok ? "PASS" : "FAIL")}: {msg}");
        }
        lock (_lock)
        {
            _running = false;
            _verifiedOk = ok;
            _verifiedMsg = msg;
        }
    }

    public object KillWorker(string wid)
    {
        Process? p;
        lock (_lock)
        {
            if (!_running) return new { ok = false, error = "Cluster is not running." };
            var alive = _workerProcs.Where(kv => !kv.Value.HasExited).Select(kv => kv.Key).ToList();
            if (alive.Count <= 1 && _mode == "local")
                return new { ok = false, error = "At least 1 worker must remain alive. Use Stop All to abort." };
            if (!_workerProcs.TryGetValue(wid, out p) || p.HasExited)
                return new { ok = false, error = $"{wid} is not running." };
            if (!_killed.Contains(wid)) _killed.Add(wid);
        }
        try { p.Kill(entireProcessTree: true); } catch { }
        AppendLog($"!!! [FAULT INJECTED] KILLED {wid} LIVE — Master detecting crash & reassigning partitions !!!");
        return new { ok = true, worker_id = wid };
    }

    public object Stop()
    {
        Process? mp;
        List<Process> wps;
        lock (_lock)
        {
            _running = false;
            mp = _masterProc;
            wps = _workerProcs.Values.ToList();
            _verifiedOk = null;
            _verifiedMsg = "Cluster stopped by user.";
        }
        try { if (mp != null && !mp.HasExited) mp.Kill(entireProcessTree: true); } catch { }
        foreach (var p in wps) { try { if (!p.HasExited) p.Kill(entireProcessTree: true); } catch { } }
        AppendLog("[WebUI] Stopped Master and all Workers.");
        return new { ok = true };
    }

    public object Status()
    {
        JsonNode? snap = null;
        try { if (File.Exists(_statusFile)) snap = JsonNode.Parse(File.ReadAllText(_statusFile)); } catch { }
        lock (_lock)
        {
            var killable = _workerProcs.Where(kv => !kv.Value.HasExited).Select(kv => kv.Key).ToList();
            return new
            {
                running = _running,
                mode = _mode,
                elapsed_s = _running ? Math.Round(_sw.Elapsed.TotalSeconds, 1) : (snap?["elapsed_s"]?.GetValue<double>() ?? 0.0),
                current_pass = snap?["current_pass"]?.GetValue<int>() ?? 1,
                pass1_done = snap?["pass1_done"]?.GetValue<int>() ?? 0,
                pass1_total = snap?["pass1_total"]?.GetValue<int>() ?? 24,
                pass2_done = snap?["pass2_done"]?.GetValue<int>() ?? 0,
                pass2_total = snap?["pass2_total"]?.GetValue<int>() ?? 24,
                partitions = snap?["partitions"],
                workers = snap?["workers"],
                killable_workers = killable,
                killed_workers = _killed.ToList(),
                failures = snap?["failures"],
                duplicates_ignored = snap?["duplicates_ignored"]?.GetValue<int>() ?? 0,
                bytes_total = snap?["bytes_total"]?.GetValue<long>() ?? 0,
                verified_ok = _verifiedOk,
                verified_msg = _verifiedMsg,
                logs = _logs.TakeLast(80).ToList(),
            };
        }
    }
}
