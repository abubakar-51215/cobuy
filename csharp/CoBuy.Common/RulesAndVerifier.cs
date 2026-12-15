using System.Globalization;

namespace CoBuy.Common;

public readonly record struct AssociationRule(int Ant, int Cons, int Support, double Confidence, double Lift);

public static class RulesAndVerifier
{
    public static List<AssociationRule> BuildRules(
        Dictionary<int, int> freqItems,
        Dictionary<(int A, int B), int> freqPairs,
        long totalBaskets)
    {
        var rules = new List<AssociationRule>(freqPairs.Count * 2);
        double N = totalBaskets;
        foreach (var kv in freqPairs)
        {
            int a = kv.Key.A, b = kv.Key.B, sup = kv.Value;
            if (!freqItems.TryGetValue(a, out int ca) || !freqItems.TryGetValue(b, out int cb)) continue;
            double s = sup, da = ca, db = cb;
            rules.Add(new AssociationRule(a, b, sup, s / da, (s * N) / (da * db)));
            rules.Add(new AssociationRule(b, a, sup, s / db, (s * N) / (da * db)));
        }
        rules.Sort((x, y) =>
        {
            int c = y.Support.CompareTo(x.Support);
            if (c != 0) return c;
            c = x.Ant.CompareTo(y.Ant);
            return c != 0 ? c : x.Cons.CompareTo(y.Cons);
        });
        return rules;
    }

    public static void WriteOutputs(
        string outDir,
        Dictionary<int, int> freqItems,
        Dictionary<(int A, int B), int> freqPairs,
        List<AssociationRule> rules)
    {
        Directory.CreateDirectory(outDir);

        var sortedItems = freqItems.OrderByDescending(k => k.Value).ThenBy(k => k.Key).ToList();
        using (var sw = new StreamWriter(Path.Combine(outDir, "frequent_items.csv")))
        {
            sw.WriteLine("product_id,count");
            foreach (var kv in sortedItems) sw.WriteLine($"{kv.Key},{kv.Value}");
        }

        var sortedPairs = freqPairs
            .OrderByDescending(k => k.Value)
            .ThenBy(k => k.Key.A)
            .ThenBy(k => k.Key.B)
            .ToList();
        using (var sw = new StreamWriter(Path.Combine(outDir, "frequent_pairs.csv")))
        {
            sw.WriteLine("item_a,item_b,count");
            foreach (var kv in sortedPairs) sw.WriteLine($"{kv.Key.A},{kv.Key.B},{kv.Value}");
        }

        using (var sw = new StreamWriter(Path.Combine(outDir, "rules.csv")))
        {
            sw.WriteLine("antecedent,consequent,support,confidence,lift");
            foreach (var r in rules)
            {
                sw.WriteLine(string.Format(
                    CultureInfo.InvariantCulture,
                    "{0},{1},{2},{3:G15},{4:G15}",
                    r.Ant, r.Cons, r.Support, r.Confidence, r.Lift));
            }
        }
    }

    public static (bool Ok, string Message) CompareOutputDirs(string refDir, string candDir, double tol = 1e-12)
    {
        try
        {
            foreach (string fname in new[] { "frequent_items.csv", "frequent_pairs.csv" })
            {
                string[] a = File.ReadAllLines(Path.Combine(refDir, fname));
                string[] b = File.ReadAllLines(Path.Combine(candDir, fname));
                if (a.Length != b.Length)
                    return (false, $"{fname} row count mismatch: {a.Length} vs {b.Length}");
                for (int i = 0; i < a.Length; i++)
                {
                    if (a[i] != b[i])
                        return (false, $"{fname} mismatch at line {i + 1}: {a[i]} vs {b[i]}");
                }
            }

            string[] ra = File.ReadAllLines(Path.Combine(refDir, "rules.csv"));
            string[] rb = File.ReadAllLines(Path.Combine(candDir, "rules.csv"));
            if (ra.Length != rb.Length)
                return (false, $"rules.csv row count mismatch: {ra.Length} vs {rb.Length}");

            double maxDiff = 0.0;
            for (int i = 1; i < ra.Length; i++)
            {
                var pa = ra[i].Split(',');
                var pb = rb[i].Split(',');
                if (pa[0] != pb[0] || pa[1] != pb[1] || pa[2] != pb[2])
                    return (false, $"rules.csv key/support mismatch at row {i}");
                double c1 = double.Parse(pa[3], CultureInfo.InvariantCulture);
                double l1 = double.Parse(pa[4], CultureInfo.InvariantCulture);
                double c2 = double.Parse(pb[3], CultureInfo.InvariantCulture);
                double l2 = double.Parse(pb[4], CultureInfo.InvariantCulture);
                maxDiff = Math.Max(maxDiff, Math.Abs(c1 - c2));
                maxDiff = Math.Max(maxDiff, Math.Abs(l1 - l2));
                if (maxDiff > tol)
                    return (false, $"rules.csv float diff {maxDiff:E2} exceeds {tol:E2}");
            }

            return (true, $"EXACT MATCH (items, pairs, and {Math.Max(0, ra.Length - 1):N0} rules; max float diff = {maxDiff:E2})");
        }
        catch (Exception ex)
        {
            return (false, ex.Message);
        }
    }
}
