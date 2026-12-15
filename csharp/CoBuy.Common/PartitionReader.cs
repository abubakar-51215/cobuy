using System.Buffers.Binary;
using System.Text;

namespace CoBuy.Common;

public sealed record PartitionData(int[] Items, long[] Offsets)
{
    public long NumBaskets => Offsets.Length > 1 ? Offsets.Length - 1 : 0;
}

public static class PartitionReader
{
    public const uint ShardMagic = 0x434F4259u; // "COBY"
    public const int NumPartitions = 24;
    public const double DefaultSupportRatio = 0.0001;

    // Matches C++ cobuy::hash_session_64 bit-for-bit (64-bit FNV-1a)
    public static ulong HashSession64(string session)
    {
        ulong h = 14695981039346656037UL;
        foreach (byte b in Encoding.UTF8.GetBytes(session))
        {
            h ^= b;
            h *= 1099511628211UL;
        }
        return h;
    }

    public static int PartitionForSession(string session, int numParts = NumPartitions)
        => (int)(HashSession64(session) % (ulong)numParts);

    public static PartitionData LoadPartition(string path, int basketCap = 0)
    {
        using var fs = new FileStream(path, FileMode.Open, FileAccess.Read, FileShare.Read, 1 << 20);
        using var br = new BinaryReader(fs);

        uint magic = br.ReadUInt32();
        if (magic != ShardMagic)
            throw new InvalidDataException($"Invalid shard magic 0x{magic:X8} in {path}");

        long nb = br.ReadInt64();
        long ni = br.ReadInt64();

        var offsets = new long[nb + 1];
        var items = new int[ni];

        byte[] offBytes = br.ReadBytes((int)((nb + 1) * sizeof(long)));
        Buffer.BlockCopy(offBytes, 0, offsets, 0, offBytes.Length);

        byte[] itemBytes = br.ReadBytes((int)(ni * sizeof(int)));
        Buffer.BlockCopy(itemBytes, 0, items, 0, itemBytes.Length);

        if (basketCap > 0 && nb > 0)
        {
            var cOffsets = new long[nb + 1];
            var cItems = new List<int>((int)Math.Min(ni, nb * basketCap));
            cOffsets[0] = 0;
            for (long b = 0; b < nb; b++)
            {
                long s = offsets[b];
                long e = offsets[b + 1];
                long take = Math.Min(e - s, basketCap);
                for (long p = 0; p < take; p++) cItems.Add(items[s + p]);
                cOffsets[b + 1] = cItems.Count;
            }
            return new PartitionData(cItems.ToArray(), cOffsets);
        }
        return new PartitionData(items, offsets);
    }

    public static string FindProjectRoot()
    {
        var dir = new DirectoryInfo(Directory.GetCurrentDirectory());
        while (dir != null)
        {
            if (Directory.Exists(Path.Combine(dir.FullName, "cpp")) &&
                Directory.Exists(Path.Combine(dir.FullName, "csharp")))
                return dir.FullName;
            dir = dir.Parent;
        }
        return Directory.GetCurrentDirectory();
    }
}
