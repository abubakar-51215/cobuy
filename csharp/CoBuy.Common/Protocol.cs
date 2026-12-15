using System.Buffers.Binary;
using System.Diagnostics;
using System.Net.Sockets;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;

namespace CoBuy.Common;

// Length-prefixed JSON framing over TCP sockets (4-byte big-endian length + UTF-8 JSON payload)
public static class Protocol
{
    public const int DefaultMasterPort = 5000;
    public const double HeartbeatIntervalSec = 2.0;
    public const double HeartbeatTimeoutSec = 5.5;

    public static (int BytesSent, double Seconds) SendJson(NetworkStream stream, object payload)
    {
        var sw = Stopwatch.StartNew();
        byte[] body = JsonSerializer.SerializeToUtf8Bytes(payload);
        byte[] header = new byte[4];
        BinaryPrimitives.WriteInt32BigEndian(header, body.Length);
        stream.Write(header, 0, 4);
        stream.Write(body, 0, body.Length);
        stream.Flush();
        sw.Stop();
        return (4 + body.Length, sw.Elapsed.TotalSeconds);
    }

    public static (JsonNode? Node, int BytesRecv, double Seconds) RecvJson(NetworkStream stream)
    {
        // Wait for the 4-byte length header BEFORE starting the comm timer so idle wait
        // (worker compute time or WAIT backoff) is never miscounted as network transfer time.
        byte[] header = new byte[4];
        if (!ReadExact(stream, header, 4))
            return (null, 0, 0.0);

        var sw = Stopwatch.StartNew();
        int len = BinaryPrimitives.ReadInt32BigEndian(header);
        if (len <= 0 || len > 128 * 1024 * 1024)
            throw new IOException($"Invalid frame length: {len}");

        byte[] body = new byte[len];
        if (!ReadExact(stream, body, len))
        {
            sw.Stop();
            return (null, 4, sw.Elapsed.TotalSeconds);
        }

        var node = JsonNode.Parse(body);
        sw.Stop();
        return (node, 4 + len, sw.Elapsed.TotalSeconds);
    }

    private static bool ReadExact(NetworkStream stream, byte[] buf, int count)
    {
        int offset = 0;
        while (offset < count)
        {
            int n = stream.Read(buf, offset, count - offset);
            if (n <= 0) return false;
            offset += n;
        }
        return true;
    }
}
