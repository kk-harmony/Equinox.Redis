using System;
using System.Text;

namespace Equinoctial.Redis.Cluster;

/// <summary>
/// CRC16 implementation for Redis cluster slot calculation (XMODEM variant).
/// </summary>
public static class Crc16
{
    private const ushort Polynomial = 0x1021;
    private static readonly ushort[] Table = new ushort[256];

    static Crc16()
    {
        for (int i = 0; i < 256; i++)
        {
            ushort crc = (ushort)(i << 8);
            for (int j = 0; j < 8; j++)
            {
                if ((crc & 0x8000) != 0)
                    crc = (ushort)((crc << 1) ^ Polynomial);
                else
                    crc <<= 1;
            }
            Table[i] = crc;
        }
    }

    /// <summary>
    /// Computes the CRC16 checksum for the given bytes.
    /// </summary>
    public static ushort Compute(byte[] data) => Compute(data, 0, data?.Length ?? 0);

    /// <summary>
    /// Computes the CRC16 checksum for a slice of bytes.
    /// </summary>
    public static ushort Compute(byte[] data, int offset, int count)
    {
        if (data == null || count <= 0)
            return 0;

        ushort crc = 0;
        var end = offset + count;
        for (var i = offset; i < end; i++)
            crc = (ushort)((crc << 8) ^ Table[(crc >> 8) ^ data[i]]);
        return crc;
    }

    /// <summary>
    /// Computes the CRC16 checksum for the given string.
    /// </summary>
    public static ushort Compute(string data)
        => Compute(Encoding.UTF8.GetBytes(data));

    /// <summary>
    /// Calculates the Redis cluster slot (0-16383) for a key.
    /// </summary>
    public static int GetSlot(string key)
    {
        if (string.IsNullOrEmpty(key))
            return 0;

        var hashKey = ExtractHashTag(key);
        return Compute(hashKey) % 16384;
    }

    /// <summary>
    /// Calculates the cluster slot for a binary key (hash-tag aware, no UTF-8 decode).
    /// </summary>
    public static int GetSlot(byte[] key)
    {
        if (key == null || key.Length == 0)
            return 0;

        ExtractHashTagBounds(key, out var offset, out var count);
        return Compute(key, offset, count) % 16384;
    }

    /// <summary>
    /// Extracts the hash tag from a key if present.
    /// </summary>
    public static string ExtractHashTag(string key)
    {
        var start = key.IndexOf('{');
        if (start < 0)
            return key;

        var end = key.IndexOf('}', start + 1);
        if (end < 0 || end == start + 1)
            return key;

        return key.Substring(start + 1, end - start - 1);
    }

    private static void ExtractHashTagBounds(byte[] key, out int offset, out int count)
    {
        offset = 0;
        count = key.Length;

        var start = -1;
        for (var i = 0; i < key.Length; i++)
        {
            if (key[i] == (byte)'{')
            {
                start = i;
                break;
            }
        }

        if (start < 0)
            return;

        for (var i = start + 1; i < key.Length; i++)
        {
            if (key[i] != (byte)'}')
                continue;

            if (i == start + 1)
                return;

            offset = start + 1;
            count = i - start - 1;
            return;
        }
    }
}
