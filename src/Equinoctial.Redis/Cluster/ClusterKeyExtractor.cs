using System;
using System.Text;

namespace Equinoctial.Redis.Cluster;

/// <summary>
/// Extracts routing keys from Redis commands for cluster slot calculation.
/// </summary>
public static class ClusterKeyExtractor
{
    /// <summary>
    /// Extracts the primary routing key from a command (first key).
    /// </summary>
    public static string? ExtractKey(string[] command)
    {
        var keys = ExtractKeys(command);
        return keys.Length > 0 ? keys[0] : null;
    }

    /// <summary>
    /// Extracts the first routing key as raw bytes from a binary command (no UTF-8 decode).
    /// </summary>
    public static byte[]? ExtractKeyBytes(string commandName, byte[][] args)
    {
        if (string.IsNullOrEmpty(commandName) || args == null || args.Length == 0)
            return null;

        var name = commandName.ToUpperInvariant();
        switch (name)
        {
            case "PING":
            case "INFO":
            case "CLUSTER":
            case "ASKING":
            case "AUTH":
            case "HELLO":
            case "SELECT":
            case "ECHO":
            case "QUIT":
                return null;

            case "EVAL":
            case "EVALSHA":
                // EVAL script numkeys key... — numkeys is args[1]
                if (args.Length < 3)
                    return null;
                var numkeysStr = Encoding.UTF8.GetString(args[1]);
                if (!int.TryParse(numkeysStr, out var numkeys) || numkeys <= 0 || args.Length < 2 + numkeys)
                    return null;
                return args[2];

            default:
                return args[0];
        }
    }

    /// <summary>
    /// Extracts all keys that participate in slot routing for the command.
    /// </summary>
    public static string[] ExtractKeys(string[] command)
    {
        if (command == null || command.Length == 0)
            return Array.Empty<string>();

        var name = command[0].ToUpperInvariant();

        switch (name)
        {
            case "PING":
            case "INFO":
            case "CLUSTER":
            case "ASKING":
            case "READONLY":
            case "READWRITE":
            case "AUTH":
            case "HELLO":
            case "SELECT":
            case "ECHO":
            case "QUIT":
            case "CLIENT":
            case "CONFIG":
            case "DBSIZE":
            case "FLUSHALL":
            case "FLUSHDB":
            case "TIME":
            case "COMMAND":
                return Array.Empty<string>();

            case "EVAL":
            case "EVALSHA":
                return ExtractEvalKeys(command);

            case "XREAD":
            case "XREADGROUP":
                return ExtractXReadKeys(command);

            case "SPUBLISH":
                if (command.Length < 2)
                    return Array.Empty<string>();
                return new[] { command[1] };

            case "RENAME":
            case "RENAMENX":
            case "RPOPLPUSH":
                if (command.Length < 3)
                    return Array.Empty<string>();
                return new[] { command[1], command[2] };

            case "LMOVE":
            case "BLMOVE":
                if (command.Length < 3)
                    return Array.Empty<string>();
                return new[] { command[1], command[2] };

            case "BITOP":
                // BITOP operation destkey key [key ...]
                if (command.Length < 4)
                    return Array.Empty<string>();
                {
                    var bitKeys = new string[command.Length - 2];
                    Array.Copy(command, 2, bitKeys, 0, bitKeys.Length);
                    return bitKeys;
                }

            case "SINTERSTORE":
            case "SUNIONSTORE":
            case "SDIFFSTORE":
                // dest key [key ...]
                if (command.Length < 3)
                    return Array.Empty<string>();
                {
                    var setKeys = new string[command.Length - 1];
                    Array.Copy(command, 1, setKeys, 0, setKeys.Length);
                    return setKeys;
                }

            case "ZINTERSTORE":
            case "ZUNIONSTORE":
            case "ZDIFFSTORE":
                return ExtractZStoreKeys(command);

            case "GEOSEARCHSTORE":
                // destination source [FROMMEMBER|FROMLONLAT] ... — first two args after command are keys
                if (command.Length < 3)
                    return Array.Empty<string>();
                return new[] { command[1], command[2] };

            case "PFMERGE":
                // destkey sourcekey [sourcekey ...]
                if (command.Length < 3)
                    return Array.Empty<string>();
                {
                    var pfKeys = new string[command.Length - 1];
                    Array.Copy(command, 1, pfKeys, 0, pfKeys.Length);
                    return pfKeys;
                }

            default:
                if (command.Length < 2)
                    return Array.Empty<string>();

                if (IsAllKeysCommand(name))
                {
                    var keys = new string[command.Length - 1];
                    Array.Copy(command, 1, keys, 0, keys.Length);
                    return keys;
                }

                if (IsKeyValuePairsCommand(name))
                {
                    var count = (command.Length - 1) / 2;
                    var kvKeys = new string[count];
                    for (var i = 0; i < count; i++)
                        kvKeys[i] = command[1 + i * 2];
                    return kvKeys;
                }

                return new[] { command[1] };
        }
    }

    /// <summary>
    /// Returns whether all keys hash to the same cluster slot.
    /// </summary>
    public static bool AreSameSlot(params string[] keys)
    {
        if (keys == null || keys.Length <= 1)
            return true;

        var slot = Crc16.GetSlot(keys[0]);
        for (var i = 1; i < keys.Length; i++)
        {
            if (Crc16.GetSlot(keys[i]) != slot)
                return false;
        }

        return true;
    }

    /// <summary>
    /// Throws if the command's keys span multiple slots.
    /// </summary>
    public static void ValidateSameSlot(string[] command)
    {
        var keys = ExtractKeys(command);
        if (!AreSameSlot(keys))
            throw new RedisException($"CROSSSLOT Keys in request don't hash to the same slot ({string.Join(", ", keys)})");
    }

    private static string[] ExtractEvalKeys(string[] command)
    {
        if (command.Length < 3 || !int.TryParse(command[2], out var numkeys) || numkeys <= 0)
            return Array.Empty<string>();

        var available = Math.Min(numkeys, command.Length - 3);
        var keys = new string[available];
        Array.Copy(command, 3, keys, 0, available);
        return keys;
    }

    private static string[] ExtractXReadKeys(string[] command)
    {
        for (var i = 1; i < command.Length; i++)
        {
            if (!string.Equals(command[i], "STREAMS", StringComparison.OrdinalIgnoreCase))
                continue;

            var keyCount = (command.Length - i - 1) / 2;
            if (keyCount <= 0)
                return Array.Empty<string>();

            var keys = new string[keyCount];
            Array.Copy(command, i + 1, keys, 0, keyCount);
            return keys;
        }

        return Array.Empty<string>();
    }

    private static string[] ExtractZStoreKeys(string[] command)
    {
        // destination numkeys key [key ...] [WEIGHTS ...]
        if (command.Length < 4 || !int.TryParse(command[2], out var numkeys) || numkeys <= 0)
            return command.Length > 1 ? new[] { command[1] } : Array.Empty<string>();

        var available = Math.Min(numkeys, command.Length - 3);
        var keys = new string[available + 1];
        keys[0] = command[1];
        Array.Copy(command, 3, keys, 1, available);
        return keys;
    }

    private static bool IsAllKeysCommand(string name) =>
        name is "DEL" or "EXISTS" or "MGET" or "TOUCH" or "UNLINK" or "SINTER" or "SUNION" or "SDIFF"
            or "PFCOUNT" or "WATCH";

    private static bool IsKeyValuePairsCommand(string name) =>
        name is "MSET" or "MSETNX";
}
