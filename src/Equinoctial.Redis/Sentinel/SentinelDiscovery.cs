using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Equinoctial.Redis.Connection;
using Equinoctial.Redis.Protocol;

namespace Equinoctial.Redis.Sentinel;

/// <summary>
/// Discovers Redis master and replica addresses via Sentinel.
/// </summary>
internal static class SentinelDiscovery
{
    public static async Task<(string Host, int Port)> GetMasterAddressAsync(
        IReadOnlyList<(string Host, int Port)> sentinels,
        string masterName,
        Func<string, int, CancellationToken, Task<RedisConnection>> connect,
        CancellationToken ct)
    {
        Exception? lastException = null;

        foreach (var (sentinelHost, sentinelPort) in sentinels)
        {
            try
            {
                using var conn = await connect(sentinelHost, sentinelPort, ct).ConfigureAwait(false);
                var result = await conn.ExecuteAsync(
                        new[] { "SENTINEL", "GET-MASTER-ADDR-BY-NAME", masterName }, ct)
                    .ConfigureAwait(false);

                var resultArray = result.AsArray();
                if (result.Type == RespType.Array && resultArray?.Length == 2)
                    return (resultArray[0].AsString()!, int.Parse(resultArray[1].AsString()!));
            }
            catch (Exception ex)
            {
                lastException = ex;
            }
        }

        throw new RedisConnectionException(
            $"Failed to get master address for '{masterName}' from any sentinel",
            lastException ?? new RedisConnectionException("No sentinels available"));
    }

    public static async Task<List<(string Host, int Port)>> GetReplicaAddressesAsync(
        IReadOnlyList<(string Host, int Port)> sentinels,
        string masterName,
        Func<string, int, CancellationToken, Task<RedisConnection>> connect,
        CancellationToken ct)
    {
        foreach (var (sentinelHost, sentinelPort) in sentinels)
        {
            try
            {
                using var conn = await connect(sentinelHost, sentinelPort, ct).ConfigureAwait(false);
                var result = await conn.ExecuteAsync(
                        new[] { "SENTINEL", "REPLICAS", masterName }, ct)
                    .ConfigureAwait(false);
                return ParseReplicas(result);
            }
            catch
            {
                // Try next sentinel
            }
        }

        return new List<(string Host, int Port)>();
    }

    private static List<(string Host, int Port)> ParseReplicas(RespValue result)
    {
        var replicas = new List<(string Host, int Port)>();
        var replicaArray = result.AsArray();
        if (result.Type != RespType.Array || replicaArray == null)
            return replicas;

        foreach (var replicaInfo in replicaArray)
        {
            var dict = ParseInfoArray(replicaInfo);
            if (dict.TryGetValue("ip", out var ip) && dict.TryGetValue("port", out var portStr))
                replicas.Add((ip, int.Parse(portStr)));
        }

        return replicas;
    }

    private static Dictionary<string, string> ParseInfoArray(RespValue value)
    {
        var dict = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        var array = value.AsArray();
        if (value.Type != RespType.Array || array == null)
            return dict;

        for (var i = 0; i < array.Length - 1; i += 2)
        {
            var key = array[i].AsString();
            var val = array[i + 1].AsString();
            if (key != null && val != null)
                dict[key] = val;
        }

        return dict;
    }
}
