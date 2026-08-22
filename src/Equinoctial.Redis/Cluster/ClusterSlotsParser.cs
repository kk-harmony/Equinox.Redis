using System.Collections.Generic;
using Equinoctial.Redis.Connection;
using Equinoctial.Redis.Protocol;

namespace Equinoctial.Redis.Cluster;

/// <summary>
/// Parses CLUSTER SLOTS responses into a <see cref="ClusterSlotMap"/>.
/// </summary>
internal static class ClusterSlotsParser
{
    public static void Apply(
        RespValue response,
        ClusterSlotMap slotMap,
        IReadOnlyDictionary<string, string> addressMap)
    {
        if (response.Type != RespType.Array)
            throw new RedisException("Invalid CLUSTER SLOTS response");

        slotMap.Clear();

        var slots = response.AsArray();
        if (slots == null)
            return;

        foreach (var slotRange in slots)
        {
            var rangeArray = slotRange.AsArray();
            if (rangeArray == null || rangeArray.Length < 3)
                continue;

            var startSlot = (int)(rangeArray[0].AsInteger() ?? 0);
            var endSlot = (int)(rangeArray[1].AsInteger() ?? 0);

            for (var i = 2; i < rangeArray.Length; i++)
            {
                var nodeArray = rangeArray[i].AsArray();
                if (nodeArray == null || nodeArray.Length < 2)
                    continue;

                var host = nodeArray[0].AsString() ?? "127.0.0.1";
                var port = (int)(nodeArray[1].AsInteger() ?? 6379);
                var nodeId = nodeArray.Length > 2 ? nodeArray[2].AsString() ?? "" : "";
                var (translatedHost, translatedPort) = TranslateAddress(host, port, addressMap);

                slotMap.AddNode(
                    new ClusterNode(nodeId, translatedHost, translatedPort, isMaster: i == 2),
                    startSlot,
                    endSlot);
            }
        }
    }

    private static (string Host, int Port) TranslateAddress(
        string host,
        int port,
        IReadOnlyDictionary<string, string> addressMap)
    {
        if (!addressMap.TryGetValue($"{host}:{port}", out var translated))
            return (host, port);

        var colonIndex = translated.LastIndexOf(':');
        if (colonIndex <= 0)
            return (host, port);

        return (translated.Substring(0, colonIndex), int.Parse(translated.Substring(colonIndex + 1)));
    }
}
