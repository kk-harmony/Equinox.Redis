using System;
using System.Collections.Generic;
using Equinoctial.Redis.Protocol;

namespace Equinoctial.Redis.Commands;

/// <summary>
/// Helper methods for parsing stream responses (RESP2 arrays and RESP3 maps).
/// </summary>
internal static class StreamHelpers
{
    public static StreamReadResult? ParseStreamReadResult(RespValue result)
    {
        if (result.IsNull)
            return null;

        var results = ParseAllStreamReadResults(result);
        return results.Length > 0 ? results[0] : null;
    }

    public static StreamReadResult[] ParseAllStreamReadResults(RespValue result)
    {
        if (result.IsNull)
            return Array.Empty<StreamReadResult>();

        // RESP3: map of stream-key → entries
        if (result.Type == RespType.Map)
        {
            var pairs = result.AsArray();
            if (pairs == null || pairs.Length == 0)
                return Array.Empty<StreamReadResult>();

            var mapResults = new List<StreamReadResult>(pairs.Length / 2);
            for (var i = 0; i + 1 < pairs.Length; i += 2)
            {
                mapResults.Add(new StreamReadResult
                {
                    Key = pairs[i].AsString() ?? string.Empty,
                    Entries = ParseStreamEntriesFromArray(pairs[i + 1].AsArray())
                });
            }

            return mapResults.ToArray();
        }

        var outerArray = result.AsArray();
        if (outerArray == null || outerArray.Length == 0)
            return Array.Empty<StreamReadResult>();

        var results = new List<StreamReadResult>();
        foreach (var streamData in outerArray)
        {
            var streamArray = streamData.AsArray();
            if (streamArray != null && streamArray.Length >= 2)
            {
                results.Add(new StreamReadResult
                {
                    Key = streamArray[0].AsString() ?? string.Empty,
                    Entries = ParseStreamEntriesFromArray(streamArray[1].AsArray())
                });
            }
        }

        return results.ToArray();
    }

    public static StreamEntry[] ParseStreamEntries(RespValue result)
        => ParseStreamEntriesFromArray(result.AsArray());

    public static StreamEntry[] ParseStreamEntriesFromArray(RespValue[]? array)
    {
        if (array == null)
            return Array.Empty<StreamEntry>();

        var entries = new List<StreamEntry>();
        foreach (var entry in array)
        {
            var entryArray = entry.AsArray();
            if (entryArray != null && entryArray.Length >= 2)
                entries.Add(ParseSingleEntry(entryArray));
        }

        return entries.ToArray();
    }

    public static StreamEntry ParseSingleEntry(RespValue[] entryArray)
    {
        var id = entryArray[0].AsString() ?? string.Empty;
        var fields = new Dictionary<string, string>();
        var fieldsArray = entryArray[1].AsArray();

        if (fieldsArray != null)
        {
            for (var i = 0; i < fieldsArray.Length - 1; i += 2)
            {
                var fieldKey = fieldsArray[i].AsString();
                if (fieldKey != null)
                    fields[fieldKey] = fieldsArray[i + 1].AsString() ?? string.Empty;
            }
        }

        return new StreamEntry { Id = id, Fields = fields };
    }

    public static PendingEntry[] ParsePendingEntries(RespValue result)
    {
        var array = result.AsArray();
        if (array == null)
            return Array.Empty<PendingEntry>();

        var entries = new List<PendingEntry>();
        foreach (var item in array)
        {
            var itemArray = item.AsArray();
            if (itemArray != null && itemArray.Length >= 4)
            {
                entries.Add(new PendingEntry
                {
                    Id = itemArray[0].AsString() ?? string.Empty,
                    Consumer = itemArray[1].AsString() ?? string.Empty,
                    IdleTimeMs = itemArray[2].AsInteger() ?? 0,
                    DeliveryCount = itemArray[3].AsInteger() ?? 0
                });
            }
        }

        return entries.ToArray();
    }
}
