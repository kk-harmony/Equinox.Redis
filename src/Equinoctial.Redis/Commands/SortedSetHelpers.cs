using System;
using System.Collections.Generic;
using System.Globalization;
using Equinoctial.Redis.Protocol;

namespace Equinoctial.Redis.Commands;

/// <summary>
/// Helper methods for sorted set operations.
/// </summary>
internal static class SortedSetHelpers
{
    public static (string Member, double Score)[] ParseMembersWithScores(RespValue result)
    {
        var array = result.AsArray();
        if (array == null || array.Length == 0)
            return Array.Empty<(string, double)>();

        var members = new List<(string, double)>();

        // RESP3 / nested: [[member, score], ...]
        if (array[0].AsArray() != null)
        {
            foreach (var item in array)
            {
                var pair = item.AsArray();
                if (pair == null || pair.Length < 2)
                    continue;
                var member = pair[0].AsString();
                if (member == null)
                    continue;
                members.Add((member, ParseScore(pair[1])));
            }

            return members.ToArray();
        }

        // RESP2 flat: [member, score, member, score, ...]
        for (var i = 0; i < array.Length - 1; i += 2)
        {
            var member = array[i].AsString();
            if (member != null)
                members.Add((member, ParseScore(array[i + 1])));
        }

        return members.ToArray();
    }

    private static double ParseScore(RespValue value)
        => value.AsDouble()
           ?? double.Parse(value.AsString() ?? "0", CultureInfo.InvariantCulture);

    public static (string Key, string Member, double Score)? ParseBlockingPopResult(RespValue result)
    {
        var array = result.AsArray();

        if (array == null || array.Length < 3)
            return null;

        return (
            array[0].AsString()!,
            array[1].AsString()!,
            ParseScore(array[2]));
    }

    public static void AddWeightsAndAggregate(List<string> args, double[]? weights, AggregateFunction aggregate)
    {
        if (weights != null && weights.Length > 0)
        {
            args.Add("WEIGHTS");
            foreach (var w in weights)
                args.Add(w.ToString(CultureInfo.InvariantCulture));
        }

        if (aggregate != AggregateFunction.Sum)
        {
            args.Add("AGGREGATE");
            args.Add(aggregate.ToString().ToUpperInvariant());
        }
    }

    public static (long Cursor, (string Member, double Score)[] Members) ParseScanResult(RespValue result)
    {
        var array = result.AsArray();
        
        if (array == null || array.Length < 2)
            return (0, Array.Empty<(string, double)>());

        var newCursor = long.Parse(array[0].AsString() ?? "0", CultureInfo.InvariantCulture);
        var membersArray = array[1].AsArray();
        
        if (membersArray == null)
            return (newCursor, Array.Empty<(string, double)>());

        var members = new List<(string, double)>();
        for (var i = 0; i < membersArray.Length - 1; i += 2)
        {
            var member = membersArray[i].AsString();
            var score = double.Parse(membersArray[i + 1].AsString() ?? "0", CultureInfo.InvariantCulture);
            if (member != null)
                members.Add((member, score));
        }
        
        return (newCursor, members.ToArray());
    }
}
