using System;
using System.Collections.Generic;
using System.Globalization;
using Equinoctial.Redis.Protocol;

namespace Equinoctial.Redis.Commands;

/// <summary>
/// Helpers for encoding geo command arguments and parsing geo replies.
/// </summary>
internal static class GeoHelpers
{
    public static string UnitToString(GeoUnit unit) => unit switch
    {
        GeoUnit.Meters => "M",
        GeoUnit.Kilometers => "KM",
        GeoUnit.Feet => "FT",
        GeoUnit.Miles => "MI",
        _ => "M"
    };

    public static void AppendSearchQuery(List<string> args, GeoSearchQuery query, bool includeWithOptions)
    {
        if (!string.IsNullOrEmpty(query.FromMember))
        {
            args.Add("FROMMEMBER");
            args.Add(query.FromMember!);
        }
        else if (query.FromLonLat.HasValue)
        {
            var (lon, lat) = query.FromLonLat.Value;
            args.Add("FROMLONLAT");
            args.Add(lon.ToString(CultureInfo.InvariantCulture));
            args.Add(lat.ToString(CultureInfo.InvariantCulture));
        }
        else
        {
            throw new ArgumentException("GeoSearchQuery requires FromMember or FromLonLat");
        }

        if (query.ByRadius.HasValue)
        {
            var (radius, unit) = query.ByRadius.Value;
            args.Add("BYRADIUS");
            args.Add(radius.ToString(CultureInfo.InvariantCulture));
            args.Add(UnitToString(unit));
        }
        else if (query.ByBox.HasValue)
        {
            var (width, height, unit) = query.ByBox.Value;
            args.Add("BYBOX");
            args.Add(width.ToString(CultureInfo.InvariantCulture));
            args.Add(height.ToString(CultureInfo.InvariantCulture));
            args.Add(UnitToString(unit));
        }
        else
        {
            throw new ArgumentException("GeoSearchQuery requires ByRadius or ByBox");
        }

        args.Add(query.Ascending ? "ASC" : "DESC");

        if (query.Count.HasValue)
        {
            args.Add("COUNT");
            args.Add(query.Count.Value.ToString(CultureInfo.InvariantCulture));
            if (query.Any)
                args.Add("ANY");
        }

        if (!includeWithOptions)
            return;

        if (query.WithCoord)
            args.Add("WITHCOORD");
        if (query.WithDist)
            args.Add("WITHDIST");
        if (query.WithHash)
            args.Add("WITHHASH");
    }

    public static GeoSearchResult[] ParseSearchResults(RespValue result, GeoSearchQuery query)
    {
        var array = result.AsArray();
        if (array == null || array.Length == 0)
            return Array.Empty<GeoSearchResult>();

        var withExtras = query.WithCoord || query.WithDist || query.WithHash;
        var results = new GeoSearchResult[array.Length];

        for (var i = 0; i < array.Length; i++)
        {
            if (!withExtras)
            {
                results[i] = new GeoSearchResult(array[i].AsString() ?? string.Empty);
                continue;
            }

            results[i] = ParseResultRow(array[i], query);
        }

        return results;
    }

    private static GeoSearchResult ParseResultRow(RespValue row, GeoSearchQuery query)
    {
        var parts = row.AsArray();
        if (parts == null || parts.Length == 0)
            return new GeoSearchResult(row.AsString() ?? string.Empty);

        var member = parts[0].AsString() ?? string.Empty;
        double? distance = null;
        GeoPosition? position = null;
        long? hash = null;
        var idx = 1;

        if (query.WithDist && idx < parts.Length)
        {
            distance = parts[idx].AsDouble();
            idx++;
        }

        if (query.WithHash && idx < parts.Length)
        {
            hash = parts[idx].AsInteger();
            idx++;
        }

        if (query.WithCoord && idx < parts.Length)
        {
            var coords = parts[idx].AsArray();
            if (coords != null && coords.Length >= 2)
            {
                position = new GeoPosition(
                    coords[0].AsDouble() ?? 0,
                    coords[1].AsDouble() ?? 0);
            }
        }

        return new GeoSearchResult(member, distance, position, hash);
    }

    public static GeoPosition?[] ParsePositions(RespValue result)
    {
        var array = result.AsArray() ?? Array.Empty<RespValue>();
        var positions = new GeoPosition?[array.Length];
        for (var i = 0; i < array.Length; i++)
        {
            if (array[i].IsNull)
            {
                positions[i] = null;
                continue;
            }

            var coords = array[i].AsArray();
            if (coords == null || coords.Length < 2)
            {
                positions[i] = null;
                continue;
            }

            positions[i] = new GeoPosition(
                coords[0].AsDouble() ?? 0,
                coords[1].AsDouble() ?? 0);
        }

        return positions;
    }
}
