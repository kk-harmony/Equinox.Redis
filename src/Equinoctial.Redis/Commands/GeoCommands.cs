using System;
using System.Collections.Generic;
using System.Globalization;
using System.Threading;
using System.Threading.Tasks;

namespace Equinoctial.Redis.Commands;

/// <summary>
/// Provides Redis geospatial commands.
/// </summary>
public sealed class GeoCommands
{
    private readonly ICommandExecutor _executor;

    internal GeoCommands(ICommandExecutor executor)
    {
        _executor = executor;
    }

    /// <summary>Adds one or more geospatial items.</summary>
    public Task<long> AddAsync(string key, params GeoEntry[] entries)
        => AddAsync(key, entries, options: null, CancellationToken.None);

    /// <summary>Adds one or more geospatial items.</summary>
    public async Task<long> AddAsync(
        string key,
        GeoEntry[] entries,
        GeoAddOptions? options = null,
        CancellationToken ct = default)
    {
        if (entries == null || entries.Length == 0)
            throw new ArgumentException("At least one entry is required", nameof(entries));

        var args = new List<string> { "GEOADD", key };
        if (options != null)
        {
            if (options.NX) args.Add("NX");
            if (options.XX) args.Add("XX");
            if (options.CH) args.Add("CH");
        }

        foreach (var entry in entries)
        {
            args.Add(entry.Longitude.ToString(CultureInfo.InvariantCulture));
            args.Add(entry.Latitude.ToString(CultureInfo.InvariantCulture));
            args.Add(entry.Member);
        }

        var result = await _executor.ExecuteAsync(args.ToArray(), ct).ConfigureAwait(false);
        result.ThrowIfError();
        return result.AsInteger() ?? throw new RedisException("Unexpected response type");
    }

    /// <summary>Returns the distance between two members.</summary>
    public async Task<double?> DistAsync(
        string key,
        string member1,
        string member2,
        GeoUnit unit = GeoUnit.Meters,
        CancellationToken ct = default)
    {
        var result = await _executor.ExecuteAsync(
            new[] { "GEODIST", key, member1, member2, GeoHelpers.UnitToString(unit) }, ct)
            .ConfigureAwait(false);
        result.ThrowIfError();
        return result.IsNull ? null : result.AsDouble();
    }

    /// <summary>Returns geohash strings for members.</summary>
    public Task<string?[]> HashAsync(string key, params string[] members)
        => HashAsync(key, members, CancellationToken.None);

    /// <summary>Returns geohash strings for members.</summary>
    public async Task<string?[]> HashAsync(string key, string[] members, CancellationToken ct)
    {
        if (members == null || members.Length == 0)
            throw new ArgumentException("At least one member is required", nameof(members));

        var command = new string[members.Length + 2];
        command[0] = "GEOHASH";
        command[1] = key;
        Array.Copy(members, 0, command, 2, members.Length);

        var result = await _executor.ExecuteAsync(command, ct).ConfigureAwait(false);
        result.ThrowIfError();
        return result.AsStringArray() ?? Array.Empty<string?>();
    }

    /// <summary>Returns positions for members.</summary>
    public Task<GeoPosition?[]> PosAsync(string key, params string[] members)
        => PosAsync(key, members, CancellationToken.None);

    /// <summary>Returns positions for members.</summary>
    public async Task<GeoPosition?[]> PosAsync(string key, string[] members, CancellationToken ct)
    {
        if (members == null || members.Length == 0)
            throw new ArgumentException("At least one member is required", nameof(members));

        var command = new string[members.Length + 2];
        command[0] = "GEOPOS";
        command[1] = key;
        Array.Copy(members, 0, command, 2, members.Length);

        var result = await _executor.ExecuteAsync(command, ct).ConfigureAwait(false);
        result.ThrowIfError();
        return GeoHelpers.ParsePositions(result);
    }

    /// <summary>Searches members within a radius or box.</summary>
    public async Task<GeoSearchResult[]> SearchAsync(string key, GeoSearchQuery query, CancellationToken ct = default)
    {
        if (query == null)
            throw new ArgumentNullException(nameof(query));

        var args = new List<string> { "GEOSEARCH", key };
        GeoHelpers.AppendSearchQuery(args, query, includeWithOptions: true);

        var result = await _executor.ExecuteAsync(args.ToArray(), ct).ConfigureAwait(false);
        result.ThrowIfError();
        return GeoHelpers.ParseSearchResults(result, query);
    }

    /// <summary>Stores GEOSEARCH results into a destination key.</summary>
    public async Task<long> SearchStoreAsync(
        string destination,
        string source,
        GeoSearchQuery query,
        bool storeDist = false,
        CancellationToken ct = default)
    {
        if (query == null)
            throw new ArgumentNullException(nameof(query));

        var args = new List<string> { "GEOSEARCHSTORE", destination, source };
        GeoHelpers.AppendSearchQuery(args, query, includeWithOptions: false);
        if (storeDist)
            args.Add("STOREDIST");

        var result = await _executor.ExecuteAsync(args.ToArray(), ct).ConfigureAwait(false);
        result.ThrowIfError();
        return result.AsInteger() ?? throw new RedisException("Unexpected response type");
    }
}
