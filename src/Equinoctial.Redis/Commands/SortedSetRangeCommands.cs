using System;
using System.Collections.Generic;
using System.Globalization;
using System.Threading;
using System.Threading.Tasks;
using Equinoctial.Redis.Protocol;

namespace Equinoctial.Redis.Commands;

/// <summary>
/// Provides Redis sorted set range and aggregate commands.
/// </summary>
public sealed class SortedSetRangeCommands
{
    private readonly ICommandExecutor _executor;

    internal SortedSetRangeCommands(ICommandExecutor executor)
    {
        _executor = executor;
    }

    /// <summary>
    /// Gets a range of members by index.
    /// </summary>
    public async Task<string[]> ZRangeAsync(string key, long start, long stop, CancellationToken ct = default)
    {
        var result = await _executor.ExecuteAsync(new[] { "ZRANGE", key, start.ToString(CultureInfo.InvariantCulture), stop.ToString(CultureInfo.InvariantCulture) }, ct).ConfigureAwait(false);
        result.ThrowIfError();
        return result.AsStringArray() ?? Array.Empty<string>();
    }

    /// <summary>
    /// Gets a range of members by index with scores.
    /// </summary>
    public async Task<(string Member, double Score)[]> ZRangeWithScoresAsync(string key, long start, long stop, CancellationToken ct = default)
    {
        var result = await _executor.ExecuteAsync(new[] { "ZRANGE", key, start.ToString(CultureInfo.InvariantCulture), stop.ToString(CultureInfo.InvariantCulture), "WITHSCORES" }, ct).ConfigureAwait(false);
        result.ThrowIfError();
        return SortedSetHelpers.ParseMembersWithScores(result);
    }

    /// <summary>
    /// Gets a range of members by index in reverse order.
    /// </summary>
    public async Task<string[]> ZRevRangeAsync(string key, long start, long stop, CancellationToken ct = default)
    {
        var result = await _executor.ExecuteAsync(new[] { "ZREVRANGE", key, start.ToString(CultureInfo.InvariantCulture), stop.ToString(CultureInfo.InvariantCulture) }, ct).ConfigureAwait(false);
        result.ThrowIfError();
        return result.AsStringArray() ?? Array.Empty<string>();
    }

    /// <summary>
    /// Gets a range of members by index in reverse order with scores.
    /// </summary>
    public async Task<(string Member, double Score)[]> ZRevRangeWithScoresAsync(string key, long start, long stop, CancellationToken ct = default)
    {
        var result = await _executor.ExecuteAsync(new[] { "ZREVRANGE", key, start.ToString(CultureInfo.InvariantCulture), stop.ToString(CultureInfo.InvariantCulture), "WITHSCORES" }, ct).ConfigureAwait(false);
        result.ThrowIfError();
        return SortedSetHelpers.ParseMembersWithScores(result);
    }

    /// <summary>
    /// Gets members with scores in a score range.
    /// </summary>
    public async Task<string[]> ZRangeByScoreAsync(string key, double min, double max, long? offset = null, long? count = null, CancellationToken ct = default)
    {
        var args = new List<string> { "ZRANGEBYSCORE", key, min.ToString(CultureInfo.InvariantCulture), max.ToString(CultureInfo.InvariantCulture) };

        if (offset.HasValue && count.HasValue)
        {
            args.Add("LIMIT");
            args.Add(offset.Value.ToString(CultureInfo.InvariantCulture));
            args.Add(count.Value.ToString(CultureInfo.InvariantCulture));
        }

        var result = await _executor.ExecuteAsync(args.ToArray(), ct).ConfigureAwait(false);
        result.ThrowIfError();
        return result.AsStringArray() ?? Array.Empty<string>();
    }

    /// <summary>
    /// Gets members with scores in a score range in reverse order.
    /// </summary>
    public async Task<string[]> ZRevRangeByScoreAsync(string key, double max, double min, long? offset = null, long? count = null, CancellationToken ct = default)
    {
        var args = new List<string> { "ZREVRANGEBYSCORE", key, max.ToString(CultureInfo.InvariantCulture), min.ToString(CultureInfo.InvariantCulture) };

        if (offset.HasValue && count.HasValue)
        {
            args.Add("LIMIT");
            args.Add(offset.Value.ToString(CultureInfo.InvariantCulture));
            args.Add(count.Value.ToString(CultureInfo.InvariantCulture));
        }

        var result = await _executor.ExecuteAsync(args.ToArray(), ct).ConfigureAwait(false);
        result.ThrowIfError();
        return result.AsStringArray() ?? Array.Empty<string>();
    }

    /// <summary>
    /// Computes the union of sorted sets and stores the result.
    /// </summary>
    public async Task<long> ZUnionStoreAsync(string destination, string[] keys, double[]? weights = null, AggregateFunction aggregate = AggregateFunction.Sum, CancellationToken ct = default)
    {
        var args = new List<string> { "ZUNIONSTORE", destination, keys.Length.ToString(CultureInfo.InvariantCulture) };
        args.AddRange(keys);

        SortedSetHelpers.AddWeightsAndAggregate(args, weights, aggregate);

        var result = await _executor.ExecuteAsync(args.ToArray(), ct).ConfigureAwait(false);
        result.ThrowIfError();
        return result.AsInteger() ?? throw new RedisException("Unexpected response type");
    }

    /// <summary>
    /// Computes the intersection of sorted sets and stores the result.
    /// </summary>
    public async Task<long> ZInterStoreAsync(string destination, string[] keys, double[]? weights = null, AggregateFunction aggregate = AggregateFunction.Sum, CancellationToken ct = default)
    {
        var args = new List<string> { "ZINTERSTORE", destination, keys.Length.ToString(CultureInfo.InvariantCulture) };
        args.AddRange(keys);

        SortedSetHelpers.AddWeightsAndAggregate(args, weights, aggregate);

        var result = await _executor.ExecuteAsync(args.ToArray(), ct).ConfigureAwait(false);
        result.ThrowIfError();
        return result.AsInteger() ?? throw new RedisException("Unexpected response type");
    }

    /// <summary>
    /// Removes members by rank range.
    /// </summary>
    public async Task<long> ZRemRangeByRankAsync(string key, long start, long stop, CancellationToken ct = default)
    {
        var result = await _executor.ExecuteAsync(new[] { "ZREMRANGEBYRANK", key, start.ToString(CultureInfo.InvariantCulture), stop.ToString(CultureInfo.InvariantCulture) }, ct).ConfigureAwait(false);
        result.ThrowIfError();
        return result.AsInteger() ?? throw new RedisException("Unexpected response type");
    }

    /// <summary>
    /// Removes members by score range.
    /// </summary>
    public async Task<long> ZRemRangeByScoreAsync(string key, double min, double max, CancellationToken ct = default)
    {
        var result = await _executor.ExecuteAsync(new[] { "ZREMRANGEBYSCORE", key, min.ToString(CultureInfo.InvariantCulture), max.ToString(CultureInfo.InvariantCulture) }, ct).ConfigureAwait(false);
        result.ThrowIfError();
        return result.AsInteger() ?? throw new RedisException("Unexpected response type");
    }

    /// <summary>
    /// Removes and returns members with the lowest scores.
    /// </summary>
    public async Task<(string Member, double Score)[]> ZPopMinAsync(string key, int count = 1, CancellationToken ct = default)
    {
        var result = await _executor.ExecuteAsync(new[] { "ZPOPMIN", key, count.ToString(CultureInfo.InvariantCulture) }, ct).ConfigureAwait(false);
        result.ThrowIfError();
        return SortedSetHelpers.ParseMembersWithScores(result);
    }

    /// <summary>
    /// Removes and returns members with the highest scores.
    /// </summary>
    public async Task<(string Member, double Score)[]> ZPopMaxAsync(string key, int count = 1, CancellationToken ct = default)
    {
        var result = await _executor.ExecuteAsync(new[] { "ZPOPMAX", key, count.ToString(CultureInfo.InvariantCulture) }, ct).ConfigureAwait(false);
        result.ThrowIfError();
        return SortedSetHelpers.ParseMembersWithScores(result);
    }

    /// <summary>
    /// Blocking pop of members with lowest scores.
    /// </summary>
    public async Task<(string Key, string Member, double Score)?> BZPopMinAsync(string[] keys, int timeout, CancellationToken ct = default)
    {
        var command = new string[keys.Length + 2];
        command[0] = "BZPOPMIN";
        Array.Copy(keys, 0, command, 1, keys.Length);
        command[keys.Length + 1] = timeout.ToString(CultureInfo.InvariantCulture);

        var result = await _executor.ExecuteAsync(command, ct).ConfigureAwait(false);
        result.ThrowIfError();
        return SortedSetHelpers.ParseBlockingPopResult(result);
    }

    /// <summary>
    /// Blocking pop of members with highest scores.
    /// </summary>
    public async Task<(string Key, string Member, double Score)?> BZPopMaxAsync(string[] keys, int timeout, CancellationToken ct = default)
    {
        var command = new string[keys.Length + 2];
        command[0] = "BZPOPMAX";
        Array.Copy(keys, 0, command, 1, keys.Length);
        command[keys.Length + 1] = timeout.ToString(CultureInfo.InvariantCulture);

        var result = await _executor.ExecuteAsync(command, ct).ConfigureAwait(false);
        result.ThrowIfError();
        return SortedSetHelpers.ParseBlockingPopResult(result);
    }
}
