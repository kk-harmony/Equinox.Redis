using System;
using System.Collections.Generic;
using System.Globalization;
using System.Threading;
using System.Threading.Tasks;
using Equinoctial.Redis.Protocol;

namespace Equinoctial.Redis.Commands;

/// <summary>
/// Provides Redis sorted set commands.
/// </summary>
public sealed class SortedSetCommands
{
    private readonly ICommandExecutor _executor;
    private SortedSetRangeCommands? _range;

    internal SortedSetCommands(ICommandExecutor executor)
    {
        _executor = executor;
    }

    /// <summary>
    /// Gets range and aggregate operations.
    /// </summary>
    public SortedSetRangeCommands Range => _range ??= new SortedSetRangeCommands(_executor);

    /// <summary>
    /// Adds members to a sorted set.
    /// </summary>
    public async Task<long> ZAddAsync(string key, params (double Score, string Member)[] members)
    {
        return await ZAddAsync(key, members, ZAddCondition.None, false, false, CancellationToken.None).ConfigureAwait(false);
    }

    /// <summary>
    /// Adds members to a sorted set with options.
    /// </summary>
    public async Task<long> ZAddAsync(string key, (double Score, string Member)[] members, ZAddCondition condition = ZAddCondition.None, bool changed = false, bool gt = false, CancellationToken ct = default)
    {
        var args = new List<string> { "ZADD", key };

        if (condition == ZAddCondition.NotExists)
            args.Add("NX");
        else if (condition == ZAddCondition.Exists)
            args.Add("XX");

        if (gt)
            args.Add("GT");

        if (changed)
            args.Add("CH");

        foreach (var (score, member) in members)
        {
            args.Add(score.ToString(CultureInfo.InvariantCulture));
            args.Add(member);
        }

        var result = await _executor.ExecuteAsync(args.ToArray(), ct).ConfigureAwait(false);
        result.ThrowIfError();
        return result.AsInteger() ?? throw new RedisException("Unexpected response type");
    }

    /// <summary>
    /// Removes members from a sorted set.
    /// </summary>
    public async Task<long> ZRemAsync(string key, params string[] members)
    {
        return await ZRemAsync(key, members, CancellationToken.None).ConfigureAwait(false);
    }

    /// <summary>
    /// Removes members from a sorted set.
    /// </summary>
    public async Task<long> ZRemAsync(string key, string[] members, CancellationToken ct)
    {
        var command = new string[members.Length + 2];
        command[0] = "ZREM";
        command[1] = key;
        Array.Copy(members, 0, command, 2, members.Length);

        var result = await _executor.ExecuteAsync(command, ct).ConfigureAwait(false);
        result.ThrowIfError();
        return result.AsInteger() ?? throw new RedisException("Unexpected response type");
    }

    /// <summary>
    /// Gets the score of a member in a sorted set.
    /// </summary>
    public async Task<double?> ZScoreAsync(string key, string member, CancellationToken ct = default)
    {
        var result = await _executor.ExecuteAsync(new[] { "ZSCORE", key, member }, ct).ConfigureAwait(false);
        result.ThrowIfError();
        var str = result.AsString();
        return str != null ? double.Parse(str, CultureInfo.InvariantCulture) : (double?)null;
    }

    /// <summary>
    /// Gets the scores of multiple members (Redis 6.2+).
    /// </summary>
    public async Task<double?[]> ZMScoreAsync(string key, string[] members, CancellationToken ct = default)
    {
        var command = new string[members.Length + 2];
        command[0] = "ZMSCORE";
        command[1] = key;
        Array.Copy(members, 0, command, 2, members.Length);

        var result = await _executor.ExecuteAsync(command, ct).ConfigureAwait(false);
        result.ThrowIfError();
        var array = result.AsArray();
        
        if (array == null)
            return Array.Empty<double?>();

        var scores = new double?[array.Length];
        for (var i = 0; i < array.Length; i++)
        {
            var str = array[i].AsString();
            scores[i] = str != null ? double.Parse(str, CultureInfo.InvariantCulture) : (double?)null;
        }
        return scores;
    }

    /// <summary>
    /// Gets the rank of a member in a sorted set (lowest score = 0).
    /// </summary>
    public async Task<long?> ZRankAsync(string key, string member, CancellationToken ct = default)
    {
        var result = await _executor.ExecuteAsync(new[] { "ZRANK", key, member }, ct).ConfigureAwait(false);
        result.ThrowIfError();
        return result.AsInteger();
    }

    /// <summary>
    /// Gets the reverse rank of a member (highest score = 0).
    /// </summary>
    public async Task<long?> ZRevRankAsync(string key, string member, CancellationToken ct = default)
    {
        var result = await _executor.ExecuteAsync(new[] { "ZREVRANK", key, member }, ct).ConfigureAwait(false);
        result.ThrowIfError();
        return result.AsInteger();
    }

    /// <summary>
    /// Gets the number of members in a sorted set.
    /// </summary>
    public async Task<long> ZCardAsync(string key, CancellationToken ct = default)
    {
        var result = await _executor.ExecuteAsync(new[] { "ZCARD", key }, ct).ConfigureAwait(false);
        result.ThrowIfError();
        return result.AsInteger() ?? 0;
    }

    /// <summary>
    /// Gets the count of members in a score range.
    /// </summary>
    public async Task<long> ZCountAsync(string key, double min, double max, CancellationToken ct = default)
    {
        var result = await _executor.ExecuteAsync(new[] { "ZCOUNT", key, min.ToString(CultureInfo.InvariantCulture), max.ToString(CultureInfo.InvariantCulture) }, ct).ConfigureAwait(false);
        result.ThrowIfError();
        return result.AsInteger() ?? 0;
    }

    /// <summary>
    /// Increments the score of a member.
    /// </summary>
    public async Task<double> ZIncrByAsync(string key, double increment, string member, CancellationToken ct = default)
    {
        var result = await _executor.ExecuteAsync(new[] { "ZINCRBY", key, increment.ToString(CultureInfo.InvariantCulture), member }, ct).ConfigureAwait(false);
        result.ThrowIfError();
        return double.Parse(result.AsString() ?? "0", CultureInfo.InvariantCulture);
    }

    /// <summary>
    /// Incrementally iterates over a sorted set.
    /// </summary>
    public async Task<(long Cursor, (string Member, double Score)[] Members)> ZScanAsync(string key, long cursor, string? pattern = null, int? count = null, CancellationToken ct = default)
    {
        var args = new List<string> { "ZSCAN", key, cursor.ToString(CultureInfo.InvariantCulture) };

        if (!string.IsNullOrEmpty(pattern))
        {
            args.Add("MATCH");
            args.Add(pattern);
        }

        if (count.HasValue)
        {
            args.Add("COUNT");
            args.Add(count.Value.ToString(CultureInfo.InvariantCulture));
        }

        var result = await _executor.ExecuteAsync(args.ToArray(), ct).ConfigureAwait(false);
        result.ThrowIfError();
        return SortedSetHelpers.ParseScanResult(result);
    }

    /// <summary>
    /// Gets a range of members by index.
    /// </summary>
    public Task<string[]> ZRangeAsync(string key, long start, long stop, CancellationToken ct = default)
        => Range.ZRangeAsync(key, start, stop, ct);

    /// <summary>
    /// Gets a range of members by index in reverse order.
    /// </summary>
    public Task<string[]> ZRevRangeAsync(string key, long start, long stop, CancellationToken ct = default)
        => Range.ZRevRangeAsync(key, start, stop, ct);
}
