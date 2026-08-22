using System;
using System.Collections.Generic;
using System.Globalization;
using System.Threading;
using System.Threading.Tasks;
using Equinoctial.Redis.Protocol;

namespace Equinoctial.Redis.Commands;

/// <summary>
/// Provides Redis list commands.
/// </summary>
public sealed class ListCommands
{
    private readonly ICommandExecutor _executor;

    internal ListCommands(ICommandExecutor executor)
    {
        _executor = executor;
    }

    /// <summary>
    /// Pushes values to the head of a list.
    /// </summary>
    public async Task<long> LPushAsync(string key, params string[] values)
    {
        return await LPushAsync(key, values, CancellationToken.None).ConfigureAwait(false);
    }

    /// <summary>
    /// Pushes values to the head of a list.
    /// </summary>
    public async Task<long> LPushAsync(string key, string[] values, CancellationToken ct)
    {
        var command = new string[values.Length + 2];
        command[0] = "LPUSH";
        command[1] = key;
        Array.Copy(values, 0, command, 2, values.Length);

        var result = await _executor.ExecuteAsync(command, ct).ConfigureAwait(false);
        result.ThrowIfError();
        return result.AsInteger() ?? throw new RedisException("Unexpected response type");
    }

    /// <summary>
    /// Pushes a value to the head of a list only if it exists.
    /// </summary>
    public async Task<long> LPushXAsync(string key, string value, CancellationToken ct = default)
    {
        var result = await _executor.ExecuteAsync(new[] { "LPUSHX", key, value }, ct).ConfigureAwait(false);
        result.ThrowIfError();
        return result.AsInteger() ?? throw new RedisException("Unexpected response type");
    }

    /// <summary>
    /// Pushes values to the tail of a list.
    /// </summary>
    public async Task<long> RPushAsync(string key, params string[] values)
    {
        return await RPushAsync(key, values, CancellationToken.None).ConfigureAwait(false);
    }

    /// <summary>
    /// Pushes values to the tail of a list.
    /// </summary>
    public async Task<long> RPushAsync(string key, string[] values, CancellationToken ct)
    {
        var command = new string[values.Length + 2];
        command[0] = "RPUSH";
        command[1] = key;
        Array.Copy(values, 0, command, 2, values.Length);

        var result = await _executor.ExecuteAsync(command, ct).ConfigureAwait(false);
        result.ThrowIfError();
        return result.AsInteger() ?? throw new RedisException("Unexpected response type");
    }

    /// <summary>
    /// Pushes a value to the tail of a list only if it exists.
    /// </summary>
    public async Task<long> RPushXAsync(string key, string value, CancellationToken ct = default)
    {
        var result = await _executor.ExecuteAsync(new[] { "RPUSHX", key, value }, ct).ConfigureAwait(false);
        result.ThrowIfError();
        return result.AsInteger() ?? throw new RedisException("Unexpected response type");
    }

    /// <summary>
    /// Removes and returns the first element of a list.
    /// </summary>
    public async Task<string?> LPopAsync(string key, CancellationToken ct = default)
    {
        var result = await _executor.ExecuteAsync(new[] { "LPOP", key }, ct).ConfigureAwait(false);
        result.ThrowIfError();
        return result.AsString();
    }

    /// <summary>
    /// Removes and returns the first count elements of a list.
    /// </summary>
    public async Task<string[]> LPopAsync(string key, int count, CancellationToken ct = default)
    {
        var result = await _executor.ExecuteAsync(new[] { "LPOP", key, count.ToString(CultureInfo.InvariantCulture) }, ct).ConfigureAwait(false);
        result.ThrowIfError();
        return result.AsStringArray() ?? Array.Empty<string>();
    }

    /// <summary>
    /// Removes and returns the last element of a list.
    /// </summary>
    public async Task<string?> RPopAsync(string key, CancellationToken ct = default)
    {
        var result = await _executor.ExecuteAsync(new[] { "RPOP", key }, ct).ConfigureAwait(false);
        result.ThrowIfError();
        return result.AsString();
    }

    /// <summary>
    /// Removes and returns the last count elements of a list.
    /// </summary>
    public async Task<string[]> RPopAsync(string key, int count, CancellationToken ct = default)
    {
        var result = await _executor.ExecuteAsync(new[] { "RPOP", key, count.ToString(CultureInfo.InvariantCulture) }, ct).ConfigureAwait(false);
        result.ThrowIfError();
        return result.AsStringArray() ?? Array.Empty<string>();
    }

    /// <summary>
    /// Removes the last element in a list and pushes it to another list.
    /// </summary>
    public async Task<string?> RPopLPushAsync(string source, string destination, CancellationToken ct = default)
    {
        var result = await _executor.ExecuteAsync(new[] { "RPOPLPUSH", source, destination }, ct).ConfigureAwait(false);
        result.ThrowIfError();
        return result.AsString();
    }

    /// <summary>
    /// Moves elements from one list to another (Redis 6.2+).
    /// </summary>
    public async Task<string?> LMoveAsync(string source, string destination, ListSide sourceSide, ListSide destSide, CancellationToken ct = default)
    {
        var result = await _executor.ExecuteAsync(new[] { "LMOVE", source, destination, sourceSide.ToString().ToUpperInvariant(), destSide.ToString().ToUpperInvariant() }, ct).ConfigureAwait(false);
        result.ThrowIfError();
        return result.AsString();
    }

    /// <summary>
    /// Gets the length of a list.
    /// </summary>
    public async Task<long> LLenAsync(string key, CancellationToken ct = default)
    {
        var result = await _executor.ExecuteAsync(new[] { "LLEN", key }, ct).ConfigureAwait(false);
        result.ThrowIfError();
        return result.AsInteger() ?? 0;
    }

    /// <summary>
    /// Gets a range of elements from a list.
    /// </summary>
    public async Task<string[]> LRangeAsync(string key, int start, int stop, CancellationToken ct = default)
    {
        var result = await _executor.ExecuteAsync(new[] { "LRANGE", key, start.ToString(CultureInfo.InvariantCulture), stop.ToString(CultureInfo.InvariantCulture) }, ct).ConfigureAwait(false);
        result.ThrowIfError();
        return result.AsStringArray() ?? Array.Empty<string>();
    }

    /// <summary>
    /// Gets an element from a list by index.
    /// </summary>
    public async Task<string?> LIndexAsync(string key, int index, CancellationToken ct = default)
    {
        var result = await _executor.ExecuteAsync(new[] { "LINDEX", key, index.ToString(CultureInfo.InvariantCulture) }, ct).ConfigureAwait(false);
        result.ThrowIfError();
        return result.AsString();
    }

    /// <summary>
    /// Sets the value of an element in a list by index.
    /// </summary>
    public async Task<bool> LSetAsync(string key, int index, string value, CancellationToken ct = default)
    {
        var result = await _executor.ExecuteAsync(new[] { "LSET", key, index.ToString(CultureInfo.InvariantCulture), value }, ct).ConfigureAwait(false);
        result.ThrowIfError();
        return result.IsOk;
    }

    /// <summary>
    /// Inserts an element before or after another element in a list.
    /// </summary>
    public async Task<long> LInsertAsync(string key, ListInsertPosition position, string pivot, string value, CancellationToken ct = default)
    {
        var result = await _executor.ExecuteAsync(new[] { "LINSERT", key, position.ToString().ToUpperInvariant(), pivot, value }, ct).ConfigureAwait(false);
        result.ThrowIfError();
        return result.AsInteger() ?? -1;
    }

    /// <summary>
    /// Removes elements from a list.
    /// </summary>
    public async Task<long> LRemAsync(string key, int count, string value, CancellationToken ct = default)
    {
        var result = await _executor.ExecuteAsync(new[] { "LREM", key, count.ToString(CultureInfo.InvariantCulture), value }, ct).ConfigureAwait(false);
        result.ThrowIfError();
        return result.AsInteger() ?? 0;
    }

    /// <summary>
    /// Trims a list to the specified range.
    /// </summary>
    public async Task<bool> LTrimAsync(string key, int start, int stop, CancellationToken ct = default)
    {
        var result = await _executor.ExecuteAsync(new[] { "LTRIM", key, start.ToString(CultureInfo.InvariantCulture), stop.ToString(CultureInfo.InvariantCulture) }, ct).ConfigureAwait(false);
        result.ThrowIfError();
        return result.IsOk;
    }

    /// <summary>
    /// Blocking pop from the head of a list.
    /// </summary>
    public async Task<(string Key, string Value)?> BLPopAsync(string[] keys, int timeout, CancellationToken ct = default)
    {
        var command = new string[keys.Length + 2];
        command[0] = "BLPOP";
        Array.Copy(keys, 0, command, 1, keys.Length);
        command[keys.Length + 1] = timeout.ToString(CultureInfo.InvariantCulture);

        var result = await _executor.ExecuteAsync(command, ct).ConfigureAwait(false);
        result.ThrowIfError();
        var array = result.AsArray();
        
        if (array == null || array.Length < 2)
            return null;

        return (array[0].AsString()!, array[1].AsString()!);
    }

    /// <summary>
    /// Blocking pop from the tail of a list.
    /// </summary>
    public async Task<(string Key, string Value)?> BRPopAsync(string[] keys, int timeout, CancellationToken ct = default)
    {
        var command = new string[keys.Length + 2];
        command[0] = "BRPOP";
        Array.Copy(keys, 0, command, 1, keys.Length);
        command[keys.Length + 1] = timeout.ToString(CultureInfo.InvariantCulture);

        var result = await _executor.ExecuteAsync(command, ct).ConfigureAwait(false);
        result.ThrowIfError();
        var array = result.AsArray();
        
        if (array == null || array.Length < 2)
            return null;

        return (array[0].AsString()!, array[1].AsString()!);
    }

    /// <summary>
    /// Blocking pop from source and push to destination.
    /// </summary>
    public async Task<string?> BRPopLPushAsync(string source, string destination, int timeout, CancellationToken ct = default)
    {
        var result = await _executor.ExecuteAsync(new[] { "BRPOPLPUSH", source, destination, timeout.ToString(CultureInfo.InvariantCulture) }, ct).ConfigureAwait(false);
        result.ThrowIfError();
        return result.AsString();
    }

    /// <summary>
    /// Gets the position of an element in a list (Redis 6.0.6+).
    /// </summary>
    public async Task<long?> LPosAsync(string key, string element, int? rank = null, int? count = null, int? maxLen = null, CancellationToken ct = default)
    {
        var args = new List<string> { "LPOS", key, element };

        if (rank.HasValue)
        {
            args.Add("RANK");
            args.Add(rank.Value.ToString(CultureInfo.InvariantCulture));
        }

        if (count.HasValue)
        {
            args.Add("COUNT");
            args.Add(count.Value.ToString(CultureInfo.InvariantCulture));
        }

        if (maxLen.HasValue)
        {
            args.Add("MAXLEN");
            args.Add(maxLen.Value.ToString(CultureInfo.InvariantCulture));
        }

        var result = await _executor.ExecuteAsync(args.ToArray(), ct).ConfigureAwait(false);
        result.ThrowIfError();
        return result.AsInteger();
    }
}
