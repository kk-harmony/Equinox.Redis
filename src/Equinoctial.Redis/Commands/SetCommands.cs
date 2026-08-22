using System;
using System.Collections.Generic;
using System.Globalization;
using System.Threading;
using System.Threading.Tasks;
using Equinoctial.Redis.Protocol;

namespace Equinoctial.Redis.Commands;

/// <summary>
/// Provides Redis set commands.
/// </summary>
public sealed class SetCommands
{
    private readonly ICommandExecutor _executor;

    internal SetCommands(ICommandExecutor executor)
    {
        _executor = executor;
    }

    /// <summary>
    /// Adds members to a set.
    /// </summary>
    public async Task<long> SAddAsync(string key, params string[] members)
    {
        return await SAddAsync(key, members, CancellationToken.None).ConfigureAwait(false);
    }

    /// <summary>
    /// Adds members to a set.
    /// </summary>
    public async Task<long> SAddAsync(string key, string[] members, CancellationToken ct)
    {
        var command = new string[members.Length + 2];
        command[0] = "SADD";
        command[1] = key;
        Array.Copy(members, 0, command, 2, members.Length);

        var result = await _executor.ExecuteAsync(command, ct).ConfigureAwait(false);
        result.ThrowIfError();
        return result.AsInteger() ?? throw new RedisException("Unexpected response type");
    }

    /// <summary>
    /// Removes members from a set.
    /// </summary>
    public async Task<long> SRemAsync(string key, params string[] members)
    {
        return await SRemAsync(key, members, CancellationToken.None).ConfigureAwait(false);
    }

    /// <summary>
    /// Removes members from a set.
    /// </summary>
    public async Task<long> SRemAsync(string key, string[] members, CancellationToken ct)
    {
        var command = new string[members.Length + 2];
        command[0] = "SREM";
        command[1] = key;
        Array.Copy(members, 0, command, 2, members.Length);

        var result = await _executor.ExecuteAsync(command, ct).ConfigureAwait(false);
        result.ThrowIfError();
        return result.AsInteger() ?? throw new RedisException("Unexpected response type");
    }

    /// <summary>
    /// Gets all members of a set.
    /// </summary>
    public async Task<string[]> SMembersAsync(string key, CancellationToken ct = default)
    {
        var result = await _executor.ExecuteAsync(new[] { "SMEMBERS", key }, ct).ConfigureAwait(false);
        result.ThrowIfError();
        return result.AsStringArray() ?? Array.Empty<string>();
    }

    /// <summary>
    /// Checks if a member exists in a set.
    /// </summary>
    public async Task<bool> SIsMemberAsync(string key, string member, CancellationToken ct = default)
    {
        var result = await _executor.ExecuteAsync(new[] { "SISMEMBER", key, member }, ct).ConfigureAwait(false);
        result.ThrowIfError();
        return result.AsInteger() == 1;
    }

    /// <summary>
    /// Checks if multiple members exist in a set (Redis 6.2+).
    /// </summary>
    public async Task<long[]> SMIsMemberAsync(string key, string[] members, CancellationToken ct = default)
    {
        var command = new string[members.Length + 2];
        command[0] = "SMISMEMBER";
        command[1] = key;
        Array.Copy(members, 0, command, 2, members.Length);

        var result = await _executor.ExecuteAsync(command, ct).ConfigureAwait(false);
        result.ThrowIfError();
        var array = result.AsArray();
        
        if (array == null)
            return Array.Empty<long>();

        var results = new long[array.Length];
        for (var i = 0; i < array.Length; i++)
        {
            results[i] = array[i].AsInteger() ?? 0;
        }
        return results;
    }

    /// <summary>
    /// Gets the number of members in a set.
    /// </summary>
    public async Task<long> SCardAsync(string key, CancellationToken ct = default)
    {
        var result = await _executor.ExecuteAsync(new[] { "SCARD", key }, ct).ConfigureAwait(false);
        result.ThrowIfError();
        return result.AsInteger() ?? 0;
    }

    /// <summary>
    /// Removes and returns a random member from a set.
    /// </summary>
    public async Task<string?> SPopAsync(string key, CancellationToken ct = default)
    {
        var result = await _executor.ExecuteAsync(new[] { "SPOP", key }, ct).ConfigureAwait(false);
        result.ThrowIfError();
        return result.AsString();
    }

    /// <summary>
    /// Removes and returns multiple random members from a set.
    /// </summary>
    public async Task<string[]> SPopAsync(string key, int count, CancellationToken ct = default)
    {
        var result = await _executor.ExecuteAsync(new[] { "SPOP", key, count.ToString(CultureInfo.InvariantCulture) }, ct).ConfigureAwait(false);
        result.ThrowIfError();
        return result.AsStringArray() ?? Array.Empty<string>();
    }

    /// <summary>
    /// Gets a random member from a set.
    /// </summary>
    public async Task<string?> SRandMemberAsync(string key, CancellationToken ct = default)
    {
        var result = await _executor.ExecuteAsync(new[] { "SRANDMEMBER", key }, ct).ConfigureAwait(false);
        result.ThrowIfError();
        return result.AsString();
    }

    /// <summary>
    /// Gets multiple random members from a set.
    /// </summary>
    public async Task<string[]> SRandMemberAsync(string key, int count, CancellationToken ct = default)
    {
        var result = await _executor.ExecuteAsync(new[] { "SRANDMEMBER", key, count.ToString(CultureInfo.InvariantCulture) }, ct).ConfigureAwait(false);
        result.ThrowIfError();
        return result.AsStringArray() ?? Array.Empty<string>();
    }

    /// <summary>
    /// Moves a member from one set to another.
    /// </summary>
    public async Task<bool> SMoveAsync(string source, string destination, string member, CancellationToken ct = default)
    {
        var result = await _executor.ExecuteAsync(new[] { "SMOVE", source, destination, member }, ct).ConfigureAwait(false);
        result.ThrowIfError();
        return result.AsInteger() == 1;
    }

    /// <summary>
    /// Returns the union of multiple sets.
    /// </summary>
    public async Task<string[]> SUnionAsync(string[] keys, CancellationToken ct = default)
    {
        var command = new string[keys.Length + 1];
        command[0] = "SUNION";
        Array.Copy(keys, 0, command, 1, keys.Length);

        var result = await _executor.ExecuteAsync(command, ct).ConfigureAwait(false);
        result.ThrowIfError();
        return result.AsStringArray() ?? Array.Empty<string>();
    }

    /// <summary>
    /// Stores the union of multiple sets in a key.
    /// </summary>
    public async Task<long> SUnionStoreAsync(string destination, string[] keys, CancellationToken ct = default)
    {
        var command = new string[keys.Length + 2];
        command[0] = "SUNIONSTORE";
        command[1] = destination;
        Array.Copy(keys, 0, command, 2, keys.Length);

        var result = await _executor.ExecuteAsync(command, ct).ConfigureAwait(false);
        result.ThrowIfError();
        return result.AsInteger() ?? throw new RedisException("Unexpected response type");
    }

    /// <summary>
    /// Returns the intersection of multiple sets.
    /// </summary>
    public async Task<string[]> SInterAsync(string[] keys, CancellationToken ct = default)
    {
        var command = new string[keys.Length + 1];
        command[0] = "SINTER";
        Array.Copy(keys, 0, command, 1, keys.Length);

        var result = await _executor.ExecuteAsync(command, ct).ConfigureAwait(false);
        result.ThrowIfError();
        return result.AsStringArray() ?? Array.Empty<string>();
    }

    /// <summary>
    /// Stores the intersection of multiple sets in a key.
    /// </summary>
    public async Task<long> SInterStoreAsync(string destination, string[] keys, CancellationToken ct = default)
    {
        var command = new string[keys.Length + 2];
        command[0] = "SINTERSTORE";
        command[1] = destination;
        Array.Copy(keys, 0, command, 2, keys.Length);

        var result = await _executor.ExecuteAsync(command, ct).ConfigureAwait(false);
        result.ThrowIfError();
        return result.AsInteger() ?? throw new RedisException("Unexpected response type");
    }

    /// <summary>
    /// Returns the cardinality of the intersection of multiple sets (Redis 7.0+).
    /// </summary>
    public async Task<long> SInterCardAsync(string[] keys, int limit = 0, CancellationToken ct = default)
    {
        var args = new List<string> { "SINTERCARD", keys.Length.ToString(CultureInfo.InvariantCulture) };
        args.AddRange(keys);
        
        if (limit > 0)
        {
            args.Add("LIMIT");
            args.Add(limit.ToString(CultureInfo.InvariantCulture));
        }

        var result = await _executor.ExecuteAsync(args.ToArray(), ct).ConfigureAwait(false);
        result.ThrowIfError();
        return result.AsInteger() ?? 0;
    }

    /// <summary>
    /// Returns the difference between the first set and subsequent sets.
    /// </summary>
    public async Task<string[]> SDiffAsync(string[] keys, CancellationToken ct = default)
    {
        var command = new string[keys.Length + 1];
        command[0] = "SDIFF";
        Array.Copy(keys, 0, command, 1, keys.Length);

        var result = await _executor.ExecuteAsync(command, ct).ConfigureAwait(false);
        result.ThrowIfError();
        return result.AsStringArray() ?? Array.Empty<string>();
    }

    /// <summary>
    /// Stores the difference between the first set and subsequent sets in a key.
    /// </summary>
    public async Task<long> SDiffStoreAsync(string destination, string[] keys, CancellationToken ct = default)
    {
        var command = new string[keys.Length + 2];
        command[0] = "SDIFFSTORE";
        command[1] = destination;
        Array.Copy(keys, 0, command, 2, keys.Length);

        var result = await _executor.ExecuteAsync(command, ct).ConfigureAwait(false);
        result.ThrowIfError();
        return result.AsInteger() ?? throw new RedisException("Unexpected response type");
    }

    /// <summary>
    /// Incrementally iterates over a set.
    /// </summary>
    public async Task<(long Cursor, string[] Members)> SScanAsync(string key, long cursor, string? pattern = null, int? count = null, CancellationToken ct = default)
    {
        var args = new List<string> { "SSCAN", key, cursor.ToString(CultureInfo.InvariantCulture) };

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
        var array = result.AsArray();
        
        if (array == null || array.Length < 2)
            return (0, Array.Empty<string>());

        var newCursor = long.Parse(array[0].AsString() ?? "0", CultureInfo.InvariantCulture);
        var members = array[1].AsStringArray() ?? Array.Empty<string>();
        
        return (newCursor, members);
    }
}
