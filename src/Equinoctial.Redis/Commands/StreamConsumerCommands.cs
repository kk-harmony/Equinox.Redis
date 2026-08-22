using System;
using System.Collections.Generic;
using System.Globalization;
using System.Threading;
using System.Threading.Tasks;
using Equinoctial.Redis.Protocol;

namespace Equinoctial.Redis.Commands;

/// <summary>
/// Provides Redis stream consumer group commands.
/// </summary>
public sealed class StreamConsumerCommands
{
    private readonly ICommandExecutor _executor;

    internal StreamConsumerCommands(ICommandExecutor executor)
    {
        _executor = executor;
    }

    /// <summary>
    /// Creates a consumer group.
    /// </summary>
    public async Task<bool> CreateGroupAsync(string key, string group, string id = "$", bool mkStream = false, CancellationToken ct = default)
    {
        var args = new List<string> { "XGROUP", "CREATE", key, group, id };
        
        if (mkStream)
            args.Add("MKSTREAM");

        var result = await _executor.ExecuteAsync(args.ToArray(), ct).ConfigureAwait(false);
        result.ThrowIfError();
        return result.IsOk;
    }

    /// <summary>
    /// Sets the last delivered ID for a consumer group.
    /// </summary>
    public async Task<bool> SetGroupIdAsync(string key, string group, string id, CancellationToken ct = default)
    {
        var result = await _executor.ExecuteAsync(new[] { "XGROUP", "SETID", key, group, id }, ct).ConfigureAwait(false);
        result.ThrowIfError();
        return result.IsOk;
    }

    /// <summary>
    /// Destroys a consumer group.
    /// </summary>
    public async Task<bool> DestroyGroupAsync(string key, string group, CancellationToken ct = default)
    {
        var result = await _executor.ExecuteAsync(new[] { "XGROUP", "DESTROY", key, group }, ct).ConfigureAwait(false);
        result.ThrowIfError();
        return result.AsInteger() == 1;
    }

    /// <summary>
    /// Deletes a consumer from a group.
    /// </summary>
    public async Task<long> DeleteConsumerAsync(string key, string group, string consumer, CancellationToken ct = default)
    {
        var result = await _executor.ExecuteAsync(new[] { "XGROUP", "DELCONSUMER", key, group, consumer }, ct).ConfigureAwait(false);
        result.ThrowIfError();
        return result.AsInteger() ?? 0;
    }

    /// <summary>
    /// Reads entries from streams using a consumer group.
    /// </summary>
    public async Task<StreamReadResult?> ReadGroupAsync(string group, string consumer, string[] keys, string[] ids, int? count = null, int? blockMs = null, bool noAck = false, CancellationToken ct = default)
    {
        if (keys.Length != ids.Length)
            throw new ArgumentException("Keys and IDs must have the same length");

        var args = new List<string> { "XREADGROUP", "GROUP", group, consumer };

        if (count.HasValue)
        {
            args.Add("COUNT");
            args.Add(count.Value.ToString(CultureInfo.InvariantCulture));
        }

        if (blockMs.HasValue)
        {
            args.Add("BLOCK");
            args.Add(blockMs.Value.ToString(CultureInfo.InvariantCulture));
        }

        if (noAck)
            args.Add("NOACK");

        args.Add("STREAMS");
        args.AddRange(keys);
        args.AddRange(ids);

        var result = await _executor.ExecuteAsync(args.ToArray(), ct).ConfigureAwait(false);
        result.ThrowIfError();
        return StreamHelpers.ParseStreamReadResult(result);
    }

    /// <summary>
    /// Acknowledges entries in a consumer group.
    /// </summary>
    public async Task<long> AckAsync(string key, string group, params string[] ids)
    {
        return await AckAsync(key, group, ids, CancellationToken.None).ConfigureAwait(false);
    }

    /// <summary>
    /// Acknowledges entries in a consumer group.
    /// </summary>
    public async Task<long> AckAsync(string key, string group, string[] ids, CancellationToken ct)
    {
        var command = new string[ids.Length + 3];
        command[0] = "XACK";
        command[1] = key;
        command[2] = group;
        Array.Copy(ids, 0, command, 3, ids.Length);

        var result = await _executor.ExecuteAsync(command, ct).ConfigureAwait(false);
        result.ThrowIfError();
        return result.AsInteger() ?? 0;
    }

    /// <summary>
    /// Gets pending entries information.
    /// </summary>
    public async Task<PendingInfo> GetPendingAsync(string key, string group, CancellationToken ct = default)
    {
        var result = await _executor.ExecuteAsync(new[] { "XPENDING", key, group }, ct).ConfigureAwait(false);
        result.ThrowIfError();
        var array = result.AsArray();

        if (array == null || array.Length < 4)
            return new PendingInfo();

        return new PendingInfo
        {
            Count = array[0].AsInteger() ?? 0,
            MinId = array[1].AsString(),
            MaxId = array[2].AsString()
        };
    }

    /// <summary>
    /// Gets detailed pending entries.
    /// </summary>
    public async Task<PendingEntry[]> GetPendingEntriesAsync(string key, string group, string start, string end, int count, string? consumer = null, CancellationToken ct = default)
    {
        var args = new List<string> { "XPENDING", key, group, start, end, count.ToString(CultureInfo.InvariantCulture) };
        
        if (!string.IsNullOrEmpty(consumer))
            args.Add(consumer);

        var result = await _executor.ExecuteAsync(args.ToArray(), ct).ConfigureAwait(false);
        result.ThrowIfError();
        return StreamHelpers.ParsePendingEntries(result);
    }

    /// <summary>
    /// Claims pending entries.
    /// </summary>
    public async Task<StreamEntry[]> ClaimAsync(string key, string group, string consumer, long minIdleTimeMs, string[] ids, CancellationToken ct = default)
    {
        var args = new List<string> { "XCLAIM", key, group, consumer, minIdleTimeMs.ToString(CultureInfo.InvariantCulture) };
        args.AddRange(ids);

        var result = await _executor.ExecuteAsync(args.ToArray(), ct).ConfigureAwait(false);
        result.ThrowIfError();
        return StreamHelpers.ParseStreamEntries(result);
    }

    /// <summary>
    /// Auto-claims pending entries (Redis 6.2+).
    /// </summary>
    public async Task<(string NextId, StreamEntry[] Entries)> AutoClaimAsync(string key, string group, string consumer, long minIdleTimeMs, string start, int? count = null, CancellationToken ct = default)
    {
        var args = new List<string> { "XAUTOCLAIM", key, group, consumer, minIdleTimeMs.ToString(CultureInfo.InvariantCulture), start };

        if (count.HasValue)
        {
            args.Add("COUNT");
            args.Add(count.Value.ToString(CultureInfo.InvariantCulture));
        }

        var result = await _executor.ExecuteAsync(args.ToArray(), ct).ConfigureAwait(false);
        result.ThrowIfError();
        var array = result.AsArray();

        if (array == null || array.Length < 2)
            return ("0-0", Array.Empty<StreamEntry>());

        var nextId = array[0].AsString() ?? "0-0";
        var entries = StreamHelpers.ParseStreamEntriesFromArray(array[1].AsArray());

        return (nextId, entries);
    }

    /// <summary>
    /// Gets information about consumer groups.
    /// </summary>
    public async Task<RespValue[]?> GetGroupsInfoAsync(string key, CancellationToken ct = default)
    {
        var result = await _executor.ExecuteAsync(new[] { "XINFO", "GROUPS", key }, ct).ConfigureAwait(false);
        result.ThrowIfError();
        return result.AsArray();
    }

    /// <summary>
    /// Gets information about consumers in a group.
    /// </summary>
    public async Task<RespValue[]?> GetConsumersInfoAsync(string key, string group, CancellationToken ct = default)
    {
        var result = await _executor.ExecuteAsync(new[] { "XINFO", "CONSUMERS", key, group }, ct).ConfigureAwait(false);
        result.ThrowIfError();
        return result.AsArray();
    }
}
