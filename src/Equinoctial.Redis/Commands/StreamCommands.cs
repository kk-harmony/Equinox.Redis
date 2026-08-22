using System;
using System.Collections.Generic;
using System.Globalization;
using System.Threading;
using System.Threading.Tasks;
using Equinoctial.Redis.Protocol;

namespace Equinoctial.Redis.Commands;

/// <summary>
/// Provides Redis stream commands.
/// </summary>
public sealed class StreamCommands
{
    private readonly ICommandExecutor _executor;
    private StreamConsumerCommands? _consumers;

    internal StreamCommands(ICommandExecutor executor)
    {
        _executor = executor;
    }

    /// <summary>
    /// Gets consumer group commands.
    /// </summary>
    public StreamConsumerCommands Consumers => _consumers ??= new StreamConsumerCommands(_executor);

    /// <summary>
    /// Appends an entry to a stream.
    /// </summary>
    public async Task<string> XAddAsync(string key, IDictionary<string, string> fields, string? id = null, int? maxLen = null, bool approximateMaxLen = true, CancellationToken ct = default)
    {
        var args = new List<string> { "XADD", key };

        if (maxLen.HasValue)
        {
            args.Add("MAXLEN");
            if (approximateMaxLen)
                args.Add("~");
            args.Add(maxLen.Value.ToString(CultureInfo.InvariantCulture));
        }

        args.Add(id ?? "*");

        foreach (var kv in fields)
        {
            args.Add(kv.Key);
            args.Add(kv.Value);
        }

        var result = await _executor.ExecuteAsync(args.ToArray(), ct).ConfigureAwait(false);
        result.ThrowIfError();
        return result.AsString() ?? throw new RedisException("Unexpected response type");
    }

    /// <summary>
    /// Gets the length of a stream.
    /// </summary>
    public async Task<long> XLenAsync(string key, CancellationToken ct = default)
    {
        var result = await _executor.ExecuteAsync(new[] { "XLEN", key }, ct).ConfigureAwait(false);
        result.ThrowIfError();
        return result.AsInteger() ?? 0;
    }

    /// <summary>
    /// Reads entries from streams.
    /// </summary>
    public async Task<StreamEntry[][]?> XReadAsync(string[] keys, string[] ids, int? count = null, int? blockMs = null, CancellationToken ct = default)
    {
        if (keys.Length != ids.Length)
            throw new ArgumentException("Keys and IDs must have the same length");

        var args = new List<string> { "XREAD" };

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

        args.Add("STREAMS");
        args.AddRange(keys);
        args.AddRange(ids);

        var result = await _executor.ExecuteAsync(args.ToArray(), ct).ConfigureAwait(false);
        result.ThrowIfError();
        return ParseStreamReadResult(result);
    }

    /// <summary>
    /// Reads entries from a stream in a range.
    /// </summary>
    public async Task<StreamEntry[]> XRangeAsync(string key, string start, string end, int? count = null, CancellationToken ct = default)
    {
        var args = new List<string> { "XRANGE", key, start, end };

        if (count.HasValue)
        {
            args.Add("COUNT");
            args.Add(count.Value.ToString(CultureInfo.InvariantCulture));
        }

        var result = await _executor.ExecuteAsync(args.ToArray(), ct).ConfigureAwait(false);
        result.ThrowIfError();
        return StreamHelpers.ParseStreamEntries(result);
    }

    /// <summary>
    /// Reads entries from a stream in reverse range.
    /// </summary>
    public async Task<StreamEntry[]> XRevRangeAsync(string key, string end, string start, int? count = null, CancellationToken ct = default)
    {
        var args = new List<string> { "XREVRANGE", key, end, start };

        if (count.HasValue)
        {
            args.Add("COUNT");
            args.Add(count.Value.ToString(CultureInfo.InvariantCulture));
        }

        var result = await _executor.ExecuteAsync(args.ToArray(), ct).ConfigureAwait(false);
        result.ThrowIfError();
        return StreamHelpers.ParseStreamEntries(result);
    }

    /// <summary>
    /// Deletes entries from a stream.
    /// </summary>
    public async Task<long> XDelAsync(string key, params string[] ids)
    {
        return await XDelAsync(key, ids, CancellationToken.None).ConfigureAwait(false);
    }

    /// <summary>
    /// Deletes entries from a stream.
    /// </summary>
    public async Task<long> XDelAsync(string key, string[] ids, CancellationToken ct)
    {
        var command = new string[ids.Length + 2];
        command[0] = "XDEL";
        command[1] = key;
        Array.Copy(ids, 0, command, 2, ids.Length);

        var result = await _executor.ExecuteAsync(command, ct).ConfigureAwait(false);
        result.ThrowIfError();
        return result.AsInteger() ?? throw new RedisException("Unexpected response type");
    }

    /// <summary>
    /// Trims a stream to a maximum length.
    /// </summary>
    public async Task<long> XTrimAsync(string key, int maxLen, bool approximate = true, CancellationToken ct = default)
    {
        var args = new List<string> { "XTRIM", key, "MAXLEN" };
        
        if (approximate)
            args.Add("~");
        
        args.Add(maxLen.ToString(CultureInfo.InvariantCulture));

        var result = await _executor.ExecuteAsync(args.ToArray(), ct).ConfigureAwait(false);
        result.ThrowIfError();
        return result.AsInteger() ?? 0;
    }

    /// <summary>
    /// Gets information about a stream.
    /// </summary>
    public async Task<Dictionary<string, string>> XInfoStreamAsync(string key, CancellationToken ct = default)
    {
        var result = await _executor.ExecuteAsync(new[] { "XINFO", "STREAM", key }, ct).ConfigureAwait(false);
        result.ThrowIfError();
        var array = result.AsArray();
        var dict = new Dictionary<string, string>();

        if (array != null)
        {
            for (var i = 0; i < array.Length - 1; i += 2)
            {
                var keyStr = array[i].AsString();
                var valueStr = array[i + 1].AsString() ?? array[i + 1].AsInteger()?.ToString() ?? string.Empty;
                if (keyStr != null)
                {
                    dict[keyStr] = valueStr;
                }
            }
        }

        return dict;
    }

    private static StreamEntry[][]? ParseStreamReadResult(RespValue result)
    {
        var parsed = StreamHelpers.ParseAllStreamReadResults(result);
        if (parsed.Length == 0)
            return null;

        var streams = new StreamEntry[parsed.Length][];
        for (var i = 0; i < parsed.Length; i++)
            streams[i] = parsed[i].Entries;
        return streams;
    }
}
