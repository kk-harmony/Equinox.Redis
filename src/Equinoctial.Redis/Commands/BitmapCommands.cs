using System;
using System.Collections.Generic;
using System.Globalization;
using System.Threading;
using System.Threading.Tasks;

namespace Equinoctial.Redis.Commands;

/// <summary>
/// Provides Redis bitmap commands.
/// </summary>
public sealed class BitmapCommands
{
    private readonly ICommandExecutor _executor;

    internal BitmapCommands(ICommandExecutor executor)
    {
        _executor = executor;
    }

    /// <summary>Sets or clears the bit at <paramref name="offset"/>.</summary>
    public async Task<long> SetBitAsync(string key, long offset, bool value, CancellationToken ct = default)
    {
        var result = await _executor.ExecuteAsync(
            new[] { "SETBIT", key, offset.ToString(CultureInfo.InvariantCulture), value ? "1" : "0" }, ct)
            .ConfigureAwait(false);
        result.ThrowIfError();
        return result.AsInteger() ?? throw new RedisException("Unexpected response type");
    }

    /// <summary>Gets the bit at <paramref name="offset"/>.</summary>
    public async Task<bool> GetBitAsync(string key, long offset, CancellationToken ct = default)
    {
        var result = await _executor.ExecuteAsync(
            new[] { "GETBIT", key, offset.ToString(CultureInfo.InvariantCulture) }, ct)
            .ConfigureAwait(false);
        result.ThrowIfError();
        return result.AsInteger() == 1;
    }

    /// <summary>Counts set bits in a string.</summary>
    public async Task<long> BitCountAsync(
        string key,
        long? start = null,
        long? end = null,
        BitCountMode mode = BitCountMode.Byte,
        CancellationToken ct = default)
    {
        var args = new List<string> { "BITCOUNT", key };
        if (start.HasValue)
        {
            args.Add(start.Value.ToString(CultureInfo.InvariantCulture));
            args.Add((end ?? -1).ToString(CultureInfo.InvariantCulture));
            if (mode == BitCountMode.Bit)
                args.Add("BIT");
        }

        var result = await _executor.ExecuteAsync(args.ToArray(), ct).ConfigureAwait(false);
        result.ThrowIfError();
        return result.AsInteger() ?? throw new RedisException("Unexpected response type");
    }

    /// <summary>Performs a bitwise operation between strings.</summary>
    public Task<long> BitOpAsync(BitOperation operation, string destKey, params string[] keys)
        => BitOpAsync(operation, destKey, keys, CancellationToken.None);

    /// <summary>Performs a bitwise operation between strings.</summary>
    public async Task<long> BitOpAsync(BitOperation operation, string destKey, string[] keys, CancellationToken ct)
    {
        if (keys == null || keys.Length == 0)
            throw new ArgumentException("At least one source key is required", nameof(keys));

        var command = new string[keys.Length + 3];
        command[0] = "BITOP";
        command[1] = operation.ToString().ToUpperInvariant();
        command[2] = destKey;
        Array.Copy(keys, 0, command, 3, keys.Length);

        var result = await _executor.ExecuteAsync(command, ct).ConfigureAwait(false);
        result.ThrowIfError();
        return result.AsInteger() ?? throw new RedisException("Unexpected response type");
    }

    /// <summary>Finds the first bit set to <paramref name="bit"/>.</summary>
    public async Task<long> BitPosAsync(
        string key,
        bool bit,
        long? start = null,
        long? end = null,
        BitCountMode mode = BitCountMode.Byte,
        CancellationToken ct = default)
    {
        var args = new List<string> { "BITPOS", key, bit ? "1" : "0" };
        if (start.HasValue)
        {
            args.Add(start.Value.ToString(CultureInfo.InvariantCulture));
            if (end.HasValue)
            {
                args.Add(end.Value.ToString(CultureInfo.InvariantCulture));
                if (mode == BitCountMode.Bit)
                    args.Add("BIT");
            }
        }

        var result = await _executor.ExecuteAsync(args.ToArray(), ct).ConfigureAwait(false);
        result.ThrowIfError();
        return result.AsInteger() ?? throw new RedisException("Unexpected response type");
    }

    /// <summary>Performs one or more BITFIELD operations.</summary>
    public async Task<long?[]> BitFieldAsync(
        string key,
        BitFieldOperation[] operations,
        BitFieldOverflow? overflow = null,
        CancellationToken ct = default)
    {
        if (operations == null || operations.Length == 0)
            throw new ArgumentException("At least one operation is required", nameof(operations));

        var args = new List<string> { "BITFIELD", key };
        if (overflow.HasValue)
        {
            args.Add("OVERFLOW");
            args.Add(overflow.Value.ToString().ToUpperInvariant());
        }

        foreach (var op in operations)
        {
            args.Add(op.Type switch
            {
                BitFieldOpType.Get => "GET",
                BitFieldOpType.Set => "SET",
                BitFieldOpType.IncrBy => "INCRBY",
                _ => throw new ArgumentOutOfRangeException(nameof(operations))
            });
            args.Add(op.Encoding);
            args.Add(op.Offset.ToString(CultureInfo.InvariantCulture));
            if (op.Type != BitFieldOpType.Get)
                args.Add((op.Value ?? 0).ToString(CultureInfo.InvariantCulture));
        }

        var result = await _executor.ExecuteAsync(args.ToArray(), ct).ConfigureAwait(false);
        result.ThrowIfError();
        var array = result.AsArray() ?? Array.Empty<Protocol.RespValue>();
        var values = new long?[array.Length];
        for (var i = 0; i < array.Length; i++)
            values[i] = array[i].IsNull ? null : array[i].AsInteger();
        return values;
    }
}
