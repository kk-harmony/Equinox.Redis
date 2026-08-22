using System;
using System.Collections.Generic;
using System.Globalization;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Equinoctial.Redis.Protocol;

namespace Equinoctial.Redis.Commands;

/// <summary>
/// Provides Redis string commands.
/// </summary>
public sealed class StringCommands
{
    private readonly ICommandExecutor _executor;

    internal StringCommands(ICommandExecutor executor)
    {
        _executor = executor;
    }

    /// <summary>
    /// Gets the value of a key.
    /// </summary>
    public async ValueTask<string?> GetAsync(string key, CancellationToken ct = default)
    {
        var args = CommandArgsPool.Rent(2);
        try
        {
            args[0] = "GET";
            args[1] = key;
            var result = await _executor.ExecuteAsync(args, ct).ConfigureAwait(false);
            result.ThrowIfError();
            return result.AsString();
        }
        finally
        {
            CommandArgsPool.Return(args);
        }
    }

    /// <summary>
    /// Gets the value of a key as bytes.
    /// </summary>
    public async ValueTask<byte[]?> GetBytesAsync(string key, CancellationToken ct = default)
    {
        var args = CommandArgsPool.Rent(2);
        try
        {
            args[0] = "GET";
            args[1] = key;
            var result = await _executor.ExecuteAsync(args, ct).ConfigureAwait(false);
            result.ThrowIfError();
            return result.AsBytes();
        }
        finally
        {
            CommandArgsPool.Return(args);
        }
    }

    /// <summary>
    /// Sets the value of a key.
    /// </summary>
    public ValueTask<bool> SetAsync(string key, string value)
        => SetAsync(key, value, CancellationToken.None);

    /// <summary>
    /// Sets the value of a key with cancellation support.
    /// </summary>
    public async ValueTask<bool> SetAsync(string key, string value, CancellationToken ct)
    {
        var args = CommandArgsPool.Rent(3);
        try
        {
            args[0] = "SET";
            args[1] = key;
            args[2] = value;
            var result = await _executor.ExecuteAsync(args, ct).ConfigureAwait(false);
            result.ThrowIfError();
            return result.IsOk;
        }
        finally
        {
            CommandArgsPool.Return(args);
        }
    }

    /// <summary>
    /// Sets the value of a key with an expiration.
    /// </summary>
    public async ValueTask<bool> SetAsync(string key, string value, TimeSpan expiry, CancellationToken ct = default)
    {
        var ms = (long)expiry.TotalMilliseconds;
        var result = await _executor.ExecuteAsync(new[] { "SET", key, value, "PX", ms.ToString(CultureInfo.InvariantCulture) }, ct).ConfigureAwait(false);
        result.ThrowIfError();
        return result.IsOk;
    }

    /// <summary>
    /// Sets the value of a key with options.
    /// </summary>
    public async Task<bool> SetWithOptionsAsync(string key, string value, TimeSpan? expiry = null, SetCondition condition = SetCondition.None, bool keepTtl = false, CancellationToken ct = default)
    {
        var args = new List<string> { "SET", key, value };

        if (expiry.HasValue)
        {
            args.Add("PX");
            args.Add(((long)expiry.Value.TotalMilliseconds).ToString(CultureInfo.InvariantCulture));
        }

        if (condition == SetCondition.NotExists)
            args.Add("NX");
        else if (condition == SetCondition.Exists)
            args.Add("XX");

        if (keepTtl)
            args.Add("KEEPTTL");

        var result = await _executor.ExecuteAsync(args.ToArray(), ct).ConfigureAwait(false);
        result.ThrowIfError();
        return result.IsOk || !result.IsNull;
    }

    /// <summary>
    /// Sets the value of a key as bytes.
    /// </summary>
    public async ValueTask<bool> SetAsync(string key, byte[] value, CancellationToken ct = default)
    {
        var result = await _executor.ExecuteAsync("SET", new[] { Encoding.UTF8.GetBytes(key), value }, ct).ConfigureAwait(false);
        result.ThrowIfError();
        return result.IsOk;
    }

    /// <summary>
    /// Sets the value of a key only if it does not exist.
    /// </summary>
    public async Task<bool> SetNxAsync(string key, string value, CancellationToken ct = default)
    {
        var args = CommandArgsPool.Rent(3);
        try
        {
            args[0] = "SETNX";
            args[1] = key;
            args[2] = value;
            var result = await _executor.ExecuteAsync(args, ct).ConfigureAwait(false);
            result.ThrowIfError();
            return result.AsInteger() == 1;
        }
        finally
        {
            CommandArgsPool.Return(args);
        }
    }

    /// <summary>
    /// Sets the value of a key with expiration (seconds).
    /// </summary>
    public async Task<bool> SetExAsync(string key, int seconds, string value, CancellationToken ct = default)
    {
        var result = await _executor.ExecuteAsync(new[] { "SETEX", key, seconds.ToString(CultureInfo.InvariantCulture), value }, ct).ConfigureAwait(false);
        result.ThrowIfError();
        return result.IsOk;
    }

    /// <summary>
    /// Sets the value of a key with expiration (milliseconds).
    /// </summary>
    public async Task<bool> PSetExAsync(string key, long milliseconds, string value, CancellationToken ct = default)
    {
        var result = await _executor.ExecuteAsync(new[] { "PSETEX", key, milliseconds.ToString(CultureInfo.InvariantCulture), value }, ct).ConfigureAwait(false);
        result.ThrowIfError();
        return result.IsOk;
    }

    /// <summary>
    /// Gets the old value and sets a new value atomically.
    /// </summary>
    public async Task<string?> GetSetAsync(string key, string value, CancellationToken ct = default)
    {
        var args = CommandArgsPool.Rent(3);
        try
        {
            args[0] = "GETSET";
            args[1] = key;
            args[2] = value;
            var result = await _executor.ExecuteAsync(args, ct).ConfigureAwait(false);
            result.ThrowIfError();
            return result.AsString();
        }
        finally
        {
            CommandArgsPool.Return(args);
        }
    }

    /// <summary>
    /// Gets the value and optionally deletes the key (Redis 6.2+).
    /// </summary>
    public async Task<string?> GetDelAsync(string key, CancellationToken ct = default)
    {
        var args = CommandArgsPool.Rent(2);
        try
        {
            args[0] = "GETDEL";
            args[1] = key;
            var result = await _executor.ExecuteAsync(args, ct).ConfigureAwait(false);
            result.ThrowIfError();
            return result.AsString();
        }
        finally
        {
            CommandArgsPool.Return(args);
        }
    }

    /// <summary>
    /// Gets the value and optionally sets expiration (Redis 6.2+).
    /// </summary>
    public async Task<string?> GetExAsync(string key, TimeSpan? expiry = null, bool persist = false, CancellationToken ct = default)
    {
        var args = new List<string> { "GETEX", key };

        if (expiry.HasValue)
        {
            args.Add("PX");
            args.Add(((long)expiry.Value.TotalMilliseconds).ToString(CultureInfo.InvariantCulture));
        }
        else if (persist)
        {
            args.Add("PERSIST");
        }

        var result = await _executor.ExecuteAsync(args.ToArray(), ct).ConfigureAwait(false);
        result.ThrowIfError();
        return result.AsString();
    }

    /// <summary>
    /// Gets the values of multiple keys.
    /// </summary>
    public async ValueTask<string?[]> MGetAsync(string[] keys, CancellationToken ct = default)
    {
        var command = new string[keys.Length + 1];
        command[0] = "MGET";
        Array.Copy(keys, 0, command, 1, keys.Length);

        var result = await _executor.ExecuteAsync(command, ct).ConfigureAwait(false);
        result.ThrowIfError();
        return result.AsStringArray() ?? Array.Empty<string?>();
    }

    /// <summary>
    /// Sets multiple keys to multiple values.
    /// </summary>
    public async ValueTask<bool> MSetAsync(IDictionary<string, string> values, CancellationToken ct = default)
    {
        var command = new string[1 + values.Count * 2];
        command[0] = "MSET";
        var i = 1;
        foreach (var kv in values)
        {
            command[i++] = kv.Key;
            command[i++] = kv.Value;
        }

        var result = await _executor.ExecuteAsync(command, ct).ConfigureAwait(false);
        result.ThrowIfError();
        return result.IsOk;
    }

    /// <summary>
    /// Sets multiple keys to multiple values, only if none exist.
    /// </summary>
    public async Task<bool> MSetNxAsync(IDictionary<string, string> values, CancellationToken ct = default)
    {
        var command = new string[1 + values.Count * 2];
        command[0] = "MSETNX";
        var i = 1;
        foreach (var kv in values)
        {
            command[i++] = kv.Key;
            command[i++] = kv.Value;
        }

        var result = await _executor.ExecuteAsync(command, ct).ConfigureAwait(false);
        result.ThrowIfError();
        return result.AsInteger() == 1;
    }

    /// <summary>
    /// Increments the integer value of a key by one.
    /// </summary>
    public async ValueTask<long> IncrAsync(string key, CancellationToken ct = default)
    {
        var args = CommandArgsPool.Rent(2);
        try
        {
            args[0] = "INCR";
            args[1] = key;
            var result = await _executor.ExecuteAsync(args, ct).ConfigureAwait(false);
            result.ThrowIfError();
            return result.AsInteger() ?? throw new RedisException("Unexpected response type");
        }
        finally
        {
            CommandArgsPool.Return(args);
        }
    }

    /// <summary>
    /// Increments the integer value of a key by the given amount.
    /// </summary>
    public async Task<long> IncrByAsync(string key, long increment, CancellationToken ct = default)
    {
        var result = await _executor.ExecuteAsync(new[] { "INCRBY", key, increment.ToString(CultureInfo.InvariantCulture) }, ct).ConfigureAwait(false);
        result.ThrowIfError();
        return result.AsInteger() ?? throw new RedisException("Unexpected response type");
    }

    /// <summary>
    /// Increments the float value of a key by the given amount.
    /// </summary>
    public async Task<double> IncrByFloatAsync(string key, double increment, CancellationToken ct = default)
    {
        var result = await _executor.ExecuteAsync(new[] { "INCRBYFLOAT", key, increment.ToString(CultureInfo.InvariantCulture) }, ct).ConfigureAwait(false);
        result.ThrowIfError();
        return double.Parse(result.AsString() ?? "0", CultureInfo.InvariantCulture);
    }

    /// <summary>
    /// Decrements the integer value of a key by one.
    /// </summary>
    public async Task<long> DecrAsync(string key, CancellationToken ct = default)
    {
        var args = CommandArgsPool.Rent(2);
        try
        {
            args[0] = "DECR";
            args[1] = key;
            var result = await _executor.ExecuteAsync(args, ct).ConfigureAwait(false);
            result.ThrowIfError();
            return result.AsInteger() ?? throw new RedisException("Unexpected response type");
        }
        finally
        {
            CommandArgsPool.Return(args);
        }
    }

    /// <summary>
    /// Decrements the integer value of a key by the given amount.
    /// </summary>
    public async Task<long> DecrByAsync(string key, long decrement, CancellationToken ct = default)
    {
        var result = await _executor.ExecuteAsync(new[] { "DECRBY", key, decrement.ToString(CultureInfo.InvariantCulture) }, ct).ConfigureAwait(false);
        result.ThrowIfError();
        return result.AsInteger() ?? throw new RedisException("Unexpected response type");
    }

    /// <summary>
    /// Appends a value to a key.
    /// </summary>
    public async Task<long> AppendAsync(string key, string value, CancellationToken ct = default)
    {
        var args = CommandArgsPool.Rent(3);
        try
        {
            args[0] = "APPEND";
            args[1] = key;
            args[2] = value;
            var result = await _executor.ExecuteAsync(args, ct).ConfigureAwait(false);
            result.ThrowIfError();
            return result.AsInteger() ?? throw new RedisException("Unexpected response type");
        }
        finally
        {
            CommandArgsPool.Return(args);
        }
    }

    /// <summary>
    /// Gets the length of the value stored at a key.
    /// </summary>
    public async Task<long> StrLenAsync(string key, CancellationToken ct = default)
    {
        var args = CommandArgsPool.Rent(2);
        try
        {
            args[0] = "STRLEN";
            args[1] = key;
            var result = await _executor.ExecuteAsync(args, ct).ConfigureAwait(false);
            result.ThrowIfError();
            return result.AsInteger() ?? 0;
        }
        finally
        {
            CommandArgsPool.Return(args);
        }
    }

    /// <summary>
    /// Gets a substring of the string stored at a key.
    /// </summary>
    public async Task<string?> GetRangeAsync(string key, int start, int end, CancellationToken ct = default)
    {
        var result = await _executor.ExecuteAsync(new[] { "GETRANGE", key, start.ToString(CultureInfo.InvariantCulture), end.ToString(CultureInfo.InvariantCulture) }, ct).ConfigureAwait(false);
        result.ThrowIfError();
        return result.AsString();
    }

    /// <summary>
    /// Overwrites part of the string at a key starting at the specified offset.
    /// </summary>
    public async Task<long> SetRangeAsync(string key, int offset, string value, CancellationToken ct = default)
    {
        var result = await _executor.ExecuteAsync(new[] { "SETRANGE", key, offset.ToString(CultureInfo.InvariantCulture), value }, ct).ConfigureAwait(false);
        result.ThrowIfError();
        return result.AsInteger() ?? throw new RedisException("Unexpected response type");
    }
}
