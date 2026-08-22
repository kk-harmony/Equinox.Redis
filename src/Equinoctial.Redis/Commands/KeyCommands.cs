using System;
using System.Collections.Generic;
using System.Globalization;
using System.Threading;
using System.Threading.Tasks;

namespace Equinoctial.Redis.Commands;

/// <summary>
/// Provides Redis key commands.
/// </summary>
public sealed class KeyCommands
{
    private readonly ICommandExecutor _executor;
    private KeyObjectCommands? _object;

    internal KeyCommands(ICommandExecutor executor)
    {
        _executor = executor;
    }

    /// <summary>Gets OBJECT and serialization commands.</summary>
    public KeyObjectCommands Object => _object ??= new KeyObjectCommands(_executor);

    /// <summary>
    /// Deletes keys.
    /// </summary>
    public async Task<long> DelAsync(params string[] keys)
    {
        return await DelAsync(keys, CancellationToken.None).ConfigureAwait(false);
    }

    /// <summary>
    /// Deletes keys.
    /// </summary>
    public async Task<long> DelAsync(string[] keys, CancellationToken ct)
    {
        var command = new string[keys.Length + 1];
        command[0] = "DEL";
        Array.Copy(keys, 0, command, 1, keys.Length);

        var result = await _executor.ExecuteAsync(command, ct).ConfigureAwait(false);
        result.ThrowIfError();
        return result.AsInteger() ?? throw new RedisException("Unexpected response type");
    }

    /// <summary>
    /// Deletes keys asynchronously (non-blocking).
    /// </summary>
    public async Task<long> UnlinkAsync(params string[] keys)
    {
        return await UnlinkAsync(keys, CancellationToken.None).ConfigureAwait(false);
    }

    /// <summary>
    /// Deletes keys asynchronously (non-blocking).
    /// </summary>
    public async Task<long> UnlinkAsync(string[] keys, CancellationToken ct)
    {
        var command = new string[keys.Length + 1];
        command[0] = "UNLINK";
        Array.Copy(keys, 0, command, 1, keys.Length);

        var result = await _executor.ExecuteAsync(command, ct).ConfigureAwait(false);
        result.ThrowIfError();
        return result.AsInteger() ?? throw new RedisException("Unexpected response type");
    }

    /// <summary>
    /// Checks if keys exist.
    /// </summary>
    public async Task<long> ExistsAsync(params string[] keys)
    {
        return await ExistsAsync(keys, CancellationToken.None).ConfigureAwait(false);
    }

    /// <summary>
    /// Checks if keys exist.
    /// </summary>
    public async Task<long> ExistsAsync(string[] keys, CancellationToken ct)
    {
        if (keys.Length == 1)
        {
            var args = CommandArgsPool.Rent(2);
            try
            {
                args[0] = "EXISTS";
                args[1] = keys[0];
                var single = await _executor.ExecuteAsync(args, ct).ConfigureAwait(false);
                single.ThrowIfError();
                return single.AsInteger() ?? 0;
            }
            finally
            {
                CommandArgsPool.Return(args);
            }
        }

        var command = new string[keys.Length + 1];
        command[0] = "EXISTS";
        Array.Copy(keys, 0, command, 1, keys.Length);

        var result = await _executor.ExecuteAsync(command, ct).ConfigureAwait(false);
        result.ThrowIfError();
        return result.AsInteger() ?? 0;
    }

    /// <summary>
    /// Sets a timeout on a key (seconds).
    /// </summary>
    public async Task<bool> ExpireAsync(string key, int seconds, CancellationToken ct = default)
    {
        var args = CommandArgsPool.Rent(3);
        try
        {
            args[0] = "EXPIRE";
            args[1] = key;
            args[2] = seconds.ToString(CultureInfo.InvariantCulture);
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
    /// Sets a timeout on a key.
    /// </summary>
    public async Task<bool> ExpireAsync(string key, TimeSpan expiry, CancellationToken ct = default)
    {
        var ms = (long)expiry.TotalMilliseconds;
        var result = await _executor.ExecuteAsync(new[] { "PEXPIRE", key, ms.ToString(CultureInfo.InvariantCulture) }, ct).ConfigureAwait(false);
        result.ThrowIfError();
        return result.AsInteger() == 1;
    }

    /// <summary>
    /// Sets a timeout on a key at a specific Unix timestamp (seconds).
    /// </summary>
    public async Task<bool> ExpireAtAsync(string key, long unixTimestamp, CancellationToken ct = default)
    {
        var result = await _executor.ExecuteAsync(new[] { "EXPIREAT", key, unixTimestamp.ToString(CultureInfo.InvariantCulture) }, ct).ConfigureAwait(false);
        result.ThrowIfError();
        return result.AsInteger() == 1;
    }

    /// <summary>
    /// Sets a timeout on a key at a specific DateTime.
    /// </summary>
    public async Task<bool> ExpireAtAsync(string key, DateTime dateTime, CancellationToken ct = default)
    {
        var unixTimestamp = new DateTimeOffset(dateTime).ToUnixTimeSeconds();
        return await ExpireAtAsync(key, unixTimestamp, ct).ConfigureAwait(false);
    }

    /// <summary>
    /// Gets the remaining time to live of a key (seconds).
    /// </summary>
    public async Task<long> TtlAsync(string key, CancellationToken ct = default)
    {
        var args = CommandArgsPool.Rent(2);
        try
        {
            args[0] = "TTL";
            args[1] = key;
            var result = await _executor.ExecuteAsync(args, ct).ConfigureAwait(false);
            result.ThrowIfError();
            return result.AsInteger() ?? -2;
        }
        finally
        {
            CommandArgsPool.Return(args);
        }
    }

    /// <summary>
    /// Gets the remaining time to live of a key (milliseconds).
    /// </summary>
    public async Task<long> PTtlAsync(string key, CancellationToken ct = default)
    {
        var args = CommandArgsPool.Rent(2);
        try
        {
            args[0] = "PTTL";
            args[1] = key;
            var result = await _executor.ExecuteAsync(args, ct).ConfigureAwait(false);
            result.ThrowIfError();
            return result.AsInteger() ?? -2;
        }
        finally
        {
            CommandArgsPool.Return(args);
        }
    }

    /// <summary>
    /// Removes the expiration from a key.
    /// </summary>
    public async Task<bool> PersistAsync(string key, CancellationToken ct = default)
    {
        var args = CommandArgsPool.Rent(2);
        try
        {
            args[0] = "PERSIST";
            args[1] = key;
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
    /// Gets the type of a key.
    /// </summary>
    public async Task<string> TypeAsync(string key, CancellationToken ct = default)
    {
        var args = CommandArgsPool.Rent(2);
        try
        {
            args[0] = "TYPE";
            args[1] = key;
            var result = await _executor.ExecuteAsync(args, ct).ConfigureAwait(false);
            result.ThrowIfError();
            return result.AsString() ?? "none";
        }
        finally
        {
            CommandArgsPool.Return(args);
        }
    }

    /// <summary>
    /// Renames a key.
    /// </summary>
    public async Task<bool> RenameAsync(string key, string newKey, CancellationToken ct = default)
    {
        var result = await _executor.ExecuteAsync(new[] { "RENAME", key, newKey }, ct).ConfigureAwait(false);
        result.ThrowIfError();
        return result.IsOk;
    }

    /// <summary>
    /// Renames a key only if the new key does not exist.
    /// </summary>
    public async Task<bool> RenameNxAsync(string key, string newKey, CancellationToken ct = default)
    {
        var result = await _executor.ExecuteAsync(new[] { "RENAMENX", key, newKey }, ct).ConfigureAwait(false);
        result.ThrowIfError();
        return result.AsInteger() == 1;
    }

    /// <summary>
    /// Finds all keys matching a pattern.
    /// </summary>
    public async Task<string[]> KeysAsync(string pattern, CancellationToken ct = default)
    {
        var result = await _executor.ExecuteAsync(new[] { "KEYS", pattern }, ct).ConfigureAwait(false);
        result.ThrowIfError();
        return result.AsStringArray() ?? Array.Empty<string>();
    }

    /// <summary>
    /// Incrementally iterates over keys.
    /// </summary>
    public async Task<(long Cursor, string[] Keys)> ScanAsync(long cursor, string? pattern = null, int? count = null, string? type = null, CancellationToken ct = default)
    {
        var args = new List<string> { "SCAN", cursor.ToString(CultureInfo.InvariantCulture) };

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

        if (!string.IsNullOrEmpty(type))
        {
            args.Add("TYPE");
            args.Add(type);
        }

        var result = await _executor.ExecuteAsync(args.ToArray(), ct).ConfigureAwait(false);
        result.ThrowIfError();
        var array = result.AsArray();
        
        if (array == null || array.Length < 2)
            return (0, Array.Empty<string>());

        var newCursor = long.Parse(array[0].AsString() ?? "0", CultureInfo.InvariantCulture);
        var keys = array[1].AsStringArray() ?? Array.Empty<string>();
        
        return (newCursor, keys);
    }

    /// <summary>
    /// Gets a random key.
    /// </summary>
    public async Task<string?> RandomKeyAsync(CancellationToken ct = default)
    {
        var result = await _executor.ExecuteAsync(new[] { "RANDOMKEY" }, ct).ConfigureAwait(false);
        result.ThrowIfError();
        return result.AsString();
    }

    /// <summary>
    /// Touches keys to update their last access time.
    /// </summary>
    public async Task<long> TouchAsync(params string[] keys)
    {
        return await TouchAsync(keys, CancellationToken.None).ConfigureAwait(false);
    }

    /// <summary>
    /// Touches keys to update their last access time.
    /// </summary>
    public async Task<long> TouchAsync(string[] keys, CancellationToken ct)
    {
        var command = new string[keys.Length + 1];
        command[0] = "TOUCH";
        Array.Copy(keys, 0, command, 1, keys.Length);

        var result = await _executor.ExecuteAsync(command, ct).ConfigureAwait(false);
        result.ThrowIfError();
        return result.AsInteger() ?? 0;
    }
}
