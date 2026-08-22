using System;
using System.Collections.Generic;
using System.Globalization;
using System.Threading;
using System.Threading.Tasks;
using Equinoctial.Redis.Protocol;

namespace Equinoctial.Redis.Commands;

/// <summary>
/// Provides Redis hash commands.
/// </summary>
public sealed class HashCommands
{
    private readonly ICommandExecutor _executor;

    internal HashCommands(ICommandExecutor executor)
    {
        _executor = executor;
    }

    /// <summary>
    /// Sets a field in a hash.
    /// </summary>
    public async ValueTask<bool> HSetAsync(string key, string field, string value, CancellationToken ct = default)
    {
        var args = CommandArgsPool.Rent(4);
        try
        {
            args[0] = "HSET";
            args[1] = key;
            args[2] = field;
            args[3] = value;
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
    /// Sets multiple fields in a hash.
    /// </summary>
    public async Task<long> HSetAsync(string key, IDictionary<string, string> fields, CancellationToken ct = default)
    {
        var command = new string[2 + fields.Count * 2];
        command[0] = "HSET";
        command[1] = key;
        var i = 2;
        foreach (var kv in fields)
        {
            command[i++] = kv.Key;
            command[i++] = kv.Value;
        }

        var result = await _executor.ExecuteAsync(command, ct).ConfigureAwait(false);
        result.ThrowIfError();
        return result.AsInteger() ?? throw new RedisException("Unexpected response type");
    }

    /// <summary>
    /// Sets a field in a hash only if it does not exist.
    /// </summary>
    public async Task<bool> HSetNxAsync(string key, string field, string value, CancellationToken ct = default)
    {
        var args = CommandArgsPool.Rent(4);
        try
        {
            args[0] = "HSETNX";
            args[1] = key;
            args[2] = field;
            args[3] = value;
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
    /// Gets a field from a hash.
    /// </summary>
    public async ValueTask<string?> HGetAsync(string key, string field, CancellationToken ct = default)
    {
        var args = CommandArgsPool.Rent(3);
        try
        {
            args[0] = "HGET";
            args[1] = key;
            args[2] = field;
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
    /// Gets multiple fields from a hash.
    /// </summary>
    public async Task<string?[]> HMGetAsync(string key, string[] fields, CancellationToken ct = default)
    {
        var command = new string[fields.Length + 2];
        command[0] = "HMGET";
        command[1] = key;
        Array.Copy(fields, 0, command, 2, fields.Length);

        var result = await _executor.ExecuteAsync(command, ct).ConfigureAwait(false);
        result.ThrowIfError();
        return result.AsStringArray() ?? Array.Empty<string>();
    }

    /// <summary>
    /// Sets multiple fields in a hash (deprecated, use HSet with dictionary).
    /// </summary>
    public async Task<bool> HMSetAsync(string key, IDictionary<string, string> fields, CancellationToken ct = default)
    {
        var command = new string[2 + fields.Count * 2];
        command[0] = "HMSET";
        command[1] = key;
        var i = 2;
        foreach (var kv in fields)
        {
            command[i++] = kv.Key;
            command[i++] = kv.Value;
        }

        var result = await _executor.ExecuteAsync(command, ct).ConfigureAwait(false);
        result.ThrowIfError();
        return result.IsOk;
    }

    /// <summary>
    /// Gets all fields and values from a hash.
    /// </summary>
    public async Task<Dictionary<string, string>> HGetAllAsync(string key, CancellationToken ct = default)
    {
        var args = CommandArgsPool.Rent(2);
        try
        {
            args[0] = "HGETALL";
            args[1] = key;
            var result = await _executor.ExecuteAsync(args, ct).ConfigureAwait(false);
            result.ThrowIfError();
            var array = result.AsArray();

            var dict = new Dictionary<string, string>();
            if (array == null)
                return dict;

            for (var i = 0; i < array.Length - 1; i += 2)
            {
                var field = array[i].AsString();
                var value = array[i + 1].AsString();
                if (field != null)
                    dict[field] = value ?? string.Empty;
            }

            return dict;
        }
        finally
        {
            CommandArgsPool.Return(args);
        }
    }

    /// <summary>
    /// Deletes fields from a hash.
    /// </summary>
    public async Task<long> HDelAsync(string key, params string[] fields)
    {
        return await HDelAsync(key, fields, CancellationToken.None).ConfigureAwait(false);
    }

    /// <summary>
    /// Deletes fields from a hash.
    /// </summary>
    public async Task<long> HDelAsync(string key, string[] fields, CancellationToken ct)
    {
        if (fields.Length == 1)
        {
            var args = CommandArgsPool.Rent(3);
            try
            {
                args[0] = "HDEL";
                args[1] = key;
                args[2] = fields[0];
                var single = await _executor.ExecuteAsync(args, ct).ConfigureAwait(false);
                single.ThrowIfError();
                return single.AsInteger() ?? throw new RedisException("Unexpected response type");
            }
            finally
            {
                CommandArgsPool.Return(args);
            }
        }

        var command = new string[fields.Length + 2];
        command[0] = "HDEL";
        command[1] = key;
        Array.Copy(fields, 0, command, 2, fields.Length);

        var result = await _executor.ExecuteAsync(command, ct).ConfigureAwait(false);
        result.ThrowIfError();
        return result.AsInteger() ?? throw new RedisException("Unexpected response type");
    }

    /// <summary>
    /// Checks if a field exists in a hash.
    /// </summary>
    public async Task<bool> HExistsAsync(string key, string field, CancellationToken ct = default)
    {
        var args = CommandArgsPool.Rent(3);
        try
        {
            args[0] = "HEXISTS";
            args[1] = key;
            args[2] = field;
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
    /// Gets the number of fields in a hash.
    /// </summary>
    public async Task<long> HLenAsync(string key, CancellationToken ct = default)
    {
        var args = CommandArgsPool.Rent(2);
        try
        {
            args[0] = "HLEN";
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
    /// Gets all field names in a hash.
    /// </summary>
    public async Task<string[]> HKeysAsync(string key, CancellationToken ct = default)
    {
        var args = CommandArgsPool.Rent(2);
        try
        {
            args[0] = "HKEYS";
            args[1] = key;
            var result = await _executor.ExecuteAsync(args, ct).ConfigureAwait(false);
            result.ThrowIfError();
            return result.AsStringArray() ?? Array.Empty<string>();
        }
        finally
        {
            CommandArgsPool.Return(args);
        }
    }

    /// <summary>
    /// Gets all values in a hash.
    /// </summary>
    public async Task<string[]> HValsAsync(string key, CancellationToken ct = default)
    {
        var args = CommandArgsPool.Rent(2);
        try
        {
            args[0] = "HVALS";
            args[1] = key;
            var result = await _executor.ExecuteAsync(args, ct).ConfigureAwait(false);
            result.ThrowIfError();
            return result.AsStringArray() ?? Array.Empty<string>();
        }
        finally
        {
            CommandArgsPool.Return(args);
        }
    }

    /// <summary>
    /// Increments the integer value of a hash field.
    /// </summary>
    public async Task<long> HIncrByAsync(string key, string field, long increment, CancellationToken ct = default)
    {
        var result = await _executor.ExecuteAsync(new[] { "HINCRBY", key, field, increment.ToString(CultureInfo.InvariantCulture) }, ct).ConfigureAwait(false);
        result.ThrowIfError();
        return result.AsInteger() ?? throw new RedisException("Unexpected response type");
    }

    /// <summary>
    /// Increments the float value of a hash field.
    /// </summary>
    public async Task<double> HIncrByFloatAsync(string key, string field, double increment, CancellationToken ct = default)
    {
        var result = await _executor.ExecuteAsync(new[] { "HINCRBYFLOAT", key, field, increment.ToString(CultureInfo.InvariantCulture) }, ct).ConfigureAwait(false);
        result.ThrowIfError();
        return double.Parse(result.AsString() ?? "0", CultureInfo.InvariantCulture);
    }

    /// <summary>
    /// Gets the length of the value of a hash field.
    /// </summary>
    public async Task<long> HStrLenAsync(string key, string field, CancellationToken ct = default)
    {
        var result = await _executor.ExecuteAsync(new[] { "HSTRLEN", key, field }, ct).ConfigureAwait(false);
        result.ThrowIfError();
        return result.AsInteger() ?? 0;
    }

    /// <summary>
    /// Gets random fields from a hash (Redis 6.2+).
    /// </summary>
    public async Task<string[]> HRandFieldAsync(string key, int count = 1, bool withValues = false, CancellationToken ct = default)
    {
        var args = new List<string> { "HRANDFIELD", key, count.ToString(CultureInfo.InvariantCulture) };
        
        if (withValues)
            args.Add("WITHVALUES");

        var result = await _executor.ExecuteAsync(args.ToArray(), ct).ConfigureAwait(false);
        result.ThrowIfError();
        return result.AsStringArray() ?? Array.Empty<string>();
    }

    /// <summary>
    /// Incrementally iterates over a hash.
    /// </summary>
    public async Task<(long Cursor, Dictionary<string, string> Fields)> HScanAsync(string key, long cursor, string? pattern = null, int? count = null, CancellationToken ct = default)
    {
        var args = new List<string> { "HSCAN", key, cursor.ToString(CultureInfo.InvariantCulture) };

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
            return (0, new Dictionary<string, string>());

        var newCursor = long.Parse(array[0].AsString() ?? "0", CultureInfo.InvariantCulture);
        var fieldsArray = array[1].AsArray();
        var fields = new Dictionary<string, string>();

        if (fieldsArray != null)
        {
            for (var i = 0; i < fieldsArray.Length - 1; i += 2)
            {
                var field = fieldsArray[i].AsString();
                var value = fieldsArray[i + 1].AsString();
                if (field != null)
                {
                    fields[field] = value ?? string.Empty;
                }
            }
        }
        
        return (newCursor, fields);
    }
}
