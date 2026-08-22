using System;
using System.Threading;
using System.Threading.Tasks;

namespace Equinoctial.Redis.Commands;

/// <summary>
/// Provides Redis HyperLogLog commands.
/// </summary>
public sealed class HyperLogLogCommands
{
    private readonly ICommandExecutor _executor;

    internal HyperLogLogCommands(ICommandExecutor executor)
    {
        _executor = executor;
    }

    /// <summary>Adds elements to a HyperLogLog.</summary>
    public Task<bool> AddAsync(string key, params string[] elements)
        => AddAsync(key, elements, CancellationToken.None);

    /// <summary>Adds elements to a HyperLogLog.</summary>
    public async Task<bool> AddAsync(string key, string[] elements, CancellationToken ct)
    {
        if (elements == null || elements.Length == 0)
            throw new ArgumentException("At least one element is required", nameof(elements));

        var command = new string[elements.Length + 2];
        command[0] = "PFADD";
        command[1] = key;
        Array.Copy(elements, 0, command, 2, elements.Length);

        var result = await _executor.ExecuteAsync(command, ct).ConfigureAwait(false);
        result.ThrowIfError();
        return result.AsInteger() == 1;
    }

    /// <summary>Returns the approximated cardinality of the HyperLogLog(s).</summary>
    public Task<long> CountAsync(params string[] keys)
        => CountAsync(keys, CancellationToken.None);

    /// <summary>Returns the approximated cardinality of the HyperLogLog(s).</summary>
    public async Task<long> CountAsync(string[] keys, CancellationToken ct)
    {
        if (keys == null || keys.Length == 0)
            throw new ArgumentException("At least one key is required", nameof(keys));

        var command = new string[keys.Length + 1];
        command[0] = "PFCOUNT";
        Array.Copy(keys, 0, command, 1, keys.Length);

        var result = await _executor.ExecuteAsync(command, ct).ConfigureAwait(false);
        result.ThrowIfError();
        return result.AsInteger() ?? throw new RedisException("Unexpected response type");
    }

    /// <summary>Merges multiple HyperLogLogs into a destination key.</summary>
    public Task MergeAsync(string destKey, params string[] sourceKeys)
        => MergeAsync(destKey, sourceKeys, CancellationToken.None);

    /// <summary>Merges multiple HyperLogLogs into a destination key.</summary>
    public async Task MergeAsync(string destKey, string[] sourceKeys, CancellationToken ct)
    {
        if (sourceKeys == null || sourceKeys.Length == 0)
            throw new ArgumentException("At least one source key is required", nameof(sourceKeys));

        var command = new string[sourceKeys.Length + 2];
        command[0] = "PFMERGE";
        command[1] = destKey;
        Array.Copy(sourceKeys, 0, command, 2, sourceKeys.Length);

        var result = await _executor.ExecuteAsync(command, ct).ConfigureAwait(false);
        result.ThrowIfError();
        if (!result.IsOk)
            throw new RedisException("Unexpected response type");
    }
}
