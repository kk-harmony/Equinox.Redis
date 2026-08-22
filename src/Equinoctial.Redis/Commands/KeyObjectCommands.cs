using System;
using System.Collections.Generic;
using System.Globalization;
using System.Threading;
using System.Threading.Tasks;

namespace Equinoctial.Redis.Commands;

/// <summary>
/// Provides Redis OBJECT and serialization commands for keys.
/// </summary>
public sealed class KeyObjectCommands
{
    private readonly ICommandExecutor _executor;

    internal KeyObjectCommands(ICommandExecutor executor)
    {
        _executor = executor;
    }

    /// <summary>
    /// Returns the serialized value of a key.
    /// </summary>
    public async Task<byte[]?> DumpAsync(string key, CancellationToken ct = default)
    {
        var result = await _executor.ExecuteAsync(new[] { "DUMP", key }, ct).ConfigureAwait(false);
        result.ThrowIfError();
        return result.AsBytes();
    }

    /// <summary>
    /// Creates a key from a serialized value.
    /// </summary>
    public async Task<bool> RestoreAsync(string key, byte[] serializedValue, long ttlMs = 0, bool replace = false, CancellationToken ct = default)
    {
        var result = await _executor.ExecuteAsync("RESTORE", new[] { 
            System.Text.Encoding.UTF8.GetBytes(key), 
            System.Text.Encoding.UTF8.GetBytes(ttlMs.ToString(CultureInfo.InvariantCulture)), 
            serializedValue 
        }, ct).ConfigureAwait(false);
        
        result.ThrowIfError();
        return result.IsOk;
    }

    /// <summary>
    /// Gets the encoding of a key's value.
    /// </summary>
    public async Task<string?> EncodingAsync(string key, CancellationToken ct = default)
    {
        var result = await _executor.ExecuteAsync(new[] { "OBJECT", "ENCODING", key }, ct).ConfigureAwait(false);
        result.ThrowIfError();
        return result.AsString();
    }

    /// <summary>
    /// Gets the reference count of a key.
    /// </summary>
    public async Task<long?> RefCountAsync(string key, CancellationToken ct = default)
    {
        var result = await _executor.ExecuteAsync(new[] { "OBJECT", "REFCOUNT", key }, ct).ConfigureAwait(false);
        result.ThrowIfError();
        return result.AsInteger();
    }

    /// <summary>
    /// Gets the idle time of a key (seconds since last access).
    /// </summary>
    public async Task<long?> IdleTimeAsync(string key, CancellationToken ct = default)
    {
        var result = await _executor.ExecuteAsync(new[] { "OBJECT", "IDLETIME", key }, ct).ConfigureAwait(false);
        result.ThrowIfError();
        return result.AsInteger();
    }

    /// <summary>
    /// Gets the frequency of a key (for LFU eviction).
    /// </summary>
    public async Task<long?> FreqAsync(string key, CancellationToken ct = default)
    {
        var result = await _executor.ExecuteAsync(new[] { "OBJECT", "FREQ", key }, ct).ConfigureAwait(false);
        result.ThrowIfError();
        return result.AsInteger();
    }

    /// <summary>
    /// Moves a key to another database.
    /// </summary>
    public async Task<bool> MoveAsync(string key, int database, CancellationToken ct = default)
    {
        var result = await _executor.ExecuteAsync(new[] { "MOVE", key, database.ToString(CultureInfo.InvariantCulture) }, ct).ConfigureAwait(false);
        result.ThrowIfError();
        return result.AsInteger() == 1;
    }

    /// <summary>
    /// Copies a key to another key (Redis 6.2+).
    /// </summary>
    public async Task<bool> CopyAsync(string source, string destination, int? destinationDb = null, bool replace = false, CancellationToken ct = default)
    {
        var args = new List<string> { "COPY", source, destination };

        if (destinationDb.HasValue)
        {
            args.Add("DB");
            args.Add(destinationDb.Value.ToString(CultureInfo.InvariantCulture));
        }

        if (replace)
            args.Add("REPLACE");

        var result = await _executor.ExecuteAsync(args.ToArray(), ct).ConfigureAwait(false);
        result.ThrowIfError();
        return result.AsInteger() == 1;
    }
}
