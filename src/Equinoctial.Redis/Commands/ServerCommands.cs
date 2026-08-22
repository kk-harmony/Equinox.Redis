using System;
using System.Collections.Generic;
using System.Globalization;
using System.Threading;
using System.Threading.Tasks;
using Equinoctial.Redis.Protocol;

namespace Equinoctial.Redis.Commands;

/// <summary>
/// Provides Redis server commands.
/// </summary>
public sealed class ServerCommands
{
    private readonly ICommandExecutor _executor;
    private ConfigCommands? _config;
    private ClientCommands? _client;

    internal ServerCommands(ICommandExecutor executor)
    {
        _executor = executor;
    }

    /// <summary>Gets CONFIG commands.</summary>
    public ConfigCommands Config => _config ??= new ConfigCommands(_executor);

    /// <summary>Gets CLIENT commands.</summary>
    public ClientCommands Client => _client ??= new ClientCommands(_executor);

    private static readonly string[] PingCommand = { "PING" };

    /// <summary>
    /// Pings the server.
    /// </summary>
    public async ValueTask<string> PingAsync(string? message = null, CancellationToken ct = default)
    {
        var command = message != null ? new[] { "PING", message } : PingCommand;
        var result = await _executor.ExecuteAsync(command, ct).ConfigureAwait(false);
        result.ThrowIfError();
        return result.AsString() ?? "PONG";
    }

    /// <summary>
    /// Returns the server time.
    /// </summary>
    public async Task<(long UnixTimestamp, long Microseconds)> TimeAsync(CancellationToken ct = default)
    {
        var result = await _executor.ExecuteAsync(new[] { "TIME" }, ct).ConfigureAwait(false);
        result.ThrowIfError();
        var array = result.AsArray();
        
        if (array == null || array.Length < 2)
            return (0, 0);

        return (
            long.Parse(array[0].AsString() ?? "0", CultureInfo.InvariantCulture),
            long.Parse(array[1].AsString() ?? "0", CultureInfo.InvariantCulture)
        );
    }

    /// <summary>
    /// Gets server information.
    /// </summary>
    public async Task<string> InfoAsync(string? section = null, CancellationToken ct = default)
    {
        var command = section != null ? new[] { "INFO", section } : new[] { "INFO" };
        var result = await _executor.ExecuteAsync(command, ct).ConfigureAwait(false);
        result.ThrowIfError();
        return result.AsString() ?? string.Empty;
    }

    /// <summary>
    /// Gets server information as a dictionary.
    /// </summary>
    public async Task<Dictionary<string, string>> InfoDictAsync(string? section = null, CancellationToken ct = default)
    {
        var info = await InfoAsync(section, ct).ConfigureAwait(false);
        var dict = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);

        foreach (var line in info.Split(new[] { '\r', '\n' }, StringSplitOptions.RemoveEmptyEntries))
        {
            if (line.StartsWith("#"))
                continue;

            var colonIndex = line.IndexOf(':');
            if (colonIndex > 0)
            {
                dict[line.Substring(0, colonIndex)] = line.Substring(colonIndex + 1);
            }
        }

        return dict;
    }

    /// <summary>
    /// Returns the number of keys in the current database.
    /// </summary>
    public async Task<long> DbSizeAsync(CancellationToken ct = default)
    {
        var result = await _executor.ExecuteAsync(new[] { "DBSIZE" }, ct).ConfigureAwait(false);
        result.ThrowIfError();
        return result.AsInteger() ?? 0;
    }

    /// <summary>
    /// Deletes all keys from the current database.
    /// </summary>
    public async Task<bool> FlushDbAsync(bool async = false, CancellationToken ct = default)
    {
        var command = async ? new[] { "FLUSHDB", "ASYNC" } : new[] { "FLUSHDB" };
        var result = await _executor.ExecuteAsync(command, ct).ConfigureAwait(false);
        result.ThrowIfError();
        return result.IsOk;
    }

    /// <summary>
    /// Deletes all keys from all databases.
    /// </summary>
    public async Task<bool> FlushAllAsync(bool async = false, CancellationToken ct = default)
    {
        var command = async ? new[] { "FLUSHALL", "ASYNC" } : new[] { "FLUSHALL" };
        var result = await _executor.ExecuteAsync(command, ct).ConfigureAwait(false);
        result.ThrowIfError();
        return result.IsOk;
    }

    /// <summary>
    /// Selects a database.
    /// </summary>
    public async Task<bool> SelectAsync(int database, CancellationToken ct = default)
    {
        var result = await _executor.ExecuteAsync(new[] { "SELECT", database.ToString(CultureInfo.InvariantCulture) }, ct).ConfigureAwait(false);
        result.ThrowIfError();
        return result.IsOk;
    }

    /// <summary>
    /// Synchronously saves the dataset to disk.
    /// </summary>
    public async Task<bool> SaveAsync(CancellationToken ct = default)
    {
        var result = await _executor.ExecuteAsync(new[] { "SAVE" }, ct).ConfigureAwait(false);
        result.ThrowIfError();
        return result.IsOk;
    }

    /// <summary>
    /// Asynchronously saves the dataset to disk.
    /// </summary>
    public async Task<bool> BgSaveAsync(CancellationToken ct = default)
    {
        var result = await _executor.ExecuteAsync(new[] { "BGSAVE" }, ct).ConfigureAwait(false);
        result.ThrowIfError();
        return true;
    }

    /// <summary>
    /// Gets the timestamp of the last successful save.
    /// </summary>
    public async Task<long> LastSaveAsync(CancellationToken ct = default)
    {
        var result = await _executor.ExecuteAsync(new[] { "LASTSAVE" }, ct).ConfigureAwait(false);
        result.ThrowIfError();
        return result.AsInteger() ?? 0;
    }

    /// <summary>
    /// Asynchronously rewrites the AOF file.
    /// </summary>
    public async Task<bool> BgRewriteAofAsync(CancellationToken ct = default)
    {
        var result = await _executor.ExecuteAsync(new[] { "BGREWRITEAOF" }, ct).ConfigureAwait(false);
        result.ThrowIfError();
        return true;
    }

    /// <summary>
    /// Returns the slowlog entries.
    /// </summary>
    public async Task<RespValue[]?> SlowLogGetAsync(int? count = null, CancellationToken ct = default)
    {
        var command = count.HasValue 
            ? new[] { "SLOWLOG", "GET", count.Value.ToString(CultureInfo.InvariantCulture) } 
            : new[] { "SLOWLOG", "GET" };
        var result = await _executor.ExecuteAsync(command, ct).ConfigureAwait(false);
        result.ThrowIfError();
        return result.AsArray();
    }

    /// <summary>
    /// Returns the number of slowlog entries.
    /// </summary>
    public async Task<long> SlowLogLenAsync(CancellationToken ct = default)
    {
        var result = await _executor.ExecuteAsync(new[] { "SLOWLOG", "LEN" }, ct).ConfigureAwait(false);
        result.ThrowIfError();
        return result.AsInteger() ?? 0;
    }

    /// <summary>
    /// Resets the slowlog.
    /// </summary>
    public async Task<bool> SlowLogResetAsync(CancellationToken ct = default)
    {
        var result = await _executor.ExecuteAsync(new[] { "SLOWLOG", "RESET" }, ct).ConfigureAwait(false);
        result.ThrowIfError();
        return result.IsOk;
    }

    /// <summary>
    /// Returns memory usage of a key in bytes.
    /// </summary>
    public async Task<long?> MemoryUsageAsync(string key, int? samples = null, CancellationToken ct = default)
    {
        var args = new List<string> { "MEMORY", "USAGE", key };
        
        if (samples.HasValue)
        {
            args.Add("SAMPLES");
            args.Add(samples.Value.ToString(CultureInfo.InvariantCulture));
        }

        var result = await _executor.ExecuteAsync(args.ToArray(), ct).ConfigureAwait(false);
        result.ThrowIfError();
        return result.AsInteger();
    }

    /// <summary>
    /// Echoes a message.
    /// </summary>
    public async Task<string?> EchoAsync(string message, CancellationToken ct = default)
    {
        var result = await _executor.ExecuteAsync(new[] { "ECHO", message }, ct).ConfigureAwait(false);
        result.ThrowIfError();
        return result.AsString();
    }

    /// <summary>
    /// Executes a raw command.
    /// </summary>
    public async Task<RespValue> ExecuteRawAsync(string[] command, CancellationToken ct = default)
    {
        return await _executor.ExecuteAsync(command, ct).ConfigureAwait(false);
    }
}
