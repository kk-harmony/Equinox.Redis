using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;

namespace Equinoctial.Redis.Commands;

/// <summary>
/// Provides Redis CONFIG commands.
/// </summary>
public sealed class ConfigCommands
{
    private readonly ICommandExecutor _executor;

    internal ConfigCommands(ICommandExecutor executor)
    {
        _executor = executor;
    }

    /// <summary>
    /// Gets a configuration parameter.
    /// </summary>
    public async Task<Dictionary<string, string>> GetAsync(string pattern, CancellationToken ct = default)
    {
        var result = await _executor.ExecuteAsync(new[] { "CONFIG", "GET", pattern }, ct).ConfigureAwait(false);
        result.ThrowIfError();
        var array = result.AsArray();
        var dict = new Dictionary<string, string>(System.StringComparer.OrdinalIgnoreCase);

        if (array != null)
        {
            for (var i = 0; i < array.Length - 1; i += 2)
            {
                var key = array[i].AsString();
                var value = array[i + 1].AsString();
                if (key != null)
                {
                    dict[key] = value ?? string.Empty;
                }
            }
        }

        return dict;
    }

    /// <summary>
    /// Sets a configuration parameter.
    /// </summary>
    public async Task<bool> SetAsync(string parameter, string value, CancellationToken ct = default)
    {
        var result = await _executor.ExecuteAsync(new[] { "CONFIG", "SET", parameter, value }, ct).ConfigureAwait(false);
        result.ThrowIfError();
        return result.IsOk;
    }

    /// <summary>
    /// Resets the stats returned by INFO.
    /// </summary>
    public async Task<bool> ResetStatAsync(CancellationToken ct = default)
    {
        var result = await _executor.ExecuteAsync(new[] { "CONFIG", "RESETSTAT" }, ct).ConfigureAwait(false);
        result.ThrowIfError();
        return result.IsOk;
    }

    /// <summary>
    /// Rewrites the configuration file.
    /// </summary>
    public async Task<bool> RewriteAsync(CancellationToken ct = default)
    {
        var result = await _executor.ExecuteAsync(new[] { "CONFIG", "REWRITE" }, ct).ConfigureAwait(false);
        result.ThrowIfError();
        return result.IsOk;
    }
}
