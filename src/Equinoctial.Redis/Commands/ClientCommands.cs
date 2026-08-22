using System.Globalization;
using System.Threading;
using System.Threading.Tasks;

namespace Equinoctial.Redis.Commands;

/// <summary>
/// Provides Redis CLIENT commands.
/// </summary>
public sealed class ClientCommands
{
    private readonly ICommandExecutor _executor;

    internal ClientCommands(ICommandExecutor executor)
    {
        _executor = executor;
    }

    /// <summary>
    /// Gets the list of client connections.
    /// </summary>
    public async Task<string> ListAsync(CancellationToken ct = default)
    {
        var result = await _executor.ExecuteAsync(new[] { "CLIENT", "LIST" }, ct).ConfigureAwait(false);
        result.ThrowIfError();
        return result.AsString() ?? string.Empty;
    }

    /// <summary>
    /// Gets the current connection name.
    /// </summary>
    public async Task<string?> GetNameAsync(CancellationToken ct = default)
    {
        var result = await _executor.ExecuteAsync(new[] { "CLIENT", "GETNAME" }, ct).ConfigureAwait(false);
        result.ThrowIfError();
        return result.AsString();
    }

    /// <summary>
    /// Sets the current connection name.
    /// </summary>
    public async Task<bool> SetNameAsync(string name, CancellationToken ct = default)
    {
        var result = await _executor.ExecuteAsync(new[] { "CLIENT", "SETNAME", name }, ct).ConfigureAwait(false);
        result.ThrowIfError();
        return result.IsOk;
    }

    /// <summary>
    /// Gets the current connection ID.
    /// </summary>
    public async Task<long> IdAsync(CancellationToken ct = default)
    {
        var result = await _executor.ExecuteAsync(new[] { "CLIENT", "ID" }, ct).ConfigureAwait(false);
        result.ThrowIfError();
        return result.AsInteger() ?? 0;
    }

    /// <summary>
    /// Kills a client connection by address.
    /// </summary>
    public async Task<bool> KillAsync(string address, CancellationToken ct = default)
    {
        var result = await _executor.ExecuteAsync(new[] { "CLIENT", "KILL", address }, ct).ConfigureAwait(false);
        result.ThrowIfError();
        return result.IsOk;
    }

    /// <summary>
    /// Kills client connections by ID.
    /// </summary>
    public async Task<long> KillByIdAsync(long clientId, CancellationToken ct = default)
    {
        var result = await _executor.ExecuteAsync(new[] { "CLIENT", "KILL", "ID", clientId.ToString(CultureInfo.InvariantCulture) }, ct).ConfigureAwait(false);
        result.ThrowIfError();
        return result.AsInteger() ?? 0;
    }
}
