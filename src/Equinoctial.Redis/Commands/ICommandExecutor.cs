using System.Threading;
using System.Threading.Tasks;
using Equinoctial.Redis.Protocol;

namespace Equinoctial.Redis.Commands;

/// <summary>
/// Interface for executing Redis commands.
/// </summary>
public interface ICommandExecutor
{
    /// <summary>
    /// Executes a Redis command with string arguments.
    /// </summary>
    /// <param name="command">The command arguments (first argument is the command name).</param>
    /// <param name="ct">Cancellation token.</param>
    /// <returns>The RESP response value.</returns>
    ValueTask<RespValue> ExecuteAsync(string[] command, CancellationToken ct = default);

    /// <summary>
    /// Executes a Redis command with binary arguments.
    /// </summary>
    /// <param name="command">The command name.</param>
    /// <param name="args">Binary arguments.</param>
    /// <param name="ct">Cancellation token.</param>
    /// <returns>The RESP response value.</returns>
    ValueTask<RespValue> ExecuteAsync(string command, byte[][] args, CancellationToken ct = default);
}
