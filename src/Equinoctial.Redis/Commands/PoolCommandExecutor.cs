using System.Threading;
using System.Threading.Tasks;
using Equinoctial.Redis.Connection;
using Equinoctial.Redis.Protocol;

namespace Equinoctial.Redis.Commands;

/// <summary>
/// Adapts <see cref="ConnectionPool"/> to <see cref="ICommandExecutor"/>.
/// </summary>
internal sealed class PoolCommandExecutor : ICommandExecutor
{
    private readonly ConnectionPool _pool;

    public PoolCommandExecutor(ConnectionPool pool)
    {
        _pool = pool;
    }

    public ValueTask<RespValue> ExecuteAsync(string[] command, CancellationToken ct = default)
        => _pool.ExecuteAsync(command, ct);

    public ValueTask<RespValue> ExecuteAsync(string command, byte[][] args, CancellationToken ct = default)
        => _pool.ExecuteAsync(command, args, ct);
}
