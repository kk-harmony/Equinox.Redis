using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Equinoctial.Redis.Protocol;

namespace Equinoctial.Redis.Connection;

/// <summary>
/// Represents a connection borrowed from the pool. Dispose/Invalidate are single-shot and idempotent.
/// </summary>
public sealed class PooledConnection : IAsyncDisposable, IDisposable
{
    private readonly ConnectionPool _pool;
    private readonly RedisConnection _connection;
    private int _released; // 0 = held, 1 = released

    internal PooledConnection(ConnectionPool pool, RedisConnection connection)
    {
        _pool = pool;
        _connection = connection;
    }

    /// <summary>Gets the underlying Redis connection.</summary>
    internal RedisConnection Connection => _connection;

    /// <summary>
    /// Executes a Redis command.
    /// </summary>
    public Task<RespValue> ExecuteAsync(string[] command, CancellationToken ct = default)
        => _connection.ExecuteAsync(command, ct);

    /// <summary>
    /// Executes a Redis command with binary arguments.
    /// </summary>
    public Task<RespValue> ExecuteAsync(string command, byte[][] args, CancellationToken ct = default)
        => _connection.ExecuteAsync(command, args, ct);

    /// <summary>
    /// Executes commands as a true pipeline on this connection.
    /// </summary>
    public Task<RespValue[]> ExecutePipelineAsync(IReadOnlyList<string[]> commands, CancellationToken ct = default)
        => _connection.ExecutePipelineAsync(commands, ct);

    /// <summary>
    /// Returns the connection to the pool if healthy; otherwise disposes it.
    /// </summary>
    public void Dispose()
    {
        if (Interlocked.Exchange(ref _released, 1) != 0)
            return;

        _pool.Return(_connection);
    }

    /// <summary>
    /// Disposes the connection without returning it to the pool.
    /// </summary>
    public void Invalidate()
    {
        if (Interlocked.Exchange(ref _released, 1) != 0)
            return;

        _pool.Invalidate(_connection);
    }

    /// <inheritdoc />
    public ValueTask DisposeAsync()
    {
        Dispose();
        return default;
    }
}
