using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Equinoctial.Redis.Connection;
using Equinoctial.Redis.Protocol;

namespace Equinoctial.Redis.Commands;

/// <summary>
/// A connection-affine Redis transaction (WATCH / MULTI / EXEC / DISCARD).
/// All commands run on the same pooled connection until dispose.
/// </summary>
public sealed class RedisTransaction : IAsyncDisposable
{
    private readonly ConnectionPool _pool;
    private readonly RedisConnection _connection;
    private readonly List<string[]> _queued = new();
    private bool _completed;
    private bool _disposed;

    private RedisTransaction(ConnectionPool pool, RedisConnection connection)
    {
        _pool = pool;
        _connection = connection;
    }

    /// <summary>Gets the number of queued commands.</summary>
    public int Count => _queued.Count;

    /// <summary>
    /// Begins a transaction session by borrowing a dedicated pooled connection.
    /// </summary>
    internal static async Task<RedisTransaction> BeginAsync(ConnectionPool pool, CancellationToken ct = default)
    {
        if (pool == null)
            throw new ArgumentNullException(nameof(pool));

        var pooled = await pool.GetAsync(ct).ConfigureAwait(false);
        return BeginFromConnection(pool, pooled.Connection);
    }

    /// <summary>
    /// Creates a transaction around an already-borrowed connection (caller must not dispose the borrow).
    /// </summary>
    internal static RedisTransaction BeginFromConnection(ConnectionPool pool, RedisConnection connection)
    {
        if (pool == null)
            throw new ArgumentNullException(nameof(pool));
        if (connection == null)
            throw new ArgumentNullException(nameof(connection));

        return new RedisTransaction(pool, connection);
    }

    /// <summary>
    /// Watches keys for optimistic locking (must be called before <see cref="ExecAsync"/>).
    /// </summary>
    public async Task WatchAsync(params string[] keys)
    {
        ThrowIfUnavailable();
        if (keys == null || keys.Length == 0)
            throw new ArgumentException("At least one key is required", nameof(keys));

        var command = new string[keys.Length + 1];
        command[0] = "WATCH";
        Array.Copy(keys, 0, command, 1, keys.Length);

        var result = await _connection.ExecuteAsync(command).ConfigureAwait(false);
        result.ThrowIfError();
    }

    /// <summary>
    /// Clears all watched keys on this connection.
    /// </summary>
    public async Task UnwatchAsync(CancellationToken ct = default)
    {
        ThrowIfUnavailable();
        var result = await _connection.ExecuteAsync(new[] { "UNWATCH" }, ct).ConfigureAwait(false);
        result.ThrowIfError();
    }

    /// <summary>
    /// Queues a command to run inside MULTI/EXEC.
    /// </summary>
    public RedisTransaction Queue(params string[] command)
    {
        ThrowIfUnavailable();
        if (command == null || command.Length == 0)
            throw new ArgumentException("Command must have at least one argument", nameof(command));

        _queued.Add(command);
        return this;
    }

    /// <summary>
    /// Executes MULTI + queued commands + EXEC as a pipeline on this connection.
    /// Returns null when EXEC aborts due to WATCH.
    /// </summary>
    public async Task<RespValue[]?> ExecAsync(CancellationToken ct = default)
    {
        ThrowIfUnavailable();

        var batch = new List<string[]>(_queued.Count + 2)
        {
            new[] { "MULTI" }
        };
        batch.AddRange(_queued);
        batch.Add(new[] { "EXEC" });

        var responses = await _connection.ExecutePipelineAsync(batch, ct).ConfigureAwait(false);
        _completed = true;

        // MULTI -> OK, each queued -> QUEUED, EXEC -> array|null
        for (var i = 0; i < responses.Length - 1; i++)
            responses[i].ThrowIfError();

        var execResult = responses[responses.Length - 1];
        if (execResult.IsError)
            execResult.ThrowIfError();
        if (execResult.IsNull)
            return null;

        return execResult.AsArray();
    }

    /// <summary>
    /// Discards the transaction without executing queued commands.
    /// If MULTI was not sent yet, simply clears the queue.
    /// </summary>
    public async Task DiscardAsync(CancellationToken ct = default)
    {
        ThrowIfUnavailable();

        if (_queued.Count == 0)
        {
            _completed = true;
            return;
        }

        // Send MULTI + DISCARD so Redis clears any partial state; queue never executed
        var responses = await _connection.ExecutePipelineAsync(
            new[]
            {
                new[] { "MULTI" },
                new[] { "DISCARD" }
            }, ct).ConfigureAwait(false);

        responses[1].ThrowIfError();
        _queued.Clear();
        _completed = true;
    }

    private void ThrowIfUnavailable()
    {
        if (_disposed)
            throw new ObjectDisposedException(nameof(RedisTransaction));
        if (_completed)
            throw new InvalidOperationException("Transaction has already been completed");
    }

    /// <inheritdoc />
    public async ValueTask DisposeAsync()
    {
        if (_disposed) return;
        _disposed = true;

        try
        {
            if (!_completed && _connection.IsConnected)
            {
                try
                {
                    await _connection.ExecuteAsync(new[] { "UNWATCH" }).ConfigureAwait(false);
                }
                catch { }
            }
        }
        finally
        {
            if (_connection.IsConnected)
                _pool.Return(_connection);
            else
                _pool.Invalidate(_connection);
        }
    }
}
