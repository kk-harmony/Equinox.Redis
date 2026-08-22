using System;
using System.Threading;
using System.Threading.Tasks;
using Equinoctial.Redis.Protocol;

namespace Equinoctial.Redis.Connection;

/// <summary>
/// A resilient Redis connection wrapper that automatically reconnects on failure
/// with exponential backoff.
/// </summary>
public sealed class ResilientConnection : IAsyncDisposable, IDisposable
{
    private readonly ConnectionSettings _settings;
    private RedisConnection? _connection;
    private readonly SemaphoreSlim _reconnectLock = new(1, 1);
    private int _reconnectAttempts;
    private volatile bool _disposed;

    /// <summary>Gets whether the connection is currently connected.</summary>
    public bool IsConnected => _connection?.IsConnected == true;

    /// <summary>
    /// Creates a new resilient connection with the specified settings.
    /// </summary>
    public ResilientConnection(ConnectionSettings settings)
    {
        _settings = settings ?? throw new ArgumentNullException(nameof(settings));
    }

    /// <summary>
    /// Establishes the initial connection.
    /// </summary>
    public Task ConnectAsync(CancellationToken ct = default)
        => EnsureConnectedAsync(ct);

    /// <summary>
    /// Executes a Redis command with automatic reconnection on failure.
    /// </summary>
    public Task<RespValue> ExecuteAsync(string[] command, CancellationToken ct = default)
        => ExecuteWithReconnectAsync(c => c.ExecuteAsync(command, ct), ct);

    /// <summary>
    /// Executes a Redis command with binary arguments and automatic reconnection.
    /// </summary>
    public Task<RespValue> ExecuteAsync(string command, byte[][] args, CancellationToken ct = default)
        => ExecuteWithReconnectAsync(c => c.ExecuteAsync(command, args, ct), ct);

    private async Task<RespValue> ExecuteWithReconnectAsync(
        Func<RedisConnection, Task<RespValue>> execute,
        CancellationToken ct)
    {
        if (_disposed)
            throw new ObjectDisposedException(nameof(ResilientConnection));

        var maxRetries = _settings.AutoReconnect ? _settings.MaxReconnectAttempts : 0;
        Exception? lastException = null;

        for (var attempt = 0; attempt <= maxRetries; attempt++)
        {
            try
            {
                await EnsureConnectedAsync(ct).ConfigureAwait(false);
                return await execute(_connection!).ConfigureAwait(false);
            }
            catch (RedisConnectionException ex)
            {
                lastException = ex;
                MarkDisconnected();

                if (attempt >= maxRetries)
                    break;

                await WaitWithBackoffAsync(ct).ConfigureAwait(false);
            }
        }

        throw new RedisConnectionException(
            $"Failed to execute command after {maxRetries + 1} attempts",
            lastException ?? new RedisConnectionException("Unknown connection failure"));
    }

    private async Task EnsureConnectedAsync(CancellationToken ct)
    {
        if (_connection?.IsConnected == true)
            return;

        await _reconnectLock.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            if (_connection?.IsConnected == true)
                return;

            _connection?.Dispose();
            _connection = new RedisConnection(_settings);
            await _connection.ConnectAsync(ct).ConfigureAwait(false);
            Interlocked.Exchange(ref _reconnectAttempts, 0);
        }
        finally
        {
            _reconnectLock.Release();
        }
    }

    private void MarkDisconnected()
    {
        var conn = _connection;
        _connection = null;
        conn?.Dispose();
    }

    private Task WaitWithBackoffAsync(CancellationToken ct)
    {
        var attempt = Interlocked.Increment(ref _reconnectAttempts);
        return ReconnectBackoff.WaitAsync(attempt, ct);
    }

    /// <inheritdoc />
    public void Dispose()
    {
        if (_disposed) return;
        _disposed = true;

        _connection?.Dispose();
        _reconnectLock.Dispose();
    }

    /// <inheritdoc />
    public async ValueTask DisposeAsync()
    {
        if (_disposed) return;
        _disposed = true;

        if (_connection != null)
            await _connection.DisposeAsync().ConfigureAwait(false);

        _reconnectLock.Dispose();
    }
}
