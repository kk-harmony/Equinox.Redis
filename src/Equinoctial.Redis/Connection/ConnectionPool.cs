using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Channels;
using System.Threading.Tasks;
using Equinoctial.Redis.Diagnostics;
using Equinoctial.Redis.Protocol;

namespace Equinoctial.Redis.Connection;

/// <summary>
/// Manages a pool of Redis connections for concurrent access,
/// with automatic reconnect/retry on connection failures.
/// When multiplexing is enabled, non-blocking commands share multiplex sockets.
/// </summary>
public sealed class ConnectionPool : IAsyncDisposable, IDisposable
{
    private readonly Channel<RedisConnection> _pool;
    private readonly ConnectionSettings _settings;
    private readonly IRedisDiagnostics _diagnostics;
    private readonly object _trimLock = new();
    private readonly Timer? _trimTimer;
    private readonly MultiplexedConnection[]? _multiplex;
    private int _connectionCount;
    private int _activeBorrows;
    private int _multiplexRoundRobin;
    private volatile bool _disposed;

    /// <summary>Gets the current number of exclusive connections in the pool.</summary>
    public int ConnectionCount => _connectionCount;

    /// <summary>Gets the number of exclusive connections currently borrowed.</summary>
    public int ActiveBorrows => Volatile.Read(ref _activeBorrows);

    /// <summary>Gets the number of multiplex sockets (0 when multiplexing is disabled).</summary>
    public int MultiplexConnectionCount => _multiplex?.Length ?? 0;

    /// <summary>Gets the settings for this pool.</summary>
    public ConnectionSettings Settings => _settings;

    /// <summary>
    /// Initializes a new instance of the <see cref="ConnectionPool"/> class.
    /// </summary>
    public ConnectionPool(ConnectionSettings settings)
    {
        _settings = settings ?? throw new ArgumentNullException(nameof(settings));
        _diagnostics = settings.Diagnostics ?? NullRedisDiagnostics.Instance;

        if (settings.MaxPoolSize < 1)
            throw new ArgumentException("MaxPoolSize must be at least 1", nameof(settings));

        if (settings.MinPoolSize < 0)
            throw new ArgumentException("MinPoolSize cannot be negative", nameof(settings));

        if (settings.EnableMultiplexing && settings.MultiplexConnectionCount < 1)
            throw new ArgumentException("MultiplexConnectionCount must be at least 1 when multiplexing is enabled", nameof(settings));

        _pool = Channel.CreateBounded<RedisConnection>(new BoundedChannelOptions(settings.MaxPoolSize)
        {
            FullMode = BoundedChannelFullMode.Wait,
            SingleReader = false,
            SingleWriter = false
        });

        if (settings.EnableMultiplexing)
        {
            _multiplex = new MultiplexedConnection[settings.MultiplexConnectionCount];
            for (var i = 0; i < _multiplex.Length; i++)
                _multiplex[i] = new MultiplexedConnection(settings);
        }

        if (settings.IdleConnectionTimeout > TimeSpan.Zero)
        {
            var periodMs = Math.Max(250, (int)(settings.IdleConnectionTimeout.TotalMilliseconds / 2));
            _trimTimer = new Timer(
                _ =>
                {
                    try { TrimIdleConnections(); }
                    catch { /* best-effort */ }
                },
                null,
                periodMs,
                periodMs);
        }
    }

    /// <summary>
    /// Gets a connection from the exclusive pool (pipelines, transactions, blocking commands).
    /// </summary>
    public async ValueTask<PooledConnection> GetAsync(CancellationToken ct = default)
    {
        ThrowIfDisposed();

        while (_pool.Reader.TryRead(out var existing))
        {
            if (!existing.IsConnected)
            {
                Discard(existing);
                continue;
            }

            if (ShouldTrimIdle(existing))
            {
                Discard(existing);
                continue;
            }

            return Borrow(existing);
        }

        if (TryReserveSlot())
        {
            var connection = new RedisConnection(_settings);
            try
            {
                await connection.ConnectAsync(ct).ConfigureAwait(false);
                return Borrow(connection);
            }
            catch
            {
                Discard(connection);
                throw;
            }
        }

        using var io = CommandIoTimeout.ForTimeout(_settings.CommandTimeout, ct);

        try
        {
            var connection = await _pool.Reader.ReadAsync(io.Token).ConfigureAwait(false);

            if (!connection.IsConnected || ShouldTrimIdle(connection))
            {
                Discard(connection);
                return await GetAsync(ct).ConfigureAwait(false);
            }

            return Borrow(connection);
        }
        catch (OperationCanceledException) when (io.IsTimeout(ct))
        {
            DiagnosticsGuard.OnPoolTimeout(_diagnostics, $"{_settings.Host}:{_settings.Port}");
            throw new RedisTimeoutException("Timed out waiting for available connection from pool");
        }
    }

    /// <summary>
    /// Executes a command, using multiplex sockets for non-blocking commands when enabled.
    /// </summary>
    public ValueTask<RespValue> ExecuteAsync(string[] command, CancellationToken ct = default)
    {
        ThrowIfDisposed();
        if (_multiplex != null && !CommandTimeoutPolicy.NeedsExclusive(command))
        {
            var mux = NextMultiplex();
            if (mux.IsConnected)
                return mux.ExecuteAsync(command, ct);

            return ExecuteMultiplexWithReconnectAsync(m => m.ExecuteAsync(command, ct), ct);
        }

        return ExecuteExclusiveWithReconnectAsync(c => c.ExecuteAsync(command, ct), ct);
    }

    /// <summary>
    /// Executes a command with binary arguments, using multiplex when enabled.
    /// </summary>
    public ValueTask<RespValue> ExecuteAsync(string command, byte[][] args, CancellationToken ct = default)
    {
        ThrowIfDisposed();
        if (_multiplex != null)
        {
            var mux = NextMultiplex();
            if (mux.IsConnected)
                return mux.ExecuteAsync(command, args, ct);

            return ExecuteMultiplexWithReconnectAsync(m => m.ExecuteAsync(command, args, ct), ct);
        }

        return ExecuteExclusiveWithReconnectAsync(c => c.ExecuteAsync(command, args, ct), ct);
    }

    /// <summary>
    /// Executes commands as a true pipeline (write-all, read-all) on one exclusive pooled connection.
    /// </summary>
    public Task<RespValue[]> ExecutePipelineAsync(
        IReadOnlyList<string[]> commands,
        CancellationToken ct = default)
        => ExecutePipelineWithReconnectAsync(commands, ct);

    private async Task<RespValue[]> ExecutePipelineWithReconnectAsync(
        IReadOnlyList<string[]> commands,
        CancellationToken ct)
    {
        ThrowIfDisposed();

        if (commands == null)
            throw new ArgumentNullException(nameof(commands));

        if (commands.Count == 0)
            return Array.Empty<RespValue>();

        var maxRetries = _settings.AutoReconnect ? _settings.MaxReconnectAttempts : 0;
        Exception? lastException = null;

        for (var attempt = 0; attempt <= maxRetries; attempt++)
        {
            PooledConnection? pooled = null;
            try
            {
                pooled = await GetAsync(ct).ConfigureAwait(false);
                var results = await pooled.ExecutePipelineAsync(commands, ct).ConfigureAwait(false);
                pooled.Dispose();
                return results;
            }
            catch (RedisConnectionException ex)
            {
                lastException = ex;
                pooled?.Invalidate();
                DiagnosticsGuard.OnReconnect(_diagnostics, $"{_settings.Host}:{_settings.Port}", attempt + 1);

                if (attempt >= maxRetries)
                    break;

                await ReconnectBackoff.WaitAsync(attempt + 1, ct).ConfigureAwait(false);
            }
            catch
            {
                pooled?.Dispose();
                throw;
            }
        }

        throw new RedisConnectionException(
            $"Failed to execute pipeline after {maxRetries + 1} attempts",
            lastException ?? new RedisConnectionException("Unknown connection failure"));
    }

    private async ValueTask<RespValue> ExecuteMultiplexWithReconnectAsync(
        Func<MultiplexedConnection, ValueTask<RespValue>> execute,
        CancellationToken ct)
    {
        ThrowIfDisposed();

        var maxRetries = _settings.AutoReconnect ? _settings.MaxReconnectAttempts : 0;
        Exception? lastException = null;

        for (var attempt = 0; attempt <= maxRetries; attempt++)
        {
            var mux = NextMultiplex();
            try
            {
                await mux.EnsureConnectedAsync(ct).ConfigureAwait(false);
                return await execute(mux).ConfigureAwait(false);
            }
            catch (RedisConnectionException ex)
            {
                lastException = ex;
                mux.Invalidate(ex);
                DiagnosticsGuard.OnReconnect(_diagnostics, $"{_settings.Host}:{_settings.Port}", attempt + 1);

                if (attempt >= maxRetries)
                    break;

                await ReconnectBackoff.WaitAsync(attempt + 1, ct).ConfigureAwait(false);
            }
        }

        throw new RedisConnectionException(
            $"Failed to execute command after {maxRetries + 1} attempts",
            lastException ?? new RedisConnectionException("Unknown connection failure"));
    }

    private async ValueTask<RespValue> ExecuteExclusiveWithReconnectAsync(
        Func<PooledConnection, Task<RespValue>> execute,
        CancellationToken ct)
    {
        ThrowIfDisposed();

        var maxRetries = _settings.AutoReconnect ? _settings.MaxReconnectAttempts : 0;
        Exception? lastException = null;

        for (var attempt = 0; attempt <= maxRetries; attempt++)
        {
            PooledConnection? pooled = null;
            try
            {
                pooled = await GetAsync(ct).ConfigureAwait(false);
                var result = await execute(pooled).ConfigureAwait(false);
                pooled.Dispose();
                return result;
            }
            catch (RedisConnectionException ex)
            {
                lastException = ex;
                pooled?.Invalidate();
                DiagnosticsGuard.OnReconnect(_diagnostics, $"{_settings.Host}:{_settings.Port}", attempt + 1);

                if (attempt >= maxRetries)
                    break;

                await ReconnectBackoff.WaitAsync(attempt + 1, ct).ConfigureAwait(false);
            }
            catch
            {
                pooled?.Dispose();
                throw;
            }
        }

        throw new RedisConnectionException(
            $"Failed to execute command after {maxRetries + 1} attempts",
            lastException ?? new RedisConnectionException("Unknown connection failure"));
    }

    private MultiplexedConnection NextMultiplex()
    {
        var multiplex = _multiplex ?? throw new InvalidOperationException("Multiplexing is not enabled");
        if (multiplex.Length == 1)
            return multiplex[0];

        var index = Interlocked.Increment(ref _multiplexRoundRobin);
        if (index < 0)
            index = 0;
        return multiplex[index % multiplex.Length];
    }

    private PooledConnection Borrow(RedisConnection connection)
    {
        Interlocked.Increment(ref _activeBorrows);
        return new PooledConnection(this, connection);
    }

    internal void Return(RedisConnection connection)
    {
        Interlocked.Decrement(ref _activeBorrows);

        if (_disposed || !connection.IsConnected)
        {
            Discard(connection);
            return;
        }

        if (!_pool.Writer.TryWrite(connection))
            Discard(connection);
    }

    internal void Invalidate(RedisConnection connection)
    {
        Interlocked.Decrement(ref _activeBorrows);
        Discard(connection);
    }

    /// <summary>
    /// Pre-populates exclusive min connections and connects multiplex sockets.
    /// </summary>
    public async Task WarmupAsync(CancellationToken ct = default)
    {
        ThrowIfDisposed();

        var tasks = new List<Task>(_settings.MinPoolSize + (_multiplex?.Length ?? 0));
        for (var i = 0; i < _settings.MinPoolSize; i++)
            tasks.Add(CreateAndPoolConnectionAsync(ct));

        if (_multiplex != null)
        {
            foreach (var mux in _multiplex)
                tasks.Add(mux.EnsureConnectedAsync(ct));
        }

        await Task.WhenAll(tasks).ConfigureAwait(false);
    }

    /// <summary>
    /// Stops new borrows, waits until active leases are returned (or <paramref name="maxWait"/>), then disposes.
    /// </summary>
    public async Task RetireAsync(TimeSpan maxWait, CancellationToken ct = default)
    {
        if (_disposed)
            return;

        _disposed = true;
        StopTrimTimer();
        await DisposeMultiplexAsync().ConfigureAwait(false);

        var deadline = DateTime.UtcNow + maxWait;
        while (Volatile.Read(ref _activeBorrows) > 0 && DateTime.UtcNow < deadline)
        {
            ct.ThrowIfCancellationRequested();
            await Task.Delay(10, ct).ConfigureAwait(false);
        }

        _pool.Writer.Complete();
        while (_pool.Reader.TryRead(out var connection))
            await connection.DisposeAsync().ConfigureAwait(false);
    }

    /// <summary>
    /// Closes idle exclusive connections above <see cref="ConnectionSettings.MinPoolSize"/>.
    /// Intended for the idle-trim timer and tests.
    /// </summary>
    internal void TrimIdleConnections()
    {
        if (_disposed || _settings.IdleConnectionTimeout <= TimeSpan.Zero)
            return;

        if (!Monitor.TryEnter(_trimLock))
            return;

        try
        {
            if (_disposed)
                return;

            var kept = new List<RedisConnection>();
            while (_pool.Reader.TryRead(out var connection))
            {
                if (!connection.IsConnected)
                {
                    Discard(connection);
                    continue;
                }

                if (ShouldTrimIdle(connection))
                {
                    Discard(connection);
                    continue;
                }

                kept.Add(connection);
            }

            foreach (var connection in kept)
            {
                if (_disposed || !_pool.Writer.TryWrite(connection))
                    Discard(connection);
            }
        }
        finally
        {
            Monitor.Exit(_trimLock);
        }
    }

    private bool ShouldTrimIdle(RedisConnection connection)
    {
        if (_settings.IdleConnectionTimeout <= TimeSpan.Zero)
            return false;

        if (Volatile.Read(ref _connectionCount) <= _settings.MinPoolSize)
            return false;

        return DateTime.UtcNow - connection.LastActivity >= _settings.IdleConnectionTimeout;
    }

    private async Task CreateAndPoolConnectionAsync(CancellationToken ct)
    {
        if (!TryReserveSlot())
            return;

        var connection = new RedisConnection(_settings);
        try
        {
            await connection.ConnectAsync(ct).ConfigureAwait(false);

            if (!_pool.Writer.TryWrite(connection))
                Discard(connection);
        }
        catch
        {
            Discard(connection);
            throw;
        }
    }

    private bool TryReserveSlot()
    {
        var count = Interlocked.Increment(ref _connectionCount);
        if (count <= _settings.MaxPoolSize)
            return true;

        Interlocked.Decrement(ref _connectionCount);
        return false;
    }

    private void Discard(RedisConnection connection)
    {
        connection.Dispose();
        Interlocked.Decrement(ref _connectionCount);
    }

    private async Task DisposeMultiplexAsync()
    {
        if (_multiplex == null)
            return;

        foreach (var mux in _multiplex)
            await mux.DisposeAsync().ConfigureAwait(false);
    }

    private void DisposeMultiplex()
    {
        if (_multiplex == null)
            return;

        foreach (var mux in _multiplex)
            mux.Dispose();
    }

    private void StopTrimTimer()
    {
        _trimTimer?.Dispose();
    }

    private void ThrowIfDisposed()
    {
        if (_disposed)
            throw new ObjectDisposedException(nameof(ConnectionPool));
    }

    private void DrainBorrows(TimeSpan wait)
    {
        var deadline = DateTime.UtcNow + wait;
        while (Volatile.Read(ref _activeBorrows) > 0 && DateTime.UtcNow < deadline)
            Thread.Sleep(10);
    }

    /// <inheritdoc />
    public void Dispose()
    {
        if (_disposed) return;
        _disposed = true;
        StopTrimTimer();
        DisposeMultiplex();

        DrainBorrows(TimeSpan.FromSeconds(2));
        _pool.Writer.Complete();
        while (_pool.Reader.TryRead(out var connection))
            connection.Dispose();
    }

    /// <inheritdoc />
    public async ValueTask DisposeAsync()
    {
        if (_disposed) return;
        await RetireAsync(TimeSpan.FromSeconds(2)).ConfigureAwait(false);
    }
}
