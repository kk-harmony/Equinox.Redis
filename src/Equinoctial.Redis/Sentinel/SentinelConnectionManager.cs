using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Equinoctial.Redis.Commands;
using Equinoctial.Redis.Connection;
using Equinoctial.Redis.Diagnostics;
using Equinoctial.Redis.Protocol;

namespace Equinoctial.Redis.Sentinel;

/// <summary>
/// Manages a pooled connection to the Redis master discovered via Sentinel,
/// with automatic reconnect on failover (+switch-master).
/// </summary>
public sealed class SentinelConnectionManager : ICommandExecutor, IAsyncDisposable, IDisposable
{
    private readonly ConnectionSettings _settings;
    private readonly IRedisDiagnostics _diagnostics;
    private readonly string _masterName;
    private readonly List<(string Host, int Port)> _sentinels;
    private readonly SemaphoreSlim _reconnectLock = new(1, 1);
    private ConnectionPool? _masterPool;
    private (string Host, int Port)? _currentMaster;
    private SentinelFailoverMonitor? _failoverMonitor;
    private Task? _resetTask;
    private readonly object _resetGate = new();
    private volatile bool _disposed;

    /// <summary>Gets the current master endpoint if known.</summary>
    public (string Host, int Port)? CurrentMaster => _currentMaster;

    /// <summary>Gets whether a master pool is available.</summary>
    public bool IsConnected => _masterPool != null;

    /// <summary>Gets the master connection pool (after connect).</summary>
    public ConnectionPool MasterPool =>
        _masterPool ?? throw new InvalidOperationException("Not connected to sentinel master");

    /// <summary>Creates a new Sentinel connection manager.</summary>
    public SentinelConnectionManager(ConnectionSettings settings)
    {
        _settings = settings ?? throw new ArgumentNullException(nameof(settings));
        _diagnostics = settings.Diagnostics ?? NullRedisDiagnostics.Instance;

        if (settings.Mode != RedisConnectionMode.Sentinel)
            throw new ArgumentException("Settings must be in Sentinel mode", nameof(settings));

        if (string.IsNullOrEmpty(settings.SentinelMasterName))
            throw new ArgumentException("SentinelMasterName must be specified", nameof(settings));

        _masterName = settings.SentinelMasterName!;
        _sentinels = new List<(string Host, int Port)>(settings.Endpoints);
        if (_sentinels.Count == 0)
            _sentinels.Add((settings.Host, settings.Port));
    }

    /// <summary>Discovers the master, creates a pool, and starts failover monitoring.</summary>
    public async Task ConnectAsync(CancellationToken ct = default)
    {
        ThrowIfDisposed();
        await EnsureMasterPoolAsync(ct).ConfigureAwait(false);
        StartFailoverMonitor();
    }

    /// <inheritdoc />
    public ValueTask<RespValue> ExecuteAsync(string[] command, CancellationToken ct = default)
        => ExecuteWithFailoverAsync(pool => pool.ExecuteAsync(command, ct), ct);

    /// <inheritdoc />
    public ValueTask<RespValue> ExecuteAsync(string command, byte[][] args, CancellationToken ct = default)
        => ExecuteWithFailoverAsync(pool => pool.ExecuteAsync(command, args, ct), ct);

    /// <summary>Executes a pipeline against the current master pool.</summary>
    public Task<RespValue[]> ExecutePipelineAsync(
        IReadOnlyList<string[]> commands,
        CancellationToken ct = default)
        => ExecuteWithFailoverAsync(
                async pool => await pool.ExecutePipelineAsync(commands, ct).ConfigureAwait(false),
                ct)
            .AsTask();

    /// <summary>Gets replica addresses from sentinels.</summary>
    public Task<List<(string Host, int Port)>> GetReplicaAddressesAsync(CancellationToken ct = default)
        => SentinelDiscovery.GetReplicaAddressesAsync(_sentinels, _masterName, ConnectToSentinelAsync, ct);

    /// <summary>Gets the current master address from sentinels.</summary>
    public Task<(string Host, int Port)> GetMasterAddressAsync(CancellationToken ct = default)
        => SentinelDiscovery.GetMasterAddressAsync(_sentinels, _masterName, ConnectToSentinelAsync, ct);

    private async ValueTask<T> ExecuteWithFailoverAsync<T>(Func<ConnectionPool, ValueTask<T>> execute, CancellationToken ct)
    {
        ThrowIfDisposed();
        Exception? lastException = null;

        for (var attempt = 0; attempt < 3; attempt++)
        {
            try
            {
                await EnsureMasterPoolAsync(ct).ConfigureAwait(false);
                return await execute(_masterPool!).ConfigureAwait(false);
            }
            catch (RedisConnectionException ex)
            {
                lastException = ex;
                await ResetMasterAsync().ConfigureAwait(false);
            }
            catch (RedisException ex) when (IsReadonlyError(ex))
            {
                lastException = ex;
                await ResetMasterAsync().ConfigureAwait(false);
            }
        }

        throw new RedisConnectionException(
            "Failed to execute command after failover attempts",
            lastException ?? new RedisConnectionException("Unknown failover failure"));
    }

    private static bool IsReadonlyError(RedisException ex)
        => ex.Message.IndexOf("READONLY", StringComparison.OrdinalIgnoreCase) >= 0;

    private async Task EnsureMasterPoolAsync(CancellationToken ct)
    {
        if (_masterPool != null)
            return;

        await _reconnectLock.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            if (_masterPool != null)
                return;

            var (host, port) = await GetMasterAddressAsync(ct).ConfigureAwait(false);
            (host, port) = TranslateAddress(host, port);
            _currentMaster = (host, port);

            var poolSettings = SentinelEndpointSettings.Create(_settings, host, port);
            var pool = new ConnectionPool(poolSettings);
            await pool.WarmupAsync(ct).ConfigureAwait(false);
            await VerifyMasterRoleAsync(pool, ct).ConfigureAwait(false);
            _masterPool = pool;
        }
        finally
        {
            _reconnectLock.Release();
        }
    }

    private async Task VerifyMasterRoleAsync(ConnectionPool pool, CancellationToken ct)
    {
        var roleResult = await pool.ExecuteAsync(new[] { "ROLE" }, ct).ConfigureAwait(false);
        roleResult.ThrowIfError();
        var roleArray = roleResult.AsArray();
        if (roleResult.Type != RespType.Array || roleArray == null || roleArray.Length == 0)
            return;

        var role = roleArray[0].AsString();
        if (string.Equals(role, "master", StringComparison.OrdinalIgnoreCase))
            return;

        await pool.DisposeAsync().ConfigureAwait(false);
        throw new RedisException($"Expected master but got {role}");
    }

    private void StartFailoverMonitor()
    {
        if (_failoverMonitor != null)
            return;

        _failoverMonitor = new SentinelFailoverMonitor(
            _settings,
            _masterName,
            _sentinels.ToArray(),
            QueueResetMaster);
        _failoverMonitor.Start();
    }

    private void QueueResetMaster()
    {
        lock (_resetGate)
        {
            if (_resetTask is { IsCompleted: false })
                return;

            _resetTask = ResetMasterAsync();
        }
    }

    private async Task ResetMasterAsync()
    {
        await _reconnectLock.WaitAsync().ConfigureAwait(false);
        try
        {
            var old = _masterPool;
            _masterPool = null;
            var previous = _currentMaster;
            _currentMaster = null;

            DiagnosticsGuard.OnFailover(
                _diagnostics,
                _masterName,
                previous.HasValue ? $"{previous.Value.Host}:{previous.Value.Port}" : null);

            if (old != null)
                await old.RetireAsync(TimeSpan.FromSeconds(30)).ConfigureAwait(false);
        }
        finally
        {
            _reconnectLock.Release();
        }
    }

    private (string Host, int Port) TranslateAddress(string host, int port)
    {
        if (!_settings.AddressMap.TryGetValue($"{host}:{port}", out var translated))
            return (host, port);

        var colonIndex = translated.LastIndexOf(':');
        if (colonIndex <= 0)
            return (host, port);

        return (translated.Substring(0, colonIndex), int.Parse(translated.Substring(colonIndex + 1)));
    }

    private Task<RedisConnection> ConnectToSentinelAsync(string host, int port, CancellationToken ct)
        => ConnectSentinelAsync(host, port, ct);

    private async Task<RedisConnection> ConnectSentinelAsync(string host, int port, CancellationToken ct)
    {
        var settings = SentinelEndpointSettings.Create(_settings, host, port);
        settings.ConnectTimeout = TimeSpan.FromSeconds(2);
        settings.CommandTimeout = TimeSpan.FromSeconds(2);

        var conn = new RedisConnection(settings);
        await conn.ConnectAsync(ct).ConfigureAwait(false);
        return conn;
    }

    private void ThrowIfDisposed()
    {
        if (_disposed)
            throw new ObjectDisposedException(nameof(SentinelConnectionManager));
    }

    /// <inheritdoc />
    public void Dispose()
    {
        if (_disposed) return;
        _disposed = true;

        _failoverMonitor?.DisposeAsync().AsTask().GetAwaiter().GetResult();
        _masterPool?.Dispose();
        _reconnectLock.Dispose();
    }

    /// <inheritdoc />
    public async ValueTask DisposeAsync()
    {
        if (_disposed) return;
        _disposed = true;

        if (_failoverMonitor != null)
            await _failoverMonitor.DisposeAsync().ConfigureAwait(false);

        if (_masterPool != null)
            await _masterPool.DisposeAsync().ConfigureAwait(false);

        _reconnectLock.Dispose();
    }
}
