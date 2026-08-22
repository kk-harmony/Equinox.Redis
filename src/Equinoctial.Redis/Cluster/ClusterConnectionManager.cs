using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Equinoctial.Redis.Commands;
using Equinoctial.Redis.Connection;
using Equinoctial.Redis.Diagnostics;
using Equinoctial.Redis.Protocol;

namespace Equinoctial.Redis.Cluster;

/// <summary>
/// Routes commands to Redis Cluster nodes with MOVED/ASK handling and per-node pools.
/// </summary>
public sealed class ClusterConnectionManager : ICommandExecutor, IAsyncDisposable, IDisposable
{
    private const int MaxRedirects = 5;

    private readonly ConnectionSettings _settings;
    private readonly ClusterNodePools _pools;
    private readonly IRedisDiagnostics _diagnostics;
    private readonly SemaphoreSlim _refreshLock = new(1, 1);
    private readonly TimeSpan _minRefreshInterval = TimeSpan.FromSeconds(1);
    private DateTime _lastRefresh = DateTime.MinValue;
    private volatile ClusterSlotMap _slotMap = new();
    private volatile bool _disposed;

    /// <summary>Gets the current slot map snapshot.</summary>
    public ClusterSlotMap SlotMap => _slotMap;

    /// <summary>Creates a new cluster connection manager.</summary>
    public ClusterConnectionManager(ConnectionSettings settings)
    {
        _settings = settings ?? throw new ArgumentNullException(nameof(settings));
        if (settings.Mode != RedisConnectionMode.Cluster)
            throw new ArgumentException("Settings must be in Cluster mode", nameof(settings));

        _pools = new ClusterNodePools(settings);
        _diagnostics = settings.Diagnostics ?? NullRedisDiagnostics.Instance;
    }

    /// <summary>Discovers nodes and slot mappings.</summary>
    public Task ConnectAsync(CancellationToken ct = default) => RefreshSlotMapAsync(force: true, ct);

    /// <inheritdoc />
    public async ValueTask<RespValue> ExecuteAsync(string[] command, CancellationToken ct = default)
    {
        ThrowIfDisposed();
        ClusterKeyExtractor.ValidateSameSlot(command);
        var key = ClusterKeyExtractor.ExtractKey(command);

        for (var i = 0; i < MaxRedirects; i++)
        {
            var node = await ResolveNodeAsync(key, ct).ConfigureAwait(false);
            var pool = await _pools.GetPoolAsync(node, ct).ConfigureAwait(false);
            var result = await pool.ExecuteAsync(command, ct).ConfigureAwait(false);

            if (!ClusterRedirection.TryParse(result, out var redirection))
                return result;

            if (redirection.RedirectionType == ClusterRedirection.Type.Moved)
            {
                DiagnosticsGuard.OnRedirect(_diagnostics, "MOVED", redirection.Slot, redirection.Endpoint);
                ApplyMovedHint(redirection);
                await RefreshSlotMapAsync(force: false, ct).ConfigureAwait(false);
                continue;
            }

            DiagnosticsGuard.OnRedirect(_diagnostics, "ASK", redirection.Slot, redirection.Endpoint);
            return await ExecuteAskAsync(redirection, command, ct).ConfigureAwait(false);
        }

        throw new RedisException("Maximum cluster redirections exceeded");
    }

    /// <inheritdoc />
    public async ValueTask<RespValue> ExecuteAsync(string command, byte[][] args, CancellationToken ct = default)
    {
        ThrowIfDisposed();
        var keyBytes = ClusterKeyExtractor.ExtractKeyBytes(command, args);

        for (var i = 0; i < MaxRedirects; i++)
        {
            var node = await ResolveNodeAsync(keyBytes, ct).ConfigureAwait(false);
            var pool = await _pools.GetPoolAsync(node, ct).ConfigureAwait(false);
            var result = await pool.ExecuteAsync(command, args, ct).ConfigureAwait(false);

            if (!ClusterRedirection.TryParse(result, out var redirection))
                return result;

            if (redirection.RedirectionType == ClusterRedirection.Type.Moved)
            {
                DiagnosticsGuard.OnRedirect(_diagnostics, "MOVED", redirection.Slot, redirection.Endpoint);
                ApplyMovedHint(redirection);
                await RefreshSlotMapAsync(force: false, ct).ConfigureAwait(false);
                continue;
            }

            DiagnosticsGuard.OnRedirect(_diagnostics, "ASK", redirection.Slot, redirection.Endpoint);
            var askPool = await GetAskPoolAsync(redirection, ct).ConfigureAwait(false);
            return await ClusterAskExecutor.ExecuteAsync(askPool, command, args, ct).ConfigureAwait(false);
        }

        throw new RedisException("Maximum cluster redirections exceeded");
    }

    /// <summary>
    /// Executes a same-slot pipeline with MOVED/ASK retry.
    /// </summary>
    public async Task<RespValue[]> ExecutePipelineAsync(
        IReadOnlyList<string[]> commands,
        CancellationToken ct = default)
    {
        ThrowIfDisposed();
        if (commands == null)
            throw new ArgumentNullException(nameof(commands));
        if (commands.Count == 0)
            return Array.Empty<RespValue>();

        var allKeys = new List<string>();
        foreach (var command in commands)
        {
            ClusterKeyExtractor.ValidateSameSlot(command);
            allKeys.AddRange(ClusterKeyExtractor.ExtractKeys(command));
        }

        if (!ClusterKeyExtractor.AreSameSlot(allKeys.ToArray()))
            throw new RedisException("CROSSSLOT Pipeline commands must target the same hash slot");

        var key = allKeys.Count > 0 ? allKeys[0] : null;

        for (var i = 0; i < MaxRedirects; i++)
        {
            var node = await ResolveNodeAsync(key, ct).ConfigureAwait(false);
            var pool = await _pools.GetPoolAsync(node, ct).ConfigureAwait(false);
            var results = await pool.ExecutePipelineAsync(commands, ct).ConfigureAwait(false);

            ClusterRedirection.Info? redirect = null;
            foreach (var result in results)
            {
                if (ClusterRedirection.TryParse(result, out var info))
                {
                    redirect = info;
                    break;
                }
            }

            if (redirect == null)
                return results;

            var redirection = redirect.Value;
            if (redirection.RedirectionType == ClusterRedirection.Type.Moved)
            {
                DiagnosticsGuard.OnRedirect(_diagnostics, "MOVED", redirection.Slot, redirection.Endpoint);
                ApplyMovedHint(redirection);
                await RefreshSlotMapAsync(force: false, ct).ConfigureAwait(false);
                continue;
            }

            DiagnosticsGuard.OnRedirect(_diagnostics, "ASK", redirection.Slot, redirection.Endpoint);
            var askPool = await GetAskPoolAsync(redirection, ct).ConfigureAwait(false);
            return await ClusterAskExecutor.ExecutePipelineAsync(askPool, commands, ct).ConfigureAwait(false);
        }

        throw new RedisException("Maximum cluster redirections exceeded");
    }

    /// <summary>
    /// Borrows a pooled connection for the node owning <paramref name="routingKey"/>.
    /// </summary>
    public async Task<(ConnectionPool Pool, PooledConnection Pooled)> BorrowForKeyAsync(
        string routingKey,
        CancellationToken ct = default)
    {
        ThrowIfDisposed();
        var node = await ResolveNodeAsync(routingKey, ct).ConfigureAwait(false);
        var pool = await _pools.GetPoolAsync(node, ct).ConfigureAwait(false);
        var pooled = await pool.GetAsync(ct).ConfigureAwait(false);
        return (pool, pooled);
    }

    /// <summary>Refreshes the cluster slot map.</summary>
    public Task RefreshSlotMapAsync(CancellationToken ct = default)
        => RefreshSlotMapAsync(force: false, ct);

    private async Task RefreshSlotMapAsync(bool force, CancellationToken ct)
    {
        if (!force && DateTime.UtcNow - _lastRefresh < _minRefreshInterval)
            return;

        await _refreshLock.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            if (!force && DateTime.UtcNow - _lastRefresh < _minRefreshInterval)
                return;

            Exception? lastException = null;
            foreach (var (host, port) in GetSeedEndpoints())
            {
                try
                {
                    var tempSettings = _settings.ForEndpoint(host, port);
                    tempSettings.Mode = RedisConnectionMode.Standalone;
                    using var conn = new RedisConnection(tempSettings);
                    await conn.ConnectAsync(ct).ConfigureAwait(false);

                    var slotsResult = await conn.ExecuteAsync(new[] { "CLUSTER", "SLOTS" }, ct)
                        .ConfigureAwait(false);
                    slotsResult.ThrowIfError();

                    var newMap = new ClusterSlotMap();
                    ClusterSlotsParser.Apply(slotsResult, newMap, _settings.AddressMap);
                    _slotMap = newMap;
                    _lastRefresh = DateTime.UtcNow;
                    return;
                }
                catch (Exception ex)
                {
                    lastException = ex;
                    DiagnosticsGuard.OnError(_diagnostics, "cluster.refresh", ex);
                }
            }

            throw new RedisConnectionException(
                "Failed to connect to any cluster node",
                lastException ?? new RedisConnectionException("No seed endpoints available"));
        }
        finally
        {
            _refreshLock.Release();
        }
    }

    private async Task<RespValue> ExecuteAskAsync(
        ClusterRedirection.Info redirection,
        string[] command,
        CancellationToken ct)
    {
        var askPool = await GetAskPoolAsync(redirection, ct).ConfigureAwait(false);
        return await ClusterAskExecutor.ExecuteAsync(askPool, command, ct).ConfigureAwait(false);
    }

    private async Task<ConnectionPool> GetAskPoolAsync(ClusterRedirection.Info redirection, CancellationToken ct)
    {
        var translated = TranslateNode(new ClusterNode("ask", redirection.Host, redirection.Port, true));
        var askNode = _slotMap.GetNodeByEndpoint(translated.Host, translated.Port) ?? translated;
        return await _pools.GetPoolAsync(askNode, ct).ConfigureAwait(false);
    }

    private void ApplyMovedHint(ClusterRedirection.Info redirection)
    {
        var node = TranslateNode(new ClusterNode("", redirection.Host, redirection.Port, true));
        if (redirection.Slot >= 0 && redirection.Slot < 16384)
            _slotMap = _slotMap.WithUpdatedSlot(redirection.Slot, node);
    }

    private ClusterNode TranslateNode(ClusterNode node)
    {
        if (!_settings.AddressMap.TryGetValue(node.Endpoint, out var translated))
            return node;

        var colonIndex = translated.LastIndexOf(':');
        if (colonIndex <= 0)
            return node;

        return new ClusterNode(
            node.NodeId,
            translated.Substring(0, colonIndex),
            int.Parse(translated.Substring(colonIndex + 1)),
            node.IsMaster);
    }

    private async Task<ClusterNode> ResolveNodeAsync(string? key, CancellationToken ct)
    {
        ClusterNode? node = key != null ? _slotMap.GetNodeForKey(key) : FirstMaster();
        if (node != null)
            return node;

        await RefreshSlotMapAsync(force: true, ct).ConfigureAwait(false);
        node = key != null ? _slotMap.GetNodeForKey(key) : FirstMaster();
        return node ?? throw new RedisException("No available cluster nodes");
    }

    private async Task<ClusterNode> ResolveNodeAsync(byte[]? key, CancellationToken ct)
    {
        ClusterNode? node = key != null ? _slotMap.GetNodeForKey(key) : FirstMaster();
        if (node != null)
            return node;

        await RefreshSlotMapAsync(force: true, ct).ConfigureAwait(false);
        node = key != null ? _slotMap.GetNodeForKey(key) : FirstMaster();
        return node ?? throw new RedisException("No available cluster nodes");
    }

    private ClusterNode? FirstMaster()
        => _slotMap.Masters.Count > 0 ? _slotMap.Masters[0] : null;

    private IEnumerable<(string Host, int Port)> GetSeedEndpoints()
    {
        if (_settings.Endpoints.Count > 0)
        {
            foreach (var ep in _settings.Endpoints)
                yield return ep;
        }
        else
        {
            yield return (_settings.Host, _settings.Port);
        }

        foreach (var node in _slotMap.Masters)
            yield return (node.Host, node.Port);
    }

    private void ThrowIfDisposed()
    {
        if (_disposed)
            throw new ObjectDisposedException(nameof(ClusterConnectionManager));
    }

    /// <inheritdoc />
    public void Dispose()
    {
        if (_disposed) return;
        _disposed = true;
        _pools.Dispose();
        _refreshLock.Dispose();
    }

    /// <inheritdoc />
    public async ValueTask DisposeAsync()
    {
        if (_disposed) return;
        _disposed = true;
        await _pools.DisposeAsync().ConfigureAwait(false);
        _refreshLock.Dispose();
    }
}
