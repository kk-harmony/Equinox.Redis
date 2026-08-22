using System;
using System.Collections.Concurrent;
using System.Threading;
using System.Threading.Tasks;
using Equinoctial.Redis.Connection;

namespace Equinoctial.Redis.Cluster;

/// <summary>
/// Manages per-node connection pools for a Redis cluster.
/// </summary>
internal sealed class ClusterNodePools : IAsyncDisposable, IDisposable
{
    private readonly ConnectionSettings _baseSettings;
    private readonly ConcurrentDictionary<string, ConnectionPool> _pools = new(StringComparer.OrdinalIgnoreCase);
    private volatile bool _disposed;

    public ClusterNodePools(ConnectionSettings baseSettings)
    {
        _baseSettings = baseSettings ?? throw new ArgumentNullException(nameof(baseSettings));
    }

    public async Task<ConnectionPool> GetPoolAsync(ClusterNode node, CancellationToken ct)
    {
        ThrowIfDisposed();

        if (_pools.TryGetValue(node.Endpoint, out var existing))
            return existing;

        var settings = _baseSettings.ForEndpoint(node.Host, node.Port);
        settings.Mode = RedisConnectionMode.Standalone;
        settings.Database = 0;
        settings.MaxPoolSize = Math.Max(1, _baseSettings.ClusterMaxPoolSize);

        var pool = new ConnectionPool(settings);
        if (_pools.TryAdd(node.Endpoint, pool))
        {
            await pool.WarmupAsync(ct).ConfigureAwait(false);
            return pool;
        }

        pool.Dispose();
        return _pools[node.Endpoint];
    }

    public ConnectionPool? TryGetPool(string endpoint)
        => _pools.TryGetValue(endpoint, out var pool) ? pool : null;

    private void ThrowIfDisposed()
    {
        if (_disposed)
            throw new ObjectDisposedException(nameof(ClusterNodePools));
    }

    public void Dispose()
    {
        if (_disposed) return;
        _disposed = true;

        foreach (var pool in _pools.Values)
            pool.Dispose();
        _pools.Clear();
    }

    public async ValueTask DisposeAsync()
    {
        if (_disposed) return;
        _disposed = true;

        foreach (var pool in _pools.Values)
            await pool.DisposeAsync().ConfigureAwait(false);
        _pools.Clear();
    }
}
