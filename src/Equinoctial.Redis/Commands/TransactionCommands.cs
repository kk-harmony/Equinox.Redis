using System;
using System.Threading;
using System.Threading.Tasks;
using Equinoctial.Redis.Cluster;
using Equinoctial.Redis.Connection;
using Equinoctial.Redis.Sentinel;

namespace Equinoctial.Redis.Commands;

/// <summary>
/// Factory for connection-affine Redis transactions.
/// </summary>
public sealed class TransactionCommands
{
    private readonly ConnectionPool? _pool;
    private readonly ClusterConnectionManager? _cluster;
    private readonly SentinelConnectionManager? _sentinel;

    internal TransactionCommands(ConnectionPool pool)
    {
        _pool = pool ?? throw new ArgumentNullException(nameof(pool));
    }

    internal TransactionCommands(ClusterConnectionManager cluster)
    {
        _cluster = cluster ?? throw new ArgumentNullException(nameof(cluster));
    }

    internal TransactionCommands(SentinelConnectionManager sentinel)
    {
        _sentinel = sentinel ?? throw new ArgumentNullException(nameof(sentinel));
    }

    /// <summary>
    /// Begins a transaction on a dedicated pooled connection (standalone / sentinel).
    /// For cluster mode, use <see cref="BeginAsync(string, CancellationToken)"/> with a routing key.
    /// </summary>
    public async Task<RedisTransaction> BeginAsync(CancellationToken ct = default)
    {
        if (_pool != null)
            return await RedisTransaction.BeginAsync(_pool, ct).ConfigureAwait(false);

        if (_sentinel != null)
        {
            if (!_sentinel.IsConnected)
                await _sentinel.ConnectAsync(ct).ConfigureAwait(false);
            return await RedisTransaction.BeginAsync(_sentinel.MasterPool, ct).ConfigureAwait(false);
        }

        throw new InvalidOperationException(
            "Cluster transactions require a routing key. Call BeginAsync(routingKey).");
    }

    /// <summary>
    /// Begins a transaction on the cluster node that owns <paramref name="routingKey"/>.
    /// All queued keys must hash to the same slot (use hash tags).
    /// </summary>
    public async Task<RedisTransaction> BeginAsync(string routingKey, CancellationToken ct = default)
    {
        if (string.IsNullOrEmpty(routingKey))
            throw new ArgumentException("Routing key is required", nameof(routingKey));

        if (_cluster != null)
        {
            var (pool, pooled) = await _cluster.BorrowForKeyAsync(routingKey, ct).ConfigureAwait(false);
            return RedisTransaction.BeginFromConnection(pool, pooled.Connection);
        }

        return await BeginAsync(ct).ConfigureAwait(false);
    }
}
