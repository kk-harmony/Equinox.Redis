using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Equinoctial.Redis.Cluster;
using Equinoctial.Redis.Connection;
using Equinoctial.Redis.Protocol;
using Equinoctial.Redis.Sentinel;

namespace Equinoctial.Redis.Commands;

/// <summary>
/// Queues Redis commands and executes them as a true pipeline on one connection.
/// </summary>
public sealed class RedisPipeline
{
    private readonly ConnectionPool? _pool;
    private readonly ClusterConnectionManager? _cluster;
    private readonly SentinelConnectionManager? _sentinel;
    private readonly List<string[]> _commands = new();
    private bool _executed;

    internal RedisPipeline(ConnectionPool pool)
    {
        _pool = pool ?? throw new ArgumentNullException(nameof(pool));
    }

    internal RedisPipeline(ClusterConnectionManager cluster)
    {
        _cluster = cluster ?? throw new ArgumentNullException(nameof(cluster));
    }

    internal RedisPipeline(SentinelConnectionManager sentinel)
    {
        _sentinel = sentinel ?? throw new ArgumentNullException(nameof(sentinel));
    }

    /// <summary>Gets the number of queued commands.</summary>
    public int Count => _commands.Count;

    /// <summary>
    /// Queues a command for pipelined execution.
    /// </summary>
    public RedisPipeline Queue(params string[] command)
    {
        if (_executed)
            throw new InvalidOperationException("Pipeline has already been executed");

        if (command == null || command.Length == 0)
            throw new ArgumentException("Command must have at least one argument", nameof(command));

        _commands.Add(command);
        return this;
    }

    /// <summary>
    /// Writes all queued commands then reads all responses on a single connection.
    /// Cluster mode requires all commands to target the same hash slot.
    /// </summary>
    public async Task<RespValue[]> ExecuteAsync(CancellationToken ct = default)
    {
        if (_executed)
            throw new InvalidOperationException("Pipeline has already been executed");

        _executed = true;

        if (_commands.Count == 0)
            return Array.Empty<RespValue>();

        if (_pool != null)
            return await _pool.ExecutePipelineAsync(_commands, ct).ConfigureAwait(false);

        if (_cluster != null)
            return await _cluster.ExecutePipelineAsync(_commands, ct).ConfigureAwait(false);

        if (_sentinel != null)
            return await _sentinel.ExecutePipelineAsync(_commands, ct).ConfigureAwait(false);

        throw new InvalidOperationException("No pipeline backend configured");
    }
}
