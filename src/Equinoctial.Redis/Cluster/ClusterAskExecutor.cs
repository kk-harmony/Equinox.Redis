using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Equinoctial.Redis.Connection;
using Equinoctial.Redis.Protocol;

namespace Equinoctial.Redis.Cluster;

/// <summary>
/// Runs ASKING + command on the same borrowed pooled connection.
/// </summary>
internal static class ClusterAskExecutor
{
    public static async Task<RespValue> ExecuteAsync(
        ConnectionPool pool,
        string[] command,
        CancellationToken ct)
    {
        PooledConnection? pooled = null;
        try
        {
            pooled = await pool.GetAsync(ct).ConfigureAwait(false);
            var asking = await pooled.ExecuteAsync(new[] { "ASKING" }, ct).ConfigureAwait(false);
            asking.ThrowIfError();
            var result = await pooled.ExecuteAsync(command, ct).ConfigureAwait(false);
            pooled.Dispose();
            pooled = null;
            return result;
        }
        catch (RedisConnectionException)
        {
            pooled?.Invalidate();
            throw;
        }
        catch
        {
            pooled?.Dispose();
            throw;
        }
    }

    public static async Task<RespValue> ExecuteAsync(
        ConnectionPool pool,
        string command,
        byte[][] args,
        CancellationToken ct)
    {
        PooledConnection? pooled = null;
        try
        {
            pooled = await pool.GetAsync(ct).ConfigureAwait(false);
            var asking = await pooled.ExecuteAsync(new[] { "ASKING" }, ct).ConfigureAwait(false);
            asking.ThrowIfError();
            var result = await pooled.ExecuteAsync(command, args, ct).ConfigureAwait(false);
            pooled.Dispose();
            pooled = null;
            return result;
        }
        catch (RedisConnectionException)
        {
            pooled?.Invalidate();
            throw;
        }
        catch
        {
            pooled?.Dispose();
            throw;
        }
    }

    public static async Task<RespValue[]> ExecutePipelineAsync(
        ConnectionPool pool,
        IReadOnlyList<string[]> commands,
        CancellationToken ct)
    {
        PooledConnection? pooled = null;
        try
        {
            pooled = await pool.GetAsync(ct).ConfigureAwait(false);
            var asking = await pooled.ExecuteAsync(new[] { "ASKING" }, ct).ConfigureAwait(false);
            asking.ThrowIfError();
            var results = await pooled.ExecutePipelineAsync(commands, ct).ConfigureAwait(false);
            pooled.Dispose();
            pooled = null;
            return results;
        }
        catch (RedisConnectionException)
        {
            pooled?.Invalidate();
            throw;
        }
        catch
        {
            pooled?.Dispose();
            throw;
        }
    }
}
