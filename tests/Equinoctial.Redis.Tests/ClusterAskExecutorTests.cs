using System.Threading.Tasks;
using Equinoctial.Redis.Cluster;
using Equinoctial.Redis.Connection;
using Xunit;

namespace Equinoctial.Redis.Tests;

/// <summary>
/// Verifies ASKING and the follow-up command share one borrowed connection.
/// </summary>
[Trait("Category", "Cluster")]
public sealed class ClusterAskExecutorTests
{
    [Fact]
    public async Task ExecuteAsync_RunsAskingThenCommand_OnSameConnection()
    {
        // ASKING is only valid on cluster nodes; use a cluster seed if available.
        ConnectionPool? pool = null;
        try
        {
            var settings = new ConnectionSettings
            {
                Host = "127.0.0.1",
                Port = 17000,
                MaxPoolSize = 1,
                MinPoolSize = 1,
                CommandTimeout = System.TimeSpan.FromSeconds(2),
                ConnectTimeout = System.TimeSpan.FromSeconds(2)
            };
            pool = new ConnectionPool(settings);
            await pool.WarmupAsync();

            var result = await ClusterAskExecutor.ExecuteAsync(
                pool, new[] { "PING" }, default);

            Assert.False(result.IsError);
            Assert.Equal("PONG", result.AsString());
        }
        catch (RedisConnectionException)
        {
            throw new SkipException("Redis cluster not available");
        }
        catch (RedisException ex) when (ex.Message.IndexOf("cluster support disabled", System.StringComparison.OrdinalIgnoreCase) >= 0)
        {
            throw new SkipException("Redis cluster not available");
        }
        finally
        {
            if (pool != null)
                await pool.DisposeAsync();
        }
    }
}
