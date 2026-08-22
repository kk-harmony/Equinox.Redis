using System.Threading.Tasks;
using Equinoctial.Redis.Cluster;
using Equinoctial.Redis.Connection;
using Xunit;

namespace Equinoctial.Redis.Tests;

public sealed class ClusterNodePoolsSettingsTests
{
    [Fact]
    public async Task GetPoolAsync_AppliesClusterMaxPoolSize()
    {
        var settings = new ConnectionSettings
        {
            Host = "127.0.0.1",
            Port = TestRedis.Port,
            Mode = RedisConnectionMode.Cluster,
            MaxPoolSize = 10,
            ClusterMaxPoolSize = 3,
            MinPoolSize = 1,
            ConnectTimeout = System.TimeSpan.FromSeconds(2),
            CommandTimeout = System.TimeSpan.FromSeconds(5),
            PreferredProtocol = RespProtocol.Resp2
        };

        await using var pools = new ClusterNodePools(settings);
        // Use standalone Redis as the node endpoint so the pool can warm up.
        var node = new ClusterNode("n1", "127.0.0.1", TestRedis.Port, isMaster: true);

        try
        {
            var pool = await pools.GetPoolAsync(node, default);
            Assert.Equal(3, pool.Settings.MaxPoolSize);
        }
        catch (RedisConnectionException)
        {
            throw new SkipException("Redis server not available");
        }
    }
}
