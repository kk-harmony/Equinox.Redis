using System;
using System.Threading.Tasks;
using Equinoctial.Redis.Connection;
using Xunit;

namespace Equinoctial.Redis.Tests;

public sealed class RedisClientModeTests
{
    [Fact]
    public void Constructor_Standalone_UsesStandaloneMode()
    {
        using var client = new RedisClient(TestRedis.HostPort);
        Assert.Equal(RedisConnectionMode.Standalone, client.Mode);
    }

    [Fact]
    public void Constructor_ClusterUrl_UsesClusterMode()
    {
        using var client = new RedisClient("cluster://127.0.0.1:17000,127.0.0.1:17001");
        Assert.Equal(RedisConnectionMode.Cluster, client.Mode);
    }

    [Fact]
    public void Constructor_SentinelUrl_UsesSentinelMode()
    {
        using var client = new RedisClient("sentinel://127.0.0.1:26379/mymaster");
        Assert.Equal(RedisConnectionMode.Sentinel, client.Mode);
    }

    [Fact]
    public async Task Cluster_BeginTransaction_WithoutKey_Throws()
    {
        using var client = new RedisClient("cluster://127.0.0.1:17000");
        await Assert.ThrowsAsync<InvalidOperationException>(() => client.BeginTransactionAsync());
    }
}
