using System;
using System.Threading.Tasks;
using Equinoctial.Redis.Connection;
using Xunit;

namespace Equinoctial.Redis.Tests;

public sealed class CommandTimeoutTests
{
    [Fact]
    public void Policy_Blpop_ExtendsTimeout()
    {
        var r = CommandTimeoutPolicy.Resolve(
            new[] { "BLPOP", "k", "2" },
            TimeSpan.FromMilliseconds(300));

        Assert.True(r.ApplyTimeout);
        Assert.True(r.Timeout >= TimeSpan.FromSeconds(2));
    }

    [Fact]
    public void Policy_BlpopForever_DisablesTimeout()
    {
        var r = CommandTimeoutPolicy.Resolve(
            new[] { "BLPOP", "k", "0" },
            TimeSpan.FromMilliseconds(300));

        Assert.False(r.ApplyTimeout);
    }

    [Fact]
    public void Policy_Get_UsesCommandTimeout()
    {
        var r = CommandTimeoutPolicy.Resolve(
            new[] { "GET", "k" },
            TimeSpan.FromSeconds(5));

        Assert.True(r.ApplyTimeout);
        Assert.Equal(TimeSpan.FromSeconds(5), r.Timeout);
    }

    [Fact]
    public async Task BlpopForever_CancelledByCallerToken()
    {
        try
        {
            var settings = new ConnectionSettings
            {
                Host = "127.0.0.1",
                Port = TestRedis.Port,
                CommandTimeout = TimeSpan.FromMilliseconds(200),
                ConnectTimeout = TimeSpan.FromSeconds(2)
            };

            await using var client = await RedisClient.ConnectAsync(settings);
            var key = $"timeout:forever:{Guid.NewGuid()}";
            using var cts = new System.Threading.CancellationTokenSource(TimeSpan.FromMilliseconds(400));

            await Assert.ThrowsAnyAsync<OperationCanceledException>(async () =>
            {
                await client.ExecuteAsync(new[] { "BLPOP", key, "0" }, cts.Token);
            });
        }
        catch (RedisConnectionException)
        {
            throw new SkipException("Redis server not available");
        }
    }
}

public sealed class ClusterSlotMapImmutabilityTests
{
    [Fact]
    public void WithUpdatedSlot_DoesNotMutateOriginal()
    {
        var map = new Equinoctial.Redis.Cluster.ClusterSlotMap();
        var nodeA = new Equinoctial.Redis.Cluster.ClusterNode("a", "127.0.0.1", 7000, true);
        var nodeB = new Equinoctial.Redis.Cluster.ClusterNode("b", "127.0.0.1", 7001, true);
        map.AddNode(nodeA, 0, 100);

        var updated = map.WithUpdatedSlot(50, nodeB);

        Assert.Equal(nodeA.Endpoint, map.GetNodeForSlot(50)!.Endpoint);
        Assert.Equal(nodeB.Endpoint, updated.GetNodeForSlot(50)!.Endpoint);
    }
}
