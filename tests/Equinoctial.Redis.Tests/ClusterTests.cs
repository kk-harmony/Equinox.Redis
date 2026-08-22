using System;
using System.Threading.Tasks;
using Equinoctial.Redis.Cluster;
using Equinoctial.Redis.Connection;
using Xunit;
using Xunit.Abstractions;

namespace Equinoctial.Redis.Tests;

public sealed class ClusterTests : IAsyncLifetime
{
    private readonly ITestOutputHelper _output;
    private ClusterConnectionManager? _cluster;
    private bool _clusterAvailable;

    public ClusterTests(ITestOutputHelper output)
    {
        _output = output;
    }

    public async Task InitializeAsync()
    {
        try
        {
            var settings = ConnectionSettings.Parse("cluster://127.0.0.1:17000,127.0.0.1:17001,127.0.0.1:17002");
            
            for (int i = 0; i < 6; i++)
            {
                var port = 17000 + i;
                settings.AddressMap[$"172.30.0.1{i + 1}:{port}"] = $"127.0.0.1:{port}";
            }
            
            _cluster = new ClusterConnectionManager(settings);
            await _cluster.ConnectAsync();
            _clusterAvailable = _cluster.SlotMap.IsComplete;
        }
        catch (Exception ex)
        {
            _output.WriteLine($"Cluster not available: {ex.Message}");
            _clusterAvailable = false;
        }
    }

    public async Task DisposeAsync()
    {
        if (_cluster != null)
            await _cluster.DisposeAsync();
    }

    private void SkipIfNoCluster()
    {
        if (!_clusterAvailable)
            throw new SkipException("Redis cluster not available");
    }

    [Fact]
    public void Crc16_ComputesCorrectSlot()
    {
        Assert.Equal(12182, Crc16.GetSlot("foo"));
        Assert.Equal(5061, Crc16.GetSlot("bar"));
        Assert.Equal(Crc16.GetSlot("user"), Crc16.GetSlot("{user}:123"));
        Assert.Equal(Crc16.GetSlot("user"), Crc16.GetSlot("{user}:456"));
    }

    [Fact]
    public void Crc16_HashTagExtraction_Works()
    {
        Assert.Equal("user", Crc16.ExtractHashTag("{user}:123"));
        Assert.Equal("user", Crc16.ExtractHashTag("{user}"));
        Assert.Equal("test", Crc16.ExtractHashTag("prefix:{test}:suffix"));
        Assert.Equal("nobraces", Crc16.ExtractHashTag("nobraces"));
        Assert.Equal("{}", Crc16.ExtractHashTag("{}"));
    }

    [Fact]
    public void ConnectionSettings_ParseClusterUrl()
    {
        var settings = ConnectionSettings.Parse("cluster://127.0.0.1:7000,127.0.0.1:7001,127.0.0.1:7002");

        Assert.Equal(RedisConnectionMode.Cluster, settings.Mode);
        Assert.Equal(3, settings.Endpoints.Count);
        Assert.Equal(("127.0.0.1", 7000), settings.Endpoints[0]);
        Assert.Equal(("127.0.0.1", 7001), settings.Endpoints[1]);
        Assert.Equal(("127.0.0.1", 7002), settings.Endpoints[2]);
    }

    [Fact]
    public void ConnectionSettings_ParseSentinelUrl()
    {
        var settings = ConnectionSettings.Parse("sentinel://s1:26379,s2:26379/mymaster");

        Assert.Equal(RedisConnectionMode.Sentinel, settings.Mode);
        Assert.Equal("mymaster", settings.SentinelMasterName);
        Assert.Equal(2, settings.Endpoints.Count);
        Assert.Equal(("s1", 26379), settings.Endpoints[0]);
        Assert.Equal(("s2", 26379), settings.Endpoints[1]);
    }

    [Fact]
    public void ConnectionSettings_ParseIPv6()
    {
        var settings = ConnectionSettings.Parse("[::1]:6379");

        Assert.Equal("::1", settings.Host);
        Assert.Equal(6379, settings.Port);
    }

    [Fact]
    [Trait("Category", "Cluster")]
    public async Task Cluster_SetAndGet_WorksAcrossNodes()
    {
        SkipIfNoCluster();

        var key1 = $"test:cluster:{Guid.NewGuid()}";
        var key2 = $"test:cluster:{Guid.NewGuid()}";

        await _cluster!.ExecuteAsync(new[] { "SET", key1, "value1" });
        await _cluster.ExecuteAsync(new[] { "SET", key2, "value2" });

        var result1 = await _cluster.ExecuteAsync(new[] { "GET", key1 });
        var result2 = await _cluster.ExecuteAsync(new[] { "GET", key2 });

        Assert.Equal("value1", result1.AsString());
        Assert.Equal("value2", result2.AsString());

        await _cluster.ExecuteAsync(new[] { "DEL", key1 });
        await _cluster.ExecuteAsync(new[] { "DEL", key2 });
    }

    [Fact]
    [Trait("Category", "Cluster")]
    public async Task Cluster_SlotMap_ContainsAllNodes()
    {
        SkipIfNoCluster();

        Assert.True(_cluster!.SlotMap.IsComplete);
        Assert.True(_cluster.SlotMap.Masters.Count >= 3);
    }

    [Fact]
    [Trait("Category", "Cluster")]
    public async Task Cluster_HashTag_RoutesToSameNode()
    {
        SkipIfNoCluster();

        var baseKey = Guid.NewGuid().ToString();
        var key1 = $"{{{baseKey}}}:field1";
        var key2 = $"{{{baseKey}}}:field2";

        var node1 = _cluster!.SlotMap.GetNodeForKey(key1);
        var node2 = _cluster.SlotMap.GetNodeForKey(key2);

        Assert.NotNull(node1);
        Assert.NotNull(node2);
        Assert.Equal(node1.Endpoint, node2.Endpoint);

        await _cluster.ExecuteAsync(new[] { "SET", key1, "v1" });
        await _cluster.ExecuteAsync(new[] { "SET", key2, "v2" });
        await _cluster.ExecuteAsync(new[] { "DEL", key1 });
        await _cluster.ExecuteAsync(new[] { "DEL", key2 });
    }

    [Fact]
    [Trait("Category", "Cluster")]
    public async Task Cluster_IncrementOnSameKey_Works()
    {
        SkipIfNoCluster();

        var key = $"test:counter:{Guid.NewGuid()}";

        await _cluster!.ExecuteAsync(new[] { "SET", key, "0" });
        
        for (int i = 0; i < 10; i++)
        {
            await _cluster.ExecuteAsync(new[] { "INCR", key });
        }

        var result = await _cluster.ExecuteAsync(new[] { "GET", key });
        Assert.Equal("10", result.AsString());

        await _cluster.ExecuteAsync(new[] { "DEL", key });
    }

    [Fact]
    [Trait("Category", "Cluster")]
    public async Task Cluster_RedisClient_Strings_Work()
    {
        SkipIfNoCluster();

        var settings = ConnectionSettings.Parse("cluster://127.0.0.1:17000,127.0.0.1:17001,127.0.0.1:17002");
        for (int i = 0; i < 6; i++)
        {
            var port = 17000 + i;
            settings.AddressMap[$"172.30.0.1{i + 1}:{port}"] = $"127.0.0.1:{port}";
        }

        await using var client = await RedisClient.ConnectAsync(settings);
        var tag = Guid.NewGuid().ToString("N");
        var key = $"{{{tag}}}:client";

        await client.Strings.SetAsync(key, "ok");
        Assert.Equal("ok", await client.Strings.GetAsync(key));

        var pipe = await client.CreatePipeline()
            .Queue("SET", $"{{{tag}}}:a", "1")
            .Queue("GET", $"{{{tag}}}:a")
            .ExecuteAsync();
        Assert.Equal("1", pipe[1].AsString());

        await using var tx = await client.BeginTransactionAsync($"{{{tag}}}:tx");
        tx.Queue("SET", $"{{{tag}}}:tx", "9");
        await tx.ExecAsync();
        Assert.Equal("9", await client.Strings.GetAsync($"{{{tag}}}:tx"));

        await client.Keys.DelAsync(key, $"{{{tag}}}:a", $"{{{tag}}}:tx");
    }

    [Fact]
    [Trait("Category", "Cluster")]
    public async Task Cluster_CrossSlot_RejectedClientSide()
    {
        SkipIfNoCluster();

        await Assert.ThrowsAsync<RedisException>(async () =>
            await _cluster!.ExecuteAsync(new[] { "MGET", "keyA", "keyB" }));
    }
}
