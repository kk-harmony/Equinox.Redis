using System;
using System.Threading.Tasks;
using Xunit;

namespace Equinoctial.Redis.Tests;

public sealed class HyperLogLogTests : IAsyncLifetime
{
    private RedisClient? _client;
    private bool _redisAvailable;

    public async Task InitializeAsync()
    {
        try
        {
            _client = new RedisClient(TestRedis.HostPort);
            _redisAvailable = await _client.Server.PingAsync() == "PONG";
        }
        catch
        {
            _redisAvailable = false;
        }
    }

    public async Task DisposeAsync()
    {
        if (_client != null)
            await _client.DisposeAsync();
    }

    private void SkipIfNoRedis()
    {
        if (!_redisAvailable)
            throw new SkipException("Redis server not available");
    }

    [Fact]
    public async Task Add_NewElements_ReturnsTrue()
    {
        SkipIfNoRedis();
        var key = $"test:hll:{Guid.NewGuid()}";
        try
        {
            Assert.True(await _client!.HyperLogLog.AddAsync(key, "a", "b", "c"));
            Assert.False(await _client.HyperLogLog.AddAsync(key, "a"));
        }
        finally
        {
            await _client!.Keys.DelAsync(key);
        }
    }

    [Fact]
    public async Task Count_SingleKey_ReturnsApproximateCardinality()
    {
        SkipIfNoRedis();
        var key = $"test:hll:{Guid.NewGuid()}";
        try
        {
            await _client!.HyperLogLog.AddAsync(key, "one", "two", "three");
            var count = await _client.HyperLogLog.CountAsync(key);
            Assert.True(count >= 3);
        }
        finally
        {
            await _client!.Keys.DelAsync(key);
        }
    }

    [Fact]
    public async Task Merge_CombinesHLLs()
    {
        SkipIfNoRedis();
        var a = $"test:hll:a:{Guid.NewGuid()}";
        var b = $"test:hll:b:{Guid.NewGuid()}";
        var dest = $"test:hll:d:{Guid.NewGuid()}";
        try
        {
            await _client!.HyperLogLog.AddAsync(a, "x", "y");
            await _client.HyperLogLog.AddAsync(b, "y", "z");
            await _client.HyperLogLog.MergeAsync(dest, a, b);
            var count = await _client.HyperLogLog.CountAsync(dest);
            Assert.True(count >= 3);
        }
        finally
        {
            await _client!.Keys.DelAsync(a, b, dest);
        }
    }
}
