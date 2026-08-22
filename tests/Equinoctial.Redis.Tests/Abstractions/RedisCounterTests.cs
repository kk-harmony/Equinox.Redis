using System;
using System.Threading.Tasks;
using Equinoctial.Redis.Abstractions;
using Xunit;
using Xunit.Abstractions;

namespace Equinoctial.Redis.Tests.Abstractions;

public sealed class RedisCounterTests : IAsyncLifetime
{
    private readonly ITestOutputHelper _output;
    private RedisClient? _client;
    private IRedisCounter? _counter;
    private bool _redisAvailable;

    public RedisCounterTests(ITestOutputHelper output)
    {
        _output = output;
    }

    public async Task InitializeAsync()
    {
        try
        {
            _client = new RedisClient(TestRedis.HostPort);
            _counter = new RedisCounter(_client, "test:counter");
            var pong = await _client.Server.PingAsync();
            _redisAvailable = pong == "PONG";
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
    public async Task Increment_NewKey_ReturnsOne()
    {
        SkipIfNoRedis();
        var key = Guid.NewGuid().ToString();

        var result = await _counter!.IncrementAsync(key);

        Assert.Equal(1, result);
        await _client!.Keys.DelAsync($"test:counter:{key}");
    }

    [Fact]
    public async Task Increment_ExistingKey_IncrementsValue()
    {
        SkipIfNoRedis();
        var key = Guid.NewGuid().ToString();

        await _counter!.IncrementAsync(key);
        await _counter.IncrementAsync(key);
        var result = await _counter.IncrementAsync(key);

        Assert.Equal(3, result);
        await _client!.Keys.DelAsync($"test:counter:{key}");
    }

    [Fact]
    public async Task IncrementBy_IncrementsSpecifiedAmount()
    {
        SkipIfNoRedis();
        var key = Guid.NewGuid().ToString();

        var result = await _counter!.IncrementByAsync(key, 5);

        Assert.Equal(5, result);
        await _client!.Keys.DelAsync($"test:counter:{key}");
    }

    [Fact]
    public async Task Decrement_DecreasesValue()
    {
        SkipIfNoRedis();
        var key = Guid.NewGuid().ToString();

        await _counter!.IncrementByAsync(key, 10);
        var result = await _counter.DecrementAsync(key);

        Assert.Equal(9, result);
        await _client!.Keys.DelAsync($"test:counter:{key}");
    }

    [Fact]
    public async Task DecrementBy_DecrementsSpecifiedAmount()
    {
        SkipIfNoRedis();
        var key = Guid.NewGuid().ToString();

        await _counter!.IncrementByAsync(key, 10);
        var result = await _counter.DecrementByAsync(key, 3);

        Assert.Equal(7, result);
        await _client!.Keys.DelAsync($"test:counter:{key}");
    }

    [Fact]
    public async Task Get_NewKey_ReturnsZero()
    {
        SkipIfNoRedis();
        var key = Guid.NewGuid().ToString();

        var result = await _counter!.GetAsync(key);

        Assert.Equal(0, result);
    }

    [Fact]
    public async Task Get_ExistingKey_ReturnsValue()
    {
        SkipIfNoRedis();
        var key = Guid.NewGuid().ToString();

        await _counter!.IncrementByAsync(key, 42);
        var result = await _counter.GetAsync(key);

        Assert.Equal(42, result);
        await _client!.Keys.DelAsync($"test:counter:{key}");
    }

    [Fact]
    public async Task Set_SetsSpecificValue()
    {
        SkipIfNoRedis();
        var key = Guid.NewGuid().ToString();

        await _counter!.SetAsync(key, 100);
        var result = await _counter.GetAsync(key);

        Assert.Equal(100, result);
        await _client!.Keys.DelAsync($"test:counter:{key}");
    }

    [Fact]
    public async Task Reset_ResetsToZero()
    {
        SkipIfNoRedis();
        var key = Guid.NewGuid().ToString();

        await _counter!.IncrementByAsync(key, 50);
        await _counter.ResetAsync(key);
        var result = await _counter.GetAsync(key);

        Assert.Equal(0, result);
        await _client!.Keys.DelAsync($"test:counter:{key}");
    }

    [Fact]
    public async Task SetExpiry_SetsExpiry()
    {
        SkipIfNoRedis();
        var key = Guid.NewGuid().ToString();

        await _counter!.IncrementAsync(key);
        await _counter.SetExpiryAsync(key, TimeSpan.FromMilliseconds(100));
        await Task.Delay(200);
        var result = await _counter.GetAsync(key);

        Assert.Equal(0, result);
    }

    [Fact]
    public async Task GetTimeToLive_ReturnsRemainingTime()
    {
        SkipIfNoRedis();
        var key = Guid.NewGuid().ToString();

        await _counter!.SetAsync(key, 100);
        await _counter.SetExpiryAsync(key, TimeSpan.FromSeconds(10));
        var ttl = await _counter.GetTimeToLiveAsync(key);

        Assert.NotNull(ttl);
        Assert.True(ttl.Value.TotalSeconds > 5);
        await _client!.Keys.DelAsync($"test:counter:{key}");
    }
}
