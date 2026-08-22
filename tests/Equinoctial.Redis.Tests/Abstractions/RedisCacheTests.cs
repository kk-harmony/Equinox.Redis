using System;
using System.Threading.Tasks;
using Equinoctial.Redis.Abstractions;
using Xunit;
using Xunit.Abstractions;

namespace Equinoctial.Redis.Tests.Abstractions;

public sealed class RedisCacheTests : IAsyncLifetime
{
    private readonly ITestOutputHelper _output;
    private RedisClient? _client;
    private IRedisCache? _cache;
    private bool _redisAvailable;

    public RedisCacheTests(ITestOutputHelper output)
    {
        _output = output;
    }

    public async Task InitializeAsync()
    {
        try
        {
            _client = new RedisClient(TestRedis.HostPort);
            _cache = new RedisCache(_client, "test:cache");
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

    public class TestUser
    {
        public int Id { get; set; }
        public string Name { get; set; } = string.Empty;
        public string Email { get; set; } = string.Empty;
    }

    [Fact]
    public async Task SetAndGet_String_ReturnsValue()
    {
        SkipIfNoRedis();
        var key = Guid.NewGuid().ToString();

        await _cache!.SetAsync(key, "hello world");
        var result = await _cache.GetAsync<string>(key);

        Assert.Equal("hello world", result);
        await _cache.RemoveAsync(key);
    }

    [Fact]
    public async Task SetAndGet_Object_ReturnsDeserializedObject()
    {
        SkipIfNoRedis();
        var key = Guid.NewGuid().ToString();
        var user = new TestUser { Id = 1, Name = "John", Email = "john@example.com" };

        await _cache!.SetAsync(key, user);
        var result = await _cache.GetAsync<TestUser>(key);

        Assert.NotNull(result);
        Assert.Equal(1, result.Id);
        Assert.Equal("John", result.Name);
        Assert.Equal("john@example.com", result.Email);
        await _cache.RemoveAsync(key);
    }

    [Fact]
    public async Task Get_NonExistentKey_ReturnsDefault()
    {
        SkipIfNoRedis();
        var key = Guid.NewGuid().ToString();

        var result = await _cache!.GetAsync<string>(key);

        Assert.Null(result);
    }

    [Fact]
    public async Task SetWithExpiry_AfterExpiry_ReturnsNull()
    {
        SkipIfNoRedis();
        var key = Guid.NewGuid().ToString();

        await _cache!.SetAsync(key, "temporary", TimeSpan.FromMilliseconds(100));
        await Task.Delay(200);
        var result = await _cache.GetAsync<string>(key);

        Assert.Null(result);
    }

    [Fact]
    public async Task Exists_ExistingKey_ReturnsTrue()
    {
        SkipIfNoRedis();
        var key = Guid.NewGuid().ToString();

        await _cache!.SetAsync(key, "value");
        var exists = await _cache.ExistsAsync(key);

        Assert.True(exists);
        await _cache.RemoveAsync(key);
    }

    [Fact]
    public async Task Exists_NonExistentKey_ReturnsFalse()
    {
        SkipIfNoRedis();
        var key = Guid.NewGuid().ToString();

        var exists = await _cache!.ExistsAsync(key);

        Assert.False(exists);
    }

    [Fact]
    public async Task Remove_ExistingKey_RemovesKey()
    {
        SkipIfNoRedis();
        var key = Guid.NewGuid().ToString();

        await _cache!.SetAsync(key, "value");
        await _cache.RemoveAsync(key);
        var exists = await _cache.ExistsAsync(key);

        Assert.False(exists);
    }

    [Fact]
    public async Task GetOrSet_NonExistentKey_CallsFactoryAndCaches()
    {
        SkipIfNoRedis();
        var key = Guid.NewGuid().ToString();
        var factoryCalled = false;

        var result = await _cache!.GetOrSetAsync(key, () =>
        {
            factoryCalled = true;
            return Task.FromResult("factory value");
        });

        Assert.True(factoryCalled);
        Assert.Equal("factory value", result);

        var cached = await _cache.GetAsync<string>(key);
        Assert.Equal("factory value", cached);
        await _cache.RemoveAsync(key);
    }

    [Fact]
    public async Task GetOrSet_ExistingKey_DoesNotCallFactory()
    {
        SkipIfNoRedis();
        var key = Guid.NewGuid().ToString();
        var factoryCalled = false;

        await _cache!.SetAsync(key, "existing value");
        var result = await _cache.GetOrSetAsync(key, () =>
        {
            factoryCalled = true;
            return Task.FromResult("factory value");
        });

        Assert.False(factoryCalled);
        Assert.Equal("existing value", result);
        await _cache.RemoveAsync(key);
    }

    [Fact]
    public async Task GetOrSet_WithExpiry_SetsExpiry()
    {
        SkipIfNoRedis();
        var key = Guid.NewGuid().ToString();

        await _cache!.GetOrSetAsync(key, () => Task.FromResult("value"), TimeSpan.FromMilliseconds(100));
        await Task.Delay(200);
        var result = await _cache.GetAsync<string>(key);

        Assert.Null(result);
    }

    [Fact]
    public async Task SetExpiry_UpdatesKeyExpiry()
    {
        SkipIfNoRedis();
        var key = Guid.NewGuid().ToString();

        await _cache!.SetAsync(key, "value");
        await _cache.SetExpiryAsync(key, TimeSpan.FromMilliseconds(100));
        await Task.Delay(200);
        var result = await _cache.GetAsync<string>(key);

        Assert.Null(result);
    }

    [Fact]
    public async Task GetTimeToLive_ReturnsRemainingTime()
    {
        SkipIfNoRedis();
        var key = Guid.NewGuid().ToString();

        await _cache!.SetAsync(key, "value", TimeSpan.FromSeconds(10));
        var ttl = await _cache.GetTimeToLiveAsync(key);

        Assert.NotNull(ttl);
        Assert.True(ttl.Value.TotalSeconds > 5);
        await _cache.RemoveAsync(key);
    }

    [Fact]
    public async Task GetTimeToLive_NoExpiry_ReturnsNull()
    {
        SkipIfNoRedis();
        var key = Guid.NewGuid().ToString();

        await _cache!.SetAsync(key, "value");
        var ttl = await _cache.GetTimeToLiveAsync(key);

        Assert.Null(ttl);
        await _cache.RemoveAsync(key);
    }
}
