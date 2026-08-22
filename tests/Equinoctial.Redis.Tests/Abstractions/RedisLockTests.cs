using System;
using System.Threading.Tasks;
using Equinoctial.Redis.Abstractions;
using Xunit;
using Xunit.Abstractions;

namespace Equinoctial.Redis.Tests.Abstractions;

public sealed class RedisLockTests : IAsyncLifetime
{
    private readonly ITestOutputHelper _output;
    private RedisClient? _client;
    private string _lockKey = string.Empty;
    private bool _redisAvailable;

    public RedisLockTests(ITestOutputHelper output)
    {
        _output = output;
    }

    public async Task InitializeAsync()
    {
        try
        {
            _client = new RedisClient(TestRedis.HostPort);
            _lockKey = $"test:lock:{Guid.NewGuid()}";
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
        {
            await _client.Keys.DelAsync(_lockKey);
            await _client.DisposeAsync();
        }
    }

    private void SkipIfNoRedis()
    {
        if (!_redisAvailable)
            throw new SkipException("Redis server not available");
    }

    [Fact]
    public async Task Acquire_NotLocked_ReturnsTrue()
    {
        SkipIfNoRedis();
        var locker = new RedisLock(_client!, _lockKey, TimeSpan.FromSeconds(30));

        var acquired = await locker.AcquireAsync();

        Assert.True(acquired);
        await locker.ReleaseAsync();
    }

    [Fact]
    public async Task Acquire_AlreadyLocked_ReturnsFalse()
    {
        SkipIfNoRedis();
        var locker1 = new RedisLock(_client!, _lockKey, TimeSpan.FromSeconds(30));
        var locker2 = new RedisLock(_client!, _lockKey, TimeSpan.FromSeconds(30));

        await locker1.AcquireAsync();
        var acquired = await locker2.AcquireAsync();

        Assert.False(acquired);
        await locker1.ReleaseAsync();
    }

    [Fact]
    public async Task Release_UnlocksResource()
    {
        SkipIfNoRedis();
        var locker1 = new RedisLock(_client!, _lockKey, TimeSpan.FromSeconds(30));
        var locker2 = new RedisLock(_client!, _lockKey, TimeSpan.FromSeconds(30));

        await locker1.AcquireAsync();
        await locker1.ReleaseAsync();
        var acquired = await locker2.AcquireAsync();

        Assert.True(acquired);
        await locker2.ReleaseAsync();
    }

    [Fact]
    public async Task Release_OnlyReleasesOwnLock()
    {
        SkipIfNoRedis();
        var locker1 = new RedisLock(_client!, _lockKey, TimeSpan.FromSeconds(30));
        var locker2 = new RedisLock(_client!, _lockKey, TimeSpan.FromSeconds(30));

        await locker1.AcquireAsync();
        var released = await locker2.ReleaseAsync();

        Assert.False(released);
        await locker1.ReleaseAsync();
    }

    [Fact]
    public async Task IsHeld_WhenHeld_ReturnsTrue()
    {
        SkipIfNoRedis();
        var locker = new RedisLock(_client!, _lockKey, TimeSpan.FromSeconds(30));

        await locker.AcquireAsync();
        var isHeld = await locker.IsHeldAsync();

        Assert.True(isHeld);
        await locker.ReleaseAsync();
    }

    [Fact]
    public async Task IsHeld_WhenNotHeld_ReturnsFalse()
    {
        SkipIfNoRedis();
        var locker = new RedisLock(_client!, _lockKey, TimeSpan.FromSeconds(30));

        var isHeld = await locker.IsHeldAsync();

        Assert.False(isHeld);
    }

    [Fact]
    public async Task Extend_ExtendsTtl()
    {
        SkipIfNoRedis();
        var locker = new RedisLock(_client!, _lockKey, TimeSpan.FromSeconds(5));

        await locker.AcquireAsync();
        await locker.ExtendAsync(TimeSpan.FromSeconds(30));
        var ttl = await locker.GetTimeToLiveAsync();

        Assert.NotNull(ttl);
        Assert.True(ttl.Value.TotalSeconds > 20);
        await locker.ReleaseAsync();
    }

    [Fact]
    public async Task LockExpires_AfterTimeout()
    {
        SkipIfNoRedis();
        var locker1 = new RedisLock(_client!, _lockKey, TimeSpan.FromMilliseconds(100));
        var locker2 = new RedisLock(_client!, _lockKey, TimeSpan.FromSeconds(30));

        await locker1.AcquireAsync();
        await Task.Delay(200);
        var acquired = await locker2.AcquireAsync();

        Assert.True(acquired);
        await locker2.ReleaseAsync();
    }

    [Fact]
    public async Task TryAcquire_WithTimeout_EventuallyAcquires()
    {
        SkipIfNoRedis();
        var locker1 = new RedisLock(_client!, _lockKey, TimeSpan.FromMilliseconds(100));
        var locker2 = new RedisLock(_client!, _lockKey, TimeSpan.FromSeconds(30));

        await locker1.AcquireAsync();
        var acquired = await locker2.TryAcquireAsync(TimeSpan.FromMilliseconds(500));

        Assert.True(acquired);
        await locker2.ReleaseAsync();
    }

    [Fact]
    public async Task TryAcquire_WithTimeout_TimesOutIfNotReleased()
    {
        SkipIfNoRedis();
        var locker1 = new RedisLock(_client!, _lockKey, TimeSpan.FromSeconds(30));
        var locker2 = new RedisLock(_client!, _lockKey, TimeSpan.FromSeconds(30));

        await locker1.AcquireAsync();
        var acquired = await locker2.TryAcquireAsync(TimeSpan.FromMilliseconds(100));

        Assert.False(acquired);
        await locker1.ReleaseAsync();
    }

    [Fact]
    public async Task Using_AutomaticallyReleases()
    {
        SkipIfNoRedis();
        var locker1 = new RedisLock(_client!, _lockKey, TimeSpan.FromSeconds(30));
        var locker2 = new RedisLock(_client!, _lockKey, TimeSpan.FromSeconds(30));

        await using (await locker1.AcquireScopedAsync())
        {
            var acquired = await locker2.AcquireAsync();
            Assert.False(acquired);
        }

        var acquiredAfter = await locker2.AcquireAsync();
        Assert.True(acquiredAfter);
        await locker2.ReleaseAsync();
    }
}
