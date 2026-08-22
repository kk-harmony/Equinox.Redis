using System;
using System.Linq;
using System.Threading.Tasks;
using Equinoctial.Redis.Abstractions;
using Xunit;
using Xunit.Abstractions;

namespace Equinoctial.Redis.Tests.Abstractions;

public sealed class RedisSortedSetTests : IAsyncLifetime
{
    private readonly ITestOutputHelper _output;
    private RedisClient? _client;
    private string _setKey = string.Empty;
    private bool _redisAvailable;

    public RedisSortedSetTests(ITestOutputHelper output)
    {
        _output = output;
    }

    public async Task InitializeAsync()
    {
        try
        {
            _client = new RedisClient(TestRedis.HostPort);
            _setKey = $"test:sortedset:{Guid.NewGuid()}";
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
            await _client.Keys.DelAsync(_setKey);
            await _client.DisposeAsync();
        }
    }

    private void SkipIfNoRedis()
    {
        if (!_redisAvailable)
            throw new SkipException("Redis server not available");
    }

    [Fact]
    public async Task Add_NewMember_ReturnsTrue()
    {
        SkipIfNoRedis();
        var zset = new RedisSortedSet<string>(_client!, _setKey);

        var added = await zset.AddAsync("member1", 1.0);

        Assert.True(added);
    }

    [Fact]
    public async Task Add_ExistingMember_UpdatesScore()
    {
        SkipIfNoRedis();
        var zset = new RedisSortedSet<string>(_client!, _setKey);

        await zset.AddAsync("member1", 1.0);
        await zset.AddAsync("member1", 2.0);
        var score = await zset.GetScoreAsync("member1");

        Assert.Equal(2.0, score);
    }

    [Fact]
    public async Task GetScore_ExistingMember_ReturnsScore()
    {
        SkipIfNoRedis();
        var zset = new RedisSortedSet<string>(_client!, _setKey);

        await zset.AddAsync("test", 5.5);
        var score = await zset.GetScoreAsync("test");

        Assert.Equal(5.5, score);
    }

    [Fact]
    public async Task GetScore_NonExistingMember_ReturnsNull()
    {
        SkipIfNoRedis();
        var zset = new RedisSortedSet<string>(_client!, _setKey);

        var score = await zset.GetScoreAsync("notexists");

        Assert.Null(score);
    }

    [Fact]
    public async Task GetRank_ReturnsZeroBasedRank()
    {
        SkipIfNoRedis();
        var zset = new RedisSortedSet<string>(_client!, _setKey);

        await zset.AddAsync("a", 1.0);
        await zset.AddAsync("b", 2.0);
        await zset.AddAsync("c", 3.0);

        Assert.Equal(0, await zset.GetRankAsync("a"));
        Assert.Equal(1, await zset.GetRankAsync("b"));
        Assert.Equal(2, await zset.GetRankAsync("c"));
    }

    [Fact]
    public async Task GetReverseRank_ReturnsReverseRank()
    {
        SkipIfNoRedis();
        var zset = new RedisSortedSet<string>(_client!, _setKey);

        await zset.AddAsync("a", 1.0);
        await zset.AddAsync("b", 2.0);
        await zset.AddAsync("c", 3.0);

        Assert.Equal(2, await zset.GetReverseRankAsync("a"));
        Assert.Equal(1, await zset.GetReverseRankAsync("b"));
        Assert.Equal(0, await zset.GetReverseRankAsync("c"));
    }

    [Fact]
    public async Task IncrementScore_IncrementsAndReturnsNewScore()
    {
        SkipIfNoRedis();
        var zset = new RedisSortedSet<string>(_client!, _setKey);

        await zset.AddAsync("item", 5.0);
        var newScore = await zset.IncrementScoreAsync("item", 3.0);

        Assert.Equal(8.0, newScore);
    }

    [Fact]
    public async Task Remove_ExistingMember_ReturnsTrue()
    {
        SkipIfNoRedis();
        var zset = new RedisSortedSet<string>(_client!, _setKey);

        await zset.AddAsync("toremove", 1.0);
        var removed = await zset.RemoveAsync("toremove");

        Assert.True(removed);
    }

    [Fact]
    public async Task Count_ReturnsSetSize()
    {
        SkipIfNoRedis();
        var zset = new RedisSortedSet<string>(_client!, _setKey);

        await zset.AddAsync("a", 1.0);
        await zset.AddAsync("b", 2.0);
        await zset.AddAsync("c", 3.0);

        var count = await zset.CountAsync();

        Assert.Equal(3, count);
    }

    [Fact]
    public async Task GetRangeByRank_ReturnsMembersByRank()
    {
        SkipIfNoRedis();
        var zset = new RedisSortedSet<string>(_client!, _setKey);

        await zset.AddAsync("a", 1.0);
        await zset.AddAsync("b", 2.0);
        await zset.AddAsync("c", 3.0);

        var range = await zset.GetRangeByRankAsync(0, 1);

        Assert.Equal(2, range.Length);
        Assert.Equal("a", range[0]);
        Assert.Equal("b", range[1]);
    }

    [Fact]
    public async Task GetRangeByScore_ReturnsMembersInScoreRange()
    {
        SkipIfNoRedis();
        var zset = new RedisSortedSet<string>(_client!, _setKey);

        await zset.AddAsync("a", 1.0);
        await zset.AddAsync("b", 2.0);
        await zset.AddAsync("c", 3.0);
        await zset.AddAsync("d", 4.0);

        var range = await zset.GetRangeByScoreAsync(2.0, 3.0);

        Assert.Equal(2, range.Length);
        Assert.Contains("b", range);
        Assert.Contains("c", range);
    }

    [Fact]
    public async Task GetTop_ReturnsTopNByScore()
    {
        SkipIfNoRedis();
        var zset = new RedisSortedSet<string>(_client!, _setKey);

        await zset.AddAsync("low", 1.0);
        await zset.AddAsync("mid", 5.0);
        await zset.AddAsync("high", 10.0);

        var top = await zset.GetTopAsync(2);

        Assert.Equal(2, top.Length);
        Assert.Equal("high", top[0]);
        Assert.Equal("mid", top[1]);
    }

    [Fact]
    public async Task GetBottom_ReturnsBottomNByScore()
    {
        SkipIfNoRedis();
        var zset = new RedisSortedSet<string>(_client!, _setKey);

        await zset.AddAsync("low", 1.0);
        await zset.AddAsync("mid", 5.0);
        await zset.AddAsync("high", 10.0);

        var bottom = await zset.GetBottomAsync(2);

        Assert.Equal(2, bottom.Length);
        Assert.Equal("low", bottom[0]);
        Assert.Equal("mid", bottom[1]);
    }

    [Fact]
    public async Task Clear_RemovesAllMembers()
    {
        SkipIfNoRedis();
        var zset = new RedisSortedSet<string>(_client!, _setKey);

        await zset.AddAsync("1", 1.0);
        await zset.AddAsync("2", 2.0);
        await zset.ClearAsync();

        var count = await zset.CountAsync();

        Assert.Equal(0, count);
    }

    [Fact]
    public async Task SetExpiry_SetsExpiry()
    {
        SkipIfNoRedis();
        var zset = new RedisSortedSet<string>(_client!, _setKey);

        await zset.AddAsync("value", 1.0);
        await zset.SetExpiryAsync(TimeSpan.FromMilliseconds(100));
        await Task.Delay(200);
        var count = await zset.CountAsync();

        Assert.Equal(0, count);
    }

    [Fact]
    public async Task GetTimeToLive_ReturnsRemainingTime()
    {
        SkipIfNoRedis();
        var zset = new RedisSortedSet<string>(_client!, _setKey);

        await zset.AddAsync("value", 1.0);
        await zset.SetExpiryAsync(TimeSpan.FromSeconds(10));
        var ttl = await zset.GetTimeToLiveAsync();

        Assert.NotNull(ttl);
        Assert.True(ttl.Value.TotalSeconds > 5);
    }
}
