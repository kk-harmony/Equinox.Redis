using System;
using System.Linq;
using System.Threading.Tasks;
using Equinoctial.Redis.Abstractions;
using Xunit;
using Xunit.Abstractions;

namespace Equinoctial.Redis.Tests.Abstractions;

public sealed class RedisSetTests : IAsyncLifetime
{
    private readonly ITestOutputHelper _output;
    private RedisClient? _client;
    private string _setKey = string.Empty;
    private bool _redisAvailable;

    public RedisSetTests(ITestOutputHelper output)
    {
        _output = output;
    }

    public async Task InitializeAsync()
    {
        try
        {
            _client = new RedisClient(TestRedis.HostPort);
            _setKey = $"test:set:{Guid.NewGuid()}";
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

    public class TestMember
    {
        public int Id { get; set; }
        public string Name { get; set; } = string.Empty;
    }

    [Fact]
    public async Task Add_NewItem_ReturnsTrue()
    {
        SkipIfNoRedis();
        var set = new RedisSet<string>(_client!, _setKey);

        var added = await set.AddAsync("member1");

        Assert.True(added);
    }

    [Fact]
    public async Task Add_DuplicateItem_ReturnsFalse()
    {
        SkipIfNoRedis();
        var set = new RedisSet<string>(_client!, _setKey);

        await set.AddAsync("member1");
        var added = await set.AddAsync("member1");

        Assert.False(added);
    }

    [Fact]
    public async Task Add_Object_SerializesAndAdds()
    {
        SkipIfNoRedis();
        var set = new RedisSet<TestMember>(_client!, _setKey);
        var member = new TestMember { Id = 1, Name = "Test" };

        var added = await set.AddAsync(member);

        Assert.True(added);
    }

    [Fact]
    public async Task Contains_ExistingMember_ReturnsTrue()
    {
        SkipIfNoRedis();
        var set = new RedisSet<string>(_client!, _setKey);

        await set.AddAsync("exists");
        var contains = await set.ContainsAsync("exists");

        Assert.True(contains);
    }

    [Fact]
    public async Task Contains_NonExistingMember_ReturnsFalse()
    {
        SkipIfNoRedis();
        var set = new RedisSet<string>(_client!, _setKey);

        var contains = await set.ContainsAsync("notexists");

        Assert.False(contains);
    }

    [Fact]
    public async Task Remove_ExistingMember_ReturnsTrue()
    {
        SkipIfNoRedis();
        var set = new RedisSet<string>(_client!, _setKey);

        await set.AddAsync("toremove");
        var removed = await set.RemoveAsync("toremove");

        Assert.True(removed);
        Assert.False(await set.ContainsAsync("toremove"));
    }

    [Fact]
    public async Task Remove_NonExistingMember_ReturnsFalse()
    {
        SkipIfNoRedis();
        var set = new RedisSet<string>(_client!, _setKey);

        var removed = await set.RemoveAsync("notexists");

        Assert.False(removed);
    }

    [Fact]
    public async Task Count_ReturnsSetSize()
    {
        SkipIfNoRedis();
        var set = new RedisSet<string>(_client!, _setKey);

        await set.AddAsync("a");
        await set.AddAsync("b");
        await set.AddAsync("c");

        var count = await set.CountAsync();

        Assert.Equal(3, count);
    }

    [Fact]
    public async Task GetAll_ReturnsAllMembers()
    {
        SkipIfNoRedis();
        var set = new RedisSet<string>(_client!, _setKey);

        await set.AddAsync("x");
        await set.AddAsync("y");
        await set.AddAsync("z");

        var all = await set.GetAllAsync();

        Assert.Equal(3, all.Length);
        Assert.Contains("x", all);
        Assert.Contains("y", all);
        Assert.Contains("z", all);
    }

    [Fact]
    public async Task GetRandom_ReturnsRandomMember()
    {
        SkipIfNoRedis();
        var set = new RedisSet<string>(_client!, _setKey);

        await set.AddAsync("only");
        var random = await set.GetRandomAsync();

        Assert.Equal("only", random);
    }

    [Fact]
    public async Task Pop_RemovesAndReturnsRandomMember()
    {
        SkipIfNoRedis();
        var set = new RedisSet<string>(_client!, _setKey);

        await set.AddAsync("item");
        var popped = await set.PopAsync();
        var count = await set.CountAsync();

        Assert.Equal("item", popped);
        Assert.Equal(0, count);
    }

    [Fact]
    public async Task Clear_RemovesAllMembers()
    {
        SkipIfNoRedis();
        var set = new RedisSet<string>(_client!, _setKey);

        await set.AddAsync("1");
        await set.AddAsync("2");
        await set.ClearAsync();

        var count = await set.CountAsync();

        Assert.Equal(0, count);
    }

    [Fact]
    public async Task SetExpiry_SetsSetExpiry()
    {
        SkipIfNoRedis();
        var set = new RedisSet<string>(_client!, _setKey);

        await set.AddAsync("value");
        await set.SetExpiryAsync(TimeSpan.FromMilliseconds(100));
        await Task.Delay(200);
        var count = await set.CountAsync();

        Assert.Equal(0, count);
    }

    [Fact]
    public async Task GetTimeToLive_ReturnsRemainingTime()
    {
        SkipIfNoRedis();
        var set = new RedisSet<string>(_client!, _setKey);

        await set.AddAsync("value");
        await set.SetExpiryAsync(TimeSpan.FromSeconds(10));
        var ttl = await set.GetTimeToLiveAsync();

        Assert.NotNull(ttl);
        Assert.True(ttl.Value.TotalSeconds > 5);
    }
}
