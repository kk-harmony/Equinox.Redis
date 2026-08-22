using System;
using System.Threading.Tasks;
using Equinoctial.Redis.Abstractions;
using Xunit;
using Xunit.Abstractions;

namespace Equinoctial.Redis.Tests.Abstractions;

public sealed class RedisStackTests : IAsyncLifetime
{
    private readonly ITestOutputHelper _output;
    private RedisClient? _client;
    private string _stackKey = string.Empty;
    private bool _redisAvailable;

    public RedisStackTests(ITestOutputHelper output)
    {
        _output = output;
    }

    public async Task InitializeAsync()
    {
        try
        {
            _client = new RedisClient(TestRedis.HostPort);
            _stackKey = $"test:stack:{Guid.NewGuid()}";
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
            await _client.Keys.DelAsync(_stackKey);
            await _client.DisposeAsync();
        }
    }

    private void SkipIfNoRedis()
    {
        if (!_redisAvailable)
            throw new SkipException("Redis server not available");
    }

    public class TestItem
    {
        public int Id { get; set; }
        public string Value { get; set; } = string.Empty;
    }

    [Fact]
    public async Task PushAndPop_String_ReturnsValue()
    {
        SkipIfNoRedis();
        var stack = new RedisStack<string>(_client!, _stackKey);

        await stack.PushAsync("item1");
        var result = await stack.PopAsync();

        Assert.Equal("item1", result);
    }

    [Fact]
    public async Task PushAndPop_Object_ReturnsDeserializedObject()
    {
        SkipIfNoRedis();
        var stack = new RedisStack<TestItem>(_client!, _stackKey);
        var item = new TestItem { Id = 1, Value = "test" };

        await stack.PushAsync(item);
        var result = await stack.PopAsync();

        Assert.NotNull(result);
        Assert.Equal(1, result.Id);
        Assert.Equal("test", result.Value);
    }

    [Fact]
    public async Task Pop_EmptyStack_ReturnsNull()
    {
        SkipIfNoRedis();
        var stack = new RedisStack<string>(_client!, _stackKey);

        var result = await stack.PopAsync();

        Assert.Null(result);
    }

    [Fact]
    public async Task LIFO_Order_IsRespected()
    {
        SkipIfNoRedis();
        var stack = new RedisStack<string>(_client!, _stackKey);

        await stack.PushAsync("first");
        await stack.PushAsync("second");
        await stack.PushAsync("third");

        Assert.Equal("third", await stack.PopAsync());
        Assert.Equal("second", await stack.PopAsync());
        Assert.Equal("first", await stack.PopAsync());
    }

    [Fact]
    public async Task Peek_ReturnsTopWithoutRemoving()
    {
        SkipIfNoRedis();
        var stack = new RedisStack<string>(_client!, _stackKey);

        await stack.PushAsync("first");
        await stack.PushAsync("second");

        var peeked = await stack.PeekAsync();
        var popped = await stack.PopAsync();

        Assert.Equal("second", peeked);
        Assert.Equal("second", popped);
    }

    [Fact]
    public async Task Count_ReturnsStackSize()
    {
        SkipIfNoRedis();
        var stack = new RedisStack<string>(_client!, _stackKey);

        await stack.PushAsync("1");
        await stack.PushAsync("2");
        await stack.PushAsync("3");

        var count = await stack.CountAsync();

        Assert.Equal(3, count);
    }

    [Fact]
    public async Task Clear_RemovesAllItems()
    {
        SkipIfNoRedis();
        var stack = new RedisStack<string>(_client!, _stackKey);

        await stack.PushAsync("1");
        await stack.PushAsync("2");
        await stack.ClearAsync();

        var count = await stack.CountAsync();

        Assert.Equal(0, count);
    }

    [Fact]
    public async Task GetAll_ReturnsAllItemsFromTopToBottom()
    {
        SkipIfNoRedis();
        var stack = new RedisStack<string>(_client!, _stackKey);

        await stack.PushAsync("first");
        await stack.PushAsync("second");
        await stack.PushAsync("third");

        var all = await stack.GetAllAsync();

        Assert.Equal(3, all.Length);
        Assert.Equal("third", all[0]);
        Assert.Equal("second", all[1]);
        Assert.Equal("first", all[2]);
    }

    [Fact]
    public async Task SetExpiry_SetsStackExpiry()
    {
        SkipIfNoRedis();
        var stack = new RedisStack<string>(_client!, _stackKey);

        await stack.PushAsync("value");
        await stack.SetExpiryAsync(TimeSpan.FromMilliseconds(100));
        await Task.Delay(200);
        var count = await stack.CountAsync();

        Assert.Equal(0, count);
    }

    [Fact]
    public async Task GetTimeToLive_ReturnsRemainingTime()
    {
        SkipIfNoRedis();
        var stack = new RedisStack<string>(_client!, _stackKey);

        await stack.PushAsync("value");
        await stack.SetExpiryAsync(TimeSpan.FromSeconds(10));
        var ttl = await stack.GetTimeToLiveAsync();

        Assert.NotNull(ttl);
        Assert.True(ttl.Value.TotalSeconds > 5);
    }
}
