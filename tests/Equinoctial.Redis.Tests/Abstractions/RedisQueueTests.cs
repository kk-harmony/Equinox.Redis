using System;
using System.Threading.Tasks;
using Equinoctial.Redis.Abstractions;
using Xunit;
using Xunit.Abstractions;

namespace Equinoctial.Redis.Tests.Abstractions;

public sealed class RedisQueueTests : IAsyncLifetime
{
    private readonly ITestOutputHelper _output;
    private RedisClient? _client;
    private string _queueKey = string.Empty;
    private bool _redisAvailable;

    public RedisQueueTests(ITestOutputHelper output)
    {
        _output = output;
    }

    public async Task InitializeAsync()
    {
        try
        {
            _client = new RedisClient(TestRedis.HostPort);
            _queueKey = $"test:queue:{Guid.NewGuid()}";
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
            await _client.Keys.DelAsync(_queueKey);
            await _client.DisposeAsync();
        }
    }

    private void SkipIfNoRedis()
    {
        if (!_redisAvailable)
            throw new SkipException("Redis server not available");
    }

    public class TestMessage
    {
        public string Id { get; set; } = string.Empty;
        public string Content { get; set; } = string.Empty;
    }

    [Fact]
    public async Task EnqueueAndDequeue_String_ReturnsValue()
    {
        SkipIfNoRedis();
        var queue = new RedisQueue<string>(_client!, _queueKey);

        await queue.EnqueueAsync("message1");
        var result = await queue.DequeueAsync();

        Assert.Equal("message1", result);
    }

    [Fact]
    public async Task EnqueueAndDequeue_Object_ReturnsDeserializedObject()
    {
        SkipIfNoRedis();
        var queue = new RedisQueue<TestMessage>(_client!, _queueKey);
        var message = new TestMessage { Id = "1", Content = "Hello" };

        await queue.EnqueueAsync(message);
        var result = await queue.DequeueAsync();

        Assert.NotNull(result);
        Assert.Equal("1", result.Id);
        Assert.Equal("Hello", result.Content);
    }

    [Fact]
    public async Task Dequeue_EmptyQueue_ReturnsNull()
    {
        SkipIfNoRedis();
        var queue = new RedisQueue<string>(_client!, _queueKey);

        var result = await queue.DequeueAsync();

        Assert.Null(result);
    }

    [Fact]
    public async Task FIFO_Order_IsRespected()
    {
        SkipIfNoRedis();
        var queue = new RedisQueue<string>(_client!, _queueKey);

        await queue.EnqueueAsync("first");
        await queue.EnqueueAsync("second");
        await queue.EnqueueAsync("third");

        Assert.Equal("first", await queue.DequeueAsync());
        Assert.Equal("second", await queue.DequeueAsync());
        Assert.Equal("third", await queue.DequeueAsync());
    }

    [Fact]
    public async Task Peek_ReturnsFirstWithoutRemoving()
    {
        SkipIfNoRedis();
        var queue = new RedisQueue<string>(_client!, _queueKey);

        await queue.EnqueueAsync("first");
        await queue.EnqueueAsync("second");

        var peeked = await queue.PeekAsync();
        var dequeued = await queue.DequeueAsync();

        Assert.Equal("first", peeked);
        Assert.Equal("first", dequeued);
    }

    [Fact]
    public async Task Length_ReturnsQueueSize()
    {
        SkipIfNoRedis();
        var queue = new RedisQueue<string>(_client!, _queueKey);

        await queue.EnqueueAsync("1");
        await queue.EnqueueAsync("2");
        await queue.EnqueueAsync("3");

        var length = await queue.LengthAsync();

        Assert.Equal(3, length);
    }

    [Fact]
    public async Task Clear_RemovesAllItems()
    {
        SkipIfNoRedis();
        var queue = new RedisQueue<string>(_client!, _queueKey);

        await queue.EnqueueAsync("1");
        await queue.EnqueueAsync("2");
        await queue.ClearAsync();

        var length = await queue.LengthAsync();

        Assert.Equal(0, length);
    }

    [Fact]
    public async Task GetAll_ReturnsAllItems()
    {
        SkipIfNoRedis();
        var queue = new RedisQueue<string>(_client!, _queueKey);

        await queue.EnqueueAsync("a");
        await queue.EnqueueAsync("b");
        await queue.EnqueueAsync("c");

        var all = await queue.GetAllAsync();

        Assert.Equal(3, all.Length);
        Assert.Equal("a", all[0]);
        Assert.Equal("b", all[1]);
        Assert.Equal("c", all[2]);
    }

    [Fact]
    public async Task SetExpiry_SetsQueueExpiry()
    {
        SkipIfNoRedis();
        var queue = new RedisQueue<string>(_client!, _queueKey);

        await queue.EnqueueAsync("value");
        await queue.SetExpiryAsync(TimeSpan.FromMilliseconds(100));
        await Task.Delay(200);
        var length = await queue.LengthAsync();

        Assert.Equal(0, length);
    }

    [Fact]
    public async Task GetTimeToLive_ReturnsRemainingTime()
    {
        SkipIfNoRedis();
        var queue = new RedisQueue<string>(_client!, _queueKey);

        await queue.EnqueueAsync("value");
        await queue.SetExpiryAsync(TimeSpan.FromSeconds(10));
        var ttl = await queue.GetTimeToLiveAsync();

        Assert.NotNull(ttl);
        Assert.True(ttl.Value.TotalSeconds > 5);
    }
}
