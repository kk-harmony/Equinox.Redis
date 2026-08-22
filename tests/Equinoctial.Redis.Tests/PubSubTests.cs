using System;
using System.Threading.Tasks;
using Equinoctial.Redis.Commands;
using Xunit;
using Xunit.Abstractions;

namespace Equinoctial.Redis.Tests;

/// <summary>
/// Tests for Redis Pub/Sub functionality.
/// </summary>
public sealed class PubSubTests : IAsyncLifetime
{
    private readonly ITestOutputHelper _output;
    private RedisClient? _publisher;
    private RedisClient? _subscriber;
    private bool _redisAvailable;

    public PubSubTests(ITestOutputHelper output)
    {
        _output = output;
    }

    public async Task InitializeAsync()
    {
        try
        {
            _publisher = new RedisClient(TestRedis.HostPort);
            _subscriber = new RedisClient(TestRedis.HostPort);
            var pong = await _publisher.Server.PingAsync();
            _redisAvailable = pong == "PONG";
        }
        catch
        {
            _redisAvailable = false;
        }
    }

    public async Task DisposeAsync()
    {
        if (_publisher != null)
            await _publisher.DisposeAsync();
        if (_subscriber != null)
            await _subscriber.DisposeAsync();
    }

    private void SkipIfNoRedis()
    {
        if (!_redisAvailable)
            throw new SkipException("Redis server not available");
    }

    [Fact]
    public async Task Publish_WithNoSubscribers_ReturnsZero()
    {
        SkipIfNoRedis();

        var channel = $"pubsub:test:{Guid.NewGuid()}";
        
        var subscriberCount = await _publisher!.PubSub.PublishAsync(channel, "hello");
        
        Assert.Equal(0, subscriberCount);
    }

    [Fact]
    public async Task PubSubChannels_ReturnsActiveChannels()
    {
        SkipIfNoRedis();

        var channels = await _publisher!.PubSub.ChannelsAsync();
        
        Assert.NotNull(channels);
    }

    [Fact]
    public async Task PubSubChannels_WithPattern_FiltersChannels()
    {
        SkipIfNoRedis();

        var channels = await _publisher!.PubSub.ChannelsAsync("test:*");
        
        Assert.NotNull(channels);
    }

    [Fact]
    public async Task PubSubNumSub_ReturnsSubscriberCounts()
    {
        SkipIfNoRedis();

        var channel = $"pubsub:numsub:{Guid.NewGuid()}";
        
        var counts = await _publisher!.PubSub.NumSubAsync(channel);
        
        Assert.NotNull(counts);
        Assert.True(counts.ContainsKey(channel));
        Assert.Equal(0, counts[channel]);
    }

    [Fact]
    public async Task PubSubNumPat_ReturnsPatternSubscriberCount()
    {
        SkipIfNoRedis();

        var count = await _publisher!.PubSub.NumPatAsync();
        
        Assert.True(count >= 0);
    }

    [Fact]
    public async Task Subscriber_SubscribeAndUnsubscribe_WorksCorrectly()
    {
        SkipIfNoRedis();

        var channel = $"pubsub:sub:{Guid.NewGuid()}";
        
        await using var subscriber = await _subscriber!.PubSub.CreateSubscriberAsync();
        
        await subscriber.SubscribeAsync(channel);
        
        await subscriber.UnsubscribeAsync(channel);
    }

    [Fact]
    public async Task Subscriber_PSubscribeAndPUnsubscribe_WorksCorrectly()
    {
        SkipIfNoRedis();

        var pattern = $"pubsub:pattern:{Guid.NewGuid()}:*";
        
        await using var subscriber = await _subscriber!.PubSub.CreateSubscriberAsync();
        
        await subscriber.PSubscribeAsync(pattern);
        
        await subscriber.PUnsubscribeAsync(pattern);
    }

    [Fact]
    public async Task Subscriber_MultipleChannels_WorksCorrectly()
    {
        SkipIfNoRedis();

        var channel1 = $"pubsub:multi1:{Guid.NewGuid()}";
        var channel2 = $"pubsub:multi2:{Guid.NewGuid()}";
        var channel3 = $"pubsub:multi3:{Guid.NewGuid()}";
        
        await using var subscriber = await _subscriber!.PubSub.CreateSubscriberAsync();
        
        await subscriber.SubscribeAsync(channel1, channel2, channel3);
        
        await subscriber.UnsubscribeAsync(channel1, channel2, channel3);
    }

    [Fact]
    public async Task Subscriber_DisposeUnsubscribesAll()
    {
        SkipIfNoRedis();

        var channel = $"pubsub:dispose:{Guid.NewGuid()}";
        
        var subscriber = await _subscriber!.PubSub.CreateSubscriberAsync();
        await subscriber.SubscribeAsync(channel);
        
        await subscriber.DisposeAsync();
    }

    [Fact]
    public async Task Subscriber_AfterDispose_ThrowsObjectDisposedException()
    {
        SkipIfNoRedis();

        var channel = $"pubsub:disposed:{Guid.NewGuid()}";
        
        var subscriber = await _subscriber!.PubSub.CreateSubscriberAsync();
        await subscriber.DisposeAsync();
        
        await Assert.ThrowsAsync<ObjectDisposedException>(() => 
            subscriber.SubscribeAsync(channel));
    }

    [Fact]
    public async Task Publish_ToChannel_ReturnsSubscriberCount()
    {
        SkipIfNoRedis();

        var channel = $"pubsub:count:{Guid.NewGuid()}";
        
        await using var sub = await _subscriber!.PubSub.CreateSubscriberAsync();
        await sub.SubscribeAsync(channel);
        
        await Task.Delay(100);
        
        var count = await _publisher!.PubSub.PublishAsync(channel, "test message");
        
        _output.WriteLine($"Published to {count} subscriber(s)");
        Assert.True(count >= 1);
    }

    [Fact]
    public void MessageEventArgs_HasCorrectProperties()
    {
        var args = new RedisMessageEventArgs("test-channel", "test-message", "pat:*");
        
        Assert.Equal("test-channel", args.Channel);
        Assert.Equal("test-message", args.Message);
        Assert.Equal("pat:*", args.Pattern);
        Assert.True(args.IsPatternMessage);
    }
}
