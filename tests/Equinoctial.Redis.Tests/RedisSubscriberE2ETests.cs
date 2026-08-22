using System;
using System.Threading;
using System.Threading.Tasks;
using Equinoctial.Redis.Commands;
using Xunit;
using Xunit.Abstractions;

namespace Equinoctial.Redis.Tests;

/// <summary>
/// End-to-end tests for production RedisSubscriber (dedicated connection + receive loop).
/// </summary>
public sealed class RedisSubscriberE2ETests : IAsyncLifetime
{
    private readonly ITestOutputHelper _output;
    private RedisClient? _publisher;
    private bool _redisAvailable;

    public RedisSubscriberE2ETests(ITestOutputHelper output)
    {
        _output = output;
    }

    public async Task InitializeAsync()
    {
        try
        {
            _publisher = new RedisClient(TestRedis.ConnectionString());
            _redisAvailable = await _publisher.PingAsync() == "PONG";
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
    }

    private void SkipIfNoRedis()
    {
        if (!_redisAvailable)
            throw new SkipException("Redis server not available");
    }

    [Fact]
    public async Task Subscribe_ThenPublish_RaisesMessageReceived()
    {
        SkipIfNoRedis();

        var channel = $"sub:e2e:{Guid.NewGuid()}";
        var payload = "hello-pubsub";
        var received = new TaskCompletionSource<RedisMessageEventArgs>(TaskCreationOptions.RunContinuationsAsynchronously);

        await using var subscriber = await _publisher!.PubSub.CreateSubscriberAsync();
        subscriber.MessageReceived += (_, e) =>
        {
            if (e.Channel == channel)
                received.TrySetResult(e);
        };

        await subscriber.SubscribeAsync(channel);

        var count = await _publisher.PubSub.PublishAsync(channel, payload);
        Assert.True(count >= 1, "Expected at least one subscriber");

        var completed = await Task.WhenAny(received.Task, Task.Delay(3000));
        Assert.Same(received.Task, completed);

        var msg = await received.Task;
        Assert.Equal(channel, msg.Channel);
        Assert.Equal(payload, msg.Message);
        Assert.Null(msg.Pattern);
        Assert.False(msg.IsPatternMessage);
    }

    [Fact]
    public async Task PSubscribe_ThenPublish_RaisesPatternMessage()
    {
        SkipIfNoRedis();

        var id = Guid.NewGuid().ToString("N");
        var pattern = $"psub:{id}:*";
        var channel = $"psub:{id}:sports";
        var received = new TaskCompletionSource<RedisMessageEventArgs>(TaskCreationOptions.RunContinuationsAsynchronously);

        await using var subscriber = await _publisher!.PubSub.CreateSubscriberAsync();
        subscriber.MessageReceived += (_, e) =>
        {
            if (e.Channel == channel)
                received.TrySetResult(e);
        };

        await subscriber.PSubscribeAsync(pattern);
        await _publisher.PubSub.PublishAsync(channel, "goal");

        var completed = await Task.WhenAny(received.Task, Task.Delay(3000));
        Assert.Same(received.Task, completed);

        var msg = await received.Task;
        Assert.Equal(channel, msg.Channel);
        Assert.Equal(pattern, msg.Pattern);
        Assert.Equal("goal", msg.Message);
        Assert.True(msg.IsPatternMessage);
    }

    [Fact]
    public async Task Unsubscribe_StopsReceivingMessages()
    {
        SkipIfNoRedis();

        var channel = $"sub:unsub:{Guid.NewGuid()}";
        var count = 0;

        await using var subscriber = await _publisher!.PubSub.CreateSubscriberAsync();
        subscriber.MessageReceived += (_, e) =>
        {
            if (e.Channel == channel)
                Interlocked.Increment(ref count);
        };

        await subscriber.SubscribeAsync(channel);
        await _publisher.PubSub.PublishAsync(channel, "one");
        await WaitForAsync(() => Volatile.Read(ref count) >= 1, 3000);

        await subscriber.UnsubscribeAsync(channel);
        await Task.Delay(100);
        await _publisher.PubSub.PublishAsync(channel, "two");
        await Task.Delay(300);

        Assert.Equal(1, Volatile.Read(ref count));
    }

    [Fact]
    public async Task Subscribe_MultipleChannels_ReceivesOnEach()
    {
        SkipIfNoRedis();

        var ch1 = $"sub:m1:{Guid.NewGuid()}";
        var ch2 = $"sub:m2:{Guid.NewGuid()}";
        var got1 = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var got2 = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);

        await using var subscriber = await _publisher!.PubSub.CreateSubscriberAsync();
        subscriber.MessageReceived += (_, e) =>
        {
            if (e.Channel == ch1) got1.TrySetResult(true);
            if (e.Channel == ch2) got2.TrySetResult(true);
        };

        await subscriber.SubscribeAsync(ch1, ch2);
        await _publisher.PubSub.PublishAsync(ch1, "a");
        await _publisher.PubSub.PublishAsync(ch2, "b");

        var all = Task.WhenAll(got1.Task, got2.Task);
        var completed = await Task.WhenAny(all, Task.Delay(3000));
        Assert.Same(all, completed);
        Assert.True(await got1.Task);
        Assert.True(await got2.Task);
    }

    [Fact]
    public async Task Subscriber_IsConnected_AfterConnect()
    {
        SkipIfNoRedis();

        await using var subscriber = await _publisher!.PubSub.CreateSubscriberAsync();
        Assert.True(subscriber.IsConnected);
    }

    [Fact]
    public async Task Subscriber_AfterDispose_Throws()
    {
        SkipIfNoRedis();

        var subscriber = await _publisher!.PubSub.CreateSubscriberAsync();
        await subscriber.DisposeAsync();

        await Assert.ThrowsAsync<ObjectDisposedException>(() => subscriber.SubscribeAsync("x"));
    }

    [Fact]
    public async Task Publisher_CanStillUseClient_WhileSubscribed()
    {
        SkipIfNoRedis();

        var channel = $"sub:isolated:{Guid.NewGuid()}";
        await using var subscriber = await _publisher!.PubSub.CreateSubscriberAsync();
        await subscriber.SubscribeAsync(channel);

        // Publisher connection pool must remain usable (subscriber has dedicated socket)
        var pong = await _publisher.PingAsync();
        Assert.Equal("PONG", pong);

        var key = $"sub:key:{Guid.NewGuid()}";
        await _publisher.Strings.SetAsync(key, "v");
        Assert.Equal("v", await _publisher.Strings.GetAsync(key));
        await _publisher.Keys.DelAsync(key);
    }

    private static async Task WaitForAsync(Func<bool> condition, int timeoutMs)
    {
        var sw = System.Diagnostics.Stopwatch.StartNew();
        while (sw.ElapsedMilliseconds < timeoutMs)
        {
            if (condition())
                return;
            await Task.Delay(20);
        }

        Assert.True(condition(), "Condition not met within timeout");
    }
}
