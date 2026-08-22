using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Equinoctial.Redis;
using Equinoctial.Redis.Connection;
using Equinoctial.Redis.Protocol;
using Xunit;

namespace Equinoctial.Redis.Tests;

public sealed class MultiplexResultSourceTests
{
    [Fact]
    public async Task Rent_ReusesCompletedSources()
    {
        var first = MultiplexResultSource.Rent();
        first.Prepare(0, "PING", owner: null, CancellationToken.None);
        Assert.True(first.TrySetResult(RespValue.Ok));
        var value = await first.GetValueTask();
        Assert.True(value.IsOk);

        var second = MultiplexResultSource.Rent();
        Assert.Same(first, second);

        second.Prepare(0, "GET", owner: null, CancellationToken.None);
        Assert.True(second.TrySetResult(RespValue.Integer(7)));
        Assert.Equal(7, (await second.GetValueTask()).AsInteger());
    }

    [Fact]
    public async Task TrySetTimeout_FaultsAwaiterWithRedisTimeout()
    {
        var source = MultiplexResultSource.Rent();
        source.Prepare(
            MultiplexResultSource.ComputeDeadlineTimestamp(TimeSpan.FromMilliseconds(1)),
            "GET",
            owner: null,
            CancellationToken.None);

        Assert.True(source.TrySetTimeout());
        await Assert.ThrowsAsync<RedisTimeoutException>(async () => await source.GetValueTask());
    }

    [Fact]
    public async Task CallerCancellation_FaultsAwaiter()
    {
        using var cts = new CancellationTokenSource();
        var source = MultiplexResultSource.Rent();
        source.Prepare(0, "GET", owner: null, cts.Token);

        cts.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(async () => await source.GetValueTask());
    }
}

public sealed class MultiplexAllocationPathTests
{
    [Fact]
    public async Task Multiplex_ConcurrentGets_CompleteSuccessfully()
    {
        await using var client = new RedisClient(TestRedis.ConnectionString("enablemultiplexing=true;multiplexconnectioncount=1;maxpoolsize=2"));
        try
        {
            await client.WarmupAsync();
        }
        catch (RedisConnectionException)
        {
            throw new SkipException("Redis server not available");
        }

        var key = $"mux:alloc:{Guid.NewGuid():N}";
        await client.Strings.SetAsync(key, "v");

        var tasks = new List<Task<string?>>();
        for (var i = 0; i < 64; i++)
            tasks.Add(client.Strings.GetAsync(key).AsTask());

        var results = await Task.WhenAll(tasks);
        Assert.All(results, r => Assert.Equal("v", r));
    }

    [Fact]
    public async Task Multiplex_CallerCancellation_ThrowsOperationCanceled()
    {
        await using var client = new RedisClient(TestRedis.ConnectionString(
            "enablemultiplexing=true;commandtimeout=30000"));
        try
        {
            await client.WarmupAsync();
        }
        catch (RedisConnectionException)
        {
            throw new SkipException("Redis server not available");
        }

        using var cts = new CancellationTokenSource();
        cts.Cancel();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(async () =>
        {
            await client.Strings.GetAsync($"mux:cancel:{Guid.NewGuid():N}", cts.Token);
        });
    }
}
