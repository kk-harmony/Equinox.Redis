using System;
using System.Threading.Tasks;
using Equinoctial.Redis.Commands;
using Xunit;

namespace Equinoctial.Redis.Tests;

/// <summary>
/// Tests for connection-affine Redis transactions (MULTI/EXEC on one socket).
/// </summary>
public sealed class RedisTransactionTests : IAsyncLifetime
{
    private RedisClient? _client;
    private bool _redisAvailable;

    public async Task InitializeAsync()
    {
        try
        {
            _client = new RedisClient(TestRedis.ConnectionString("maxpoolsize=4"));
            _redisAvailable = await _client.PingAsync() == "PONG";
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
    public async Task Transaction_QueueAndExec_AppliesAtomically()
    {
        SkipIfNoRedis();

        var key1 = $"tx:aff:{Guid.NewGuid()}";
        var key2 = $"tx:aff:{Guid.NewGuid()}";

        try
        {
            await using var tx = await _client!.Transactions.BeginAsync();
            tx.Queue("SET", key1, "a");
            tx.Queue("SET", key2, "b");
            tx.Queue("GET", key1);

            var results = await tx.ExecAsync();

            Assert.NotNull(results);
            Assert.Equal(3, results!.Length);
            Assert.True(results[0].IsOk);
            Assert.True(results[1].IsOk);
            Assert.Equal("a", results[2].AsString());
            Assert.Equal("a", await _client.Strings.GetAsync(key1));
            Assert.Equal("b", await _client.Strings.GetAsync(key2));
        }
        finally
        {
            await _client!.Keys.DelAsync(key1, key2);
        }
    }

    [Fact]
    public async Task Transaction_Discard_DoesNotApplyQueuedCommands()
    {
        SkipIfNoRedis();

        var key = $"tx:disc:{Guid.NewGuid()}";

        try
        {
            await _client!.Strings.SetAsync(key, "original");

            await using var tx = await _client.Transactions.BeginAsync();
            tx.Queue("SET", key, "modified");
            await tx.DiscardAsync();

            Assert.Equal("original", await _client.Strings.GetAsync(key));
        }
        finally
        {
            await _client!.Keys.DelAsync(key);
        }
    }

    [Fact]
    public async Task Transaction_Watch_AbortsWhenKeyChangedOnOtherConnection()
    {
        SkipIfNoRedis();

        var key = $"tx:watch:{Guid.NewGuid()}";

        try
        {
            await _client!.Strings.SetAsync(key, "initial");

            await using var tx = await _client.Transactions.BeginAsync();
            await tx.WatchAsync(key);

            // Mutate on a different pooled connection
            await _client.Strings.SetAsync(key, "changed_outside");

            tx.Queue("SET", key, "from_transaction");
            var results = await tx.ExecAsync();

            Assert.Null(results);
            Assert.Equal("changed_outside", await _client.Strings.GetAsync(key));
        }
        finally
        {
            await _client!.Keys.DelAsync(key);
        }
    }

    [Fact]
    public async Task Transaction_UnderPoolPressure_StillUsesSameConnection()
    {
        SkipIfNoRedis();

        // Saturate other connections while transaction is open
        var key = $"tx:pressure:{Guid.NewGuid()}";
        var holdTasks = new Task[3];

        try
        {
            await using var tx = await _client!.Transactions.BeginAsync();

            for (var i = 0; i < holdTasks.Length; i++)
            {
                var holdKey = $"tx:hold:{i}:{Guid.NewGuid()}";
                holdTasks[i] = Task.Run(async () =>
                {
                    await _client.Strings.SetAsync(holdKey, "x");
                    await _client.Strings.GetAsync(holdKey);
                    await _client.Keys.DelAsync(holdKey);
                });
            }

            tx.Queue("SET", key, "ok");
            tx.Queue("INCR", key + ":c");
            var results = await tx.ExecAsync();

            await Task.WhenAll(holdTasks);

            Assert.NotNull(results);
            Assert.Equal(2, results!.Length);
            Assert.True(results[0].IsOk);
            Assert.Equal(1, results[1].AsInteger());
            Assert.Equal("ok", await _client.Strings.GetAsync(key));
        }
        finally
        {
            await _client!.Keys.DelAsync(key, key + ":c");
        }
    }

    [Fact]
    public async Task Transaction_ExecTwice_Throws()
    {
        SkipIfNoRedis();

        await using var tx = await _client!.Transactions.BeginAsync();
        tx.Queue("PING");
        await tx.ExecAsync();

        await Assert.ThrowsAsync<InvalidOperationException>(() => tx.ExecAsync());
    }

    [Fact]
    public async Task Transaction_QueueAfterExec_Throws()
    {
        SkipIfNoRedis();

        await using var tx = await _client!.Transactions.BeginAsync();
        tx.Queue("PING");
        await tx.ExecAsync();

        Assert.Throws<InvalidOperationException>(() => tx.Queue("PING"));
    }
}
