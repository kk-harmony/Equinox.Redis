using System;
using System.Threading.Tasks;
using Xunit;
using Xunit.Abstractions;

namespace Equinoctial.Redis.Tests;

/// <summary>
/// Tests for connection-affine Redis transactions (MULTI/EXEC).
/// </summary>
public sealed class TransactionTests : IAsyncLifetime
{
    private readonly ITestOutputHelper _output;
    private RedisClient? _client;
    private bool _redisAvailable;

    public TransactionTests(ITestOutputHelper output)
    {
        _output = output;
    }

    public async Task InitializeAsync()
    {
        try
        {
            _client = new RedisClient(TestRedis.ConnectionString());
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

    [Fact]
    public async Task Transaction_MultiExec_ExecutesAllCommands()
    {
        SkipIfNoRedis();

        var key1 = $"tx:test1:{Guid.NewGuid()}";
        var key2 = $"tx:test2:{Guid.NewGuid()}";

        try
        {
            await using var tx = await _client!.BeginTransactionAsync();
            tx.Queue("SET", key1, "value1");
            tx.Queue("SET", key2, "value2");

            var results = await tx.ExecAsync();

            Assert.NotNull(results);
            Assert.Equal(2, results!.Length);

            Assert.Equal("value1", await _client.Strings.GetAsync(key1));
            Assert.Equal("value2", await _client.Strings.GetAsync(key2));
        }
        finally
        {
            await _client!.Keys.DelAsync(key1, key2);
        }
    }

    [Fact]
    public async Task Transaction_Discard_CancelsTransaction()
    {
        SkipIfNoRedis();

        var key = $"tx:discard:{Guid.NewGuid()}";

        try
        {
            await _client!.Strings.SetAsync(key, "original");

            await using var tx = await _client.BeginTransactionAsync();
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
    public async Task Transaction_Watch_AbortsOnKeyChange()
    {
        SkipIfNoRedis();

        var key = $"tx:watch:{Guid.NewGuid()}";

        try
        {
            await _client!.Strings.SetAsync(key, "initial");

            await using var tx = await _client.BeginTransactionAsync();
            await tx.WatchAsync(key);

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
    public async Task Transaction_Unwatch_ClearsWatches()
    {
        SkipIfNoRedis();

        var key = $"tx:unwatch:{Guid.NewGuid()}";

        try
        {
            await _client!.Strings.SetAsync(key, "initial");

            await using var tx = await _client.BeginTransactionAsync();
            await tx.WatchAsync(key);
            await tx.UnwatchAsync();

            await _client.Strings.SetAsync(key, "changed");

            tx.Queue("SET", key, "from_transaction");
            var results = await tx.ExecAsync();

            Assert.NotNull(results);
            Assert.Single(results!);
            Assert.Equal("from_transaction", await _client.Strings.GetAsync(key));
        }
        finally
        {
            await _client!.Keys.DelAsync(key);
        }
    }

    [Fact]
    public async Task Transaction_WatchMultipleKeys_WorksCorrectly()
    {
        SkipIfNoRedis();

        var key1 = $"tx:watch1:{Guid.NewGuid()}";
        var key2 = $"tx:watch2:{Guid.NewGuid()}";

        try
        {
            await _client!.Strings.SetAsync(key1, "value1");
            await _client.Strings.SetAsync(key2, "value2");

            await using var tx = await _client.BeginTransactionAsync();
            await tx.WatchAsync(key1, key2);
            tx.Queue("SET", key1, "new_value1");
            tx.Queue("SET", key2, "new_value2");

            var results = await tx.ExecAsync();

            Assert.NotNull(results);
            Assert.Equal(2, results!.Length);
            Assert.Equal("new_value1", await _client.Strings.GetAsync(key1));
            Assert.Equal("new_value2", await _client.Strings.GetAsync(key2));
        }
        finally
        {
            await _client!.Keys.DelAsync(key1, key2);
        }
    }

    [Fact]
    public async Task Transaction_IncrementInTransaction_ReturnsValues()
    {
        SkipIfNoRedis();

        var key = $"tx:incr:{Guid.NewGuid()}";

        try
        {
            await _client!.Strings.SetAsync(key, "10");

            await using var tx = await _client.BeginTransactionAsync();
            tx.Queue("INCR", key);
            tx.Queue("INCRBY", key, "5");
            tx.Queue("DECR", key);

            var results = await tx.ExecAsync();

            Assert.NotNull(results);
            Assert.Equal(3, results!.Length);
            Assert.Equal(11, results[0].AsInteger());
            Assert.Equal(16, results[1].AsInteger());
            Assert.Equal(15, results[2].AsInteger());
            Assert.Equal("15", await _client.Strings.GetAsync(key));
        }
        finally
        {
            try { await _client!.Keys.DelAsync(key); } catch { }
        }
    }

    [Fact]
    public async Task Transaction_MultipleDataTypes_WorksCorrectly()
    {
        SkipIfNoRedis();

        var stringKey = $"tx:string:{Guid.NewGuid()}";
        var listKey = $"tx:list:{Guid.NewGuid()}";
        var hashKey = $"tx:hash:{Guid.NewGuid()}";

        try
        {
            await using var tx = await _client!.BeginTransactionAsync();
            tx.Queue("SET", stringKey, "hello");
            tx.Queue("RPUSH", listKey, "a", "b", "c");
            tx.Queue("HSET", hashKey, "field", "value");

            var results = await tx.ExecAsync();

            Assert.NotNull(results);
            Assert.Equal(3, results!.Length);
            Assert.Equal("hello", await _client.Strings.GetAsync(stringKey));
            Assert.Equal(3, await _client.Lists.LLenAsync(listKey));
            Assert.Equal("value", await _client.Hashes.HGetAsync(hashKey, "field"));
        }
        finally
        {
            try { await _client!.Keys.DelAsync(stringKey, listKey, hashKey); } catch { }
        }
    }
}
