using System;
using System.Linq;
using System.Threading.Tasks;
using Equinoctial.Redis.Connection;
using Xunit;

namespace Equinoctial.Redis.Tests;

public sealed class MultiplexParallelismTests
{
    private static ConnectionSettings CreateSettings(
        int maxPoolSize = 2,
        bool enableMultiplexing = true,
        int multiplexCount = 1)
    {
        return new ConnectionSettings
        {
            Host = "localhost",
            Port = TestRedis.Port,
            MaxPoolSize = maxPoolSize,
            MinPoolSize = 0,
            EnableMultiplexing = enableMultiplexing,
            MultiplexConnectionCount = multiplexCount,
            ConnectTimeout = TimeSpan.FromSeconds(2),
            CommandTimeout = TimeSpan.FromSeconds(10),
            PreferredProtocol = RespProtocol.Resp2,
            IdleConnectionTimeout = TimeSpan.Zero
        };
    }

    [Fact]
    public void CommandTimeoutPolicy_IsBlocking_DetectsBlockingCommands()
    {
        Assert.True(CommandTimeoutPolicy.IsBlocking(new[] { "BLPOP", "k", "1" }));
        Assert.True(CommandTimeoutPolicy.IsBlocking(new[] { "BRPOP", "k", "1" }));
        Assert.True(CommandTimeoutPolicy.IsBlocking(new[] { "XREAD", "BLOCK", "1000", "STREAMS", "s", "0" }));
        Assert.False(CommandTimeoutPolicy.IsBlocking(new[] { "XREAD", "STREAMS", "s", "0" }));
        Assert.False(CommandTimeoutPolicy.IsBlocking(new[] { "GET", "k" }));
        Assert.False(CommandTimeoutPolicy.IsBlocking(new[] { "PING" }));

        Assert.True(CommandTimeoutPolicy.NeedsExclusive(new[] { "CLIENT", "SETNAME", "x" }));
        Assert.True(CommandTimeoutPolicy.NeedsExclusive(new[] { "MULTI" }));
        Assert.False(CommandTimeoutPolicy.NeedsExclusive(new[] { "GET", "k" }));
    }

    [Fact]
    public async Task ParallelPing_WithSmallExclusivePool_UsesMultiplex()
    {
        using var pool = new ConnectionPool(CreateSettings(maxPoolSize: 2, multiplexCount: 1));

        try
        {
            await pool.WarmupAsync();
            Assert.Equal(1, pool.MultiplexConnectionCount);

            var tasks = Enumerable.Range(0, 64)
                .Select(async _ => await pool.ExecuteAsync(new[] { "PING" }))
                .ToArray();

            var results = await Task.WhenAll(tasks);
            Assert.All(results, r => Assert.Equal("PONG", r.AsString()));

            // Fan-out should not require growing the exclusive pool to 64.
            Assert.True(pool.ConnectionCount <= 2);
        }
        catch (RedisConnectionException)
        {
            throw new SkipException("Redis server not available");
        }
    }

    [Fact]
    public async Task BlockingCommand_DoesNotStallMultiplexedGets()
    {
        using var pool = new ConnectionPool(CreateSettings(maxPoolSize: 2, multiplexCount: 1));
        var key = $"mux:block:{Guid.NewGuid()}";

        try
        {
            await pool.WarmupAsync();

            var blocking = pool.ExecuteAsync(new[] { "BLPOP", key, "2" });

            // Give BLPOP time to take an exclusive connection.
            await Task.Delay(50);

            var gets = Enumerable.Range(0, 20)
                .Select(async _ => await pool.ExecuteAsync(new[] { "PING" }))
                .ToArray();

            var pingResults = await Task.WhenAll(gets);
            Assert.All(pingResults, r => Assert.Equal("PONG", r.AsString()));

            var blockResult = await blocking;
            Assert.True(blockResult.IsNull);
        }
        catch (RedisConnectionException)
        {
            throw new SkipException("Redis server not available");
        }
    }

    [Fact]
    public async Task MultiplexingDisabled_FallsBackToExclusivePool()
    {
        using var pool = new ConnectionPool(CreateSettings(enableMultiplexing: false, maxPoolSize: 4));

        try
        {
            Assert.Equal(0, pool.MultiplexConnectionCount);
            var result = await pool.ExecuteAsync(new[] { "PING" });
            Assert.Equal("PONG", result.AsString());
            Assert.True(pool.ConnectionCount >= 1);
        }
        catch (RedisConnectionException)
        {
            throw new SkipException("Redis server not available");
        }
    }
}
