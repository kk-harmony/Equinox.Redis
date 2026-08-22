using System;
using System.Diagnostics;
using System.Threading.Tasks;
using Equinoctial.Redis.Connection;
using Equinoctial.Redis.Protocol;
using Xunit;

namespace Equinoctial.Redis.Tests;

public sealed class ConnectionPoolReconnectTests
{
    private static ConnectionSettings CreateSettings(
        string host = "localhost",
        int? port = null,
        bool autoReconnect = true,
        int maxReconnectAttempts = 3)
    {
        return new ConnectionSettings
        {
            Host = host,
            Port = port ?? TestRedis.Port,
            MaxPoolSize = 2,
            MinPoolSize = 1,
            ConnectTimeout = TimeSpan.FromMilliseconds(500),
            CommandTimeout = TimeSpan.FromSeconds(5),
            AutoReconnect = autoReconnect,
            MaxReconnectAttempts = maxReconnectAttempts,
            // Exercise exclusive-pool reconnect paths explicitly.
            EnableMultiplexing = false
        };
    }

    [Fact]
    public async Task ExecuteAsync_WhenRedisAvailable_Succeeds()
    {
        using var pool = new ConnectionPool(CreateSettings());

        try
        {
            var result = await pool.ExecuteAsync(new[] { "PING" });
            Assert.Equal("PONG", result.AsString());
        }
        catch (RedisConnectionException)
        {
            throw new SkipException("Redis server not available");
        }
    }

    [Fact]
    public async Task ExecuteAsync_WithAutoReconnectDisabled_FailsWithoutRetryDelay()
    {
        using var pool = new ConnectionPool(CreateSettings(
            host: "127.0.0.1",
            port: 19999,
            autoReconnect: false,
            maxReconnectAttempts: 3));

        var sw = Stopwatch.StartNew();
        await Assert.ThrowsAsync<RedisConnectionException>(
            async () => await pool.ExecuteAsync(new[] { "PING" }));
        sw.Stop();

        // No reconnect backoff when AutoReconnect is false
        Assert.True(sw.Elapsed < TimeSpan.FromSeconds(2),
            $"Expected fast failure but took {sw.Elapsed}");
    }

    [Fact]
    public async Task ExecuteAsync_WithAutoReconnect_RetriesThenFails()
    {
        using var pool = new ConnectionPool(CreateSettings(
            host: "127.0.0.1",
            port: 19999,
            autoReconnect: true,
            maxReconnectAttempts: 2));

        var sw = Stopwatch.StartNew();
        var ex = await Assert.ThrowsAsync<RedisConnectionException>(
            async () => await pool.ExecuteAsync(new[] { "PING" }));
        sw.Stop();

        Assert.Contains("after 3 attempts", ex.Message);
        // Backoff: ~100ms + ~250ms between attempts
        Assert.True(sw.Elapsed >= TimeSpan.FromMilliseconds(200),
            $"Expected reconnect backoff but only took {sw.Elapsed}");
    }

    [Fact]
    public async Task ExecuteAsync_AfterInvalidate_CreatesNewConnection()
    {
        using var pool = new ConnectionPool(CreateSettings(maxReconnectAttempts: 1));

        PooledConnection pooled;
        try
        {
            pooled = await pool.GetAsync();
        }
        catch (RedisConnectionException)
        {
            throw new SkipException("Redis server not available");
        }

        var countBefore = pool.ConnectionCount;
        Assert.True(countBefore >= 1);

        pooled.Invalidate();
        Assert.Equal(countBefore - 1, pool.ConnectionCount);

        var result = await pool.ExecuteAsync(new[] { "PING" });
        Assert.Equal("PONG", result.AsString());
        Assert.True(pool.ConnectionCount >= 1);
    }

    [Fact]
    public async Task ExecuteAsync_BinaryOverload_WithAutoReconnect_Retries()
    {
        using var pool = new ConnectionPool(CreateSettings(
            host: "127.0.0.1",
            port: 19999,
            autoReconnect: true,
            maxReconnectAttempts: 1));

        var ex = await Assert.ThrowsAsync<RedisConnectionException>(
            async () => await pool.ExecuteAsync("PING", Array.Empty<byte[]>()));

        Assert.Contains("after 2 attempts", ex.Message);
    }

    [Fact]
    public async Task Warmup_ThenExecute_ReusesPool()
    {
        using var pool = new ConnectionPool(CreateSettings(maxReconnectAttempts: 1));

        try
        {
            await pool.WarmupAsync();
        }
        catch (RedisConnectionException)
        {
            throw new SkipException("Redis server not available");
        }

        Assert.True(pool.ConnectionCount >= 1);

        var result = await pool.ExecuteAsync(new[] { "PING" });
        Assert.Equal("PONG", result.AsString());
    }
}
