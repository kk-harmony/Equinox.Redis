using System;
using System.Threading.Tasks;
using Equinoctial.Redis.Connection;
using Equinoctial.Redis.Diagnostics;
using Xunit;

namespace Equinoctial.Redis.Tests;

public sealed class RiskHardeningTests
{
    [Fact]
    public async Task PooledConnection_DoubleDispose_DoesNotCorruptBorrowCount()
    {
        ConnectionPool pool;
        try
        {
            pool = new ConnectionPool(new ConnectionSettings
            {
                Host = "127.0.0.1",
                Port = TestRedis.Port,
                MaxPoolSize = 2,
                MinPoolSize = 1,
                ConnectTimeout = TimeSpan.FromSeconds(2)
            });
            await pool.WarmupAsync();
        }
        catch (RedisConnectionException)
        {
            throw new SkipException("Redis server not available");
        }

        await using (pool)
        {
            var lease = await pool.GetAsync();
            Assert.Equal(1, pool.ActiveBorrows);
            lease.Dispose();
            lease.Dispose();
            lease.Invalidate();
            Assert.Equal(0, pool.ActiveBorrows);
        }
    }

    [Fact]
    public async Task RetireAsync_WaitsForActiveBorrow()
    {
        ConnectionPool pool;
        try
        {
            pool = new ConnectionPool(new ConnectionSettings
            {
                Host = "127.0.0.1",
                Port = TestRedis.Port,
                MaxPoolSize = 2,
                ConnectTimeout = TimeSpan.FromSeconds(2)
            });
            await pool.WarmupAsync();
        }
        catch (RedisConnectionException)
        {
            throw new SkipException("Redis server not available");
        }

        var lease = await pool.GetAsync();
        var retire = pool.RetireAsync(TimeSpan.FromSeconds(5));
        await Task.Delay(50);
        Assert.False(retire.IsCompleted);

        lease.Dispose();
        await retire;
        Assert.Equal(0, pool.ActiveBorrows);
    }

    [Fact]
    public async Task ThrowingDiagnostics_DoesNotBreakExecute()
    {
        var settings = new ConnectionSettings
        {
            Host = "127.0.0.1",
            Port = 19999,
            AutoReconnect = true,
            MaxReconnectAttempts = 1,
            ConnectTimeout = TimeSpan.FromMilliseconds(200),
            Diagnostics = new ThrowingDiagnostics()
        };

        await using var pool = new ConnectionPool(settings);
        await Assert.ThrowsAsync<RedisConnectionException>(async () => await pool.ExecuteAsync(new[] { "PING" }));
    }

    [Fact]
    public async Task Blpop_HonorsRedisBlockTimeout_NotShortCommandTimeout()
    {
        try
        {
            var settings = new ConnectionSettings
            {
                Host = "127.0.0.1",
                Port = TestRedis.Port,
                CommandTimeout = TimeSpan.FromMilliseconds(300),
                ConnectTimeout = TimeSpan.FromSeconds(2)
            };

            await using var client = await RedisClient.ConnectAsync(settings);
            var key = $"timeout:block:{Guid.NewGuid()}";
            var sw = System.Diagnostics.Stopwatch.StartNew();
            var result = await client.ExecuteAsync(new[] { "BLPOP", key, "1" });
            sw.Stop();

            Assert.True(result.IsNull);
            Assert.True(sw.Elapsed >= TimeSpan.FromMilliseconds(900),
                $"Expected ~1s block, took {sw.Elapsed}");
        }
        catch (RedisConnectionException)
        {
            throw new SkipException("Redis server not available");
        }
    }

    [Fact]
    public async Task Transaction_Exec_SurfacesNestedCommandErrorsWithoutThrowingTopLevel()
    {
        try
        {
            await using var client = await RedisClient.ConnectAsync(TestRedis.HostPort);
            var key = $"tx:err:{Guid.NewGuid()}";
            await client.Strings.SetAsync(key, "abc");
            await using var tx = await client.BeginTransactionAsync();
            tx.Queue("INCR", key);
            var results = await tx.ExecAsync();
            Assert.NotNull(results);
            Assert.True(results![0].IsError);
            await client.Keys.DelAsync(key);
        }
        catch (RedisConnectionException)
        {
            throw new SkipException("Redis server not available");
        }
    }

    private sealed class ThrowingDiagnostics : IRedisDiagnostics
    {
        public void OnRedirect(string type, int slot, string endpoint) => throw new InvalidOperationException("diag");
        public void OnReconnect(string endpoint, int attempt) => throw new InvalidOperationException("diag");
        public void OnFailover(string masterName, string? newEndpoint) => throw new InvalidOperationException("diag");
        public void OnPoolTimeout(string endpoint) => throw new InvalidOperationException("diag");
        public void OnError(string context, Exception exception) => throw new InvalidOperationException("diag");
    }
}
