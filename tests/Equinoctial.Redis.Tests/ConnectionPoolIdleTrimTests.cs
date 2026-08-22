using System;
using System.Collections.Generic;
using System.Threading.Tasks;
using Equinoctial.Redis.Connection;
using Xunit;

namespace Equinoctial.Redis.Tests;

public sealed class ConnectionPoolIdleTrimTests
{
    private static ConnectionSettings CreateSettings(
        int maxPoolSize = 4,
        int minPoolSize = 1,
        int idleTimeoutMs = 100)
    {
        return new ConnectionSettings
        {
            Host = "localhost",
            Port = TestRedis.Port,
            MaxPoolSize = maxPoolSize,
            MinPoolSize = minPoolSize,
            IdleConnectionTimeout = TimeSpan.FromMilliseconds(idleTimeoutMs),
            ConnectTimeout = TimeSpan.FromSeconds(2),
            CommandTimeout = TimeSpan.FromSeconds(5),
            PreferredProtocol = RespProtocol.Resp2
        };
    }

    [Fact]
    public async Task TrimIdleConnections_ShrinksTowardMinPoolSize()
    {
        using var pool = new ConnectionPool(CreateSettings(maxPoolSize: 4, minPoolSize: 1, idleTimeoutMs: 80));

        var leases = new List<PooledConnection>();
        try
        {
            for (var i = 0; i < 4; i++)
                leases.Add(await pool.GetAsync());
        }
        catch (RedisConnectionException)
        {
            foreach (var lease in leases)
                lease.Dispose();
            throw new SkipException("Redis server not available");
        }

        Assert.Equal(4, pool.ConnectionCount);

        foreach (var lease in leases)
            lease.Dispose();

        await Task.Delay(200);
        pool.TrimIdleConnections();

        Assert.Equal(1, pool.ConnectionCount);

        await using (var leased = await pool.GetAsync())
        {
            var pong = await leased.ExecuteAsync(new[] { "PING" });
            Assert.Equal("PONG", pong.AsString());
        }
    }

    [Fact]
    public async Task TrimIdleConnections_DisabledWhenTimeoutZero()
    {
        var settings = CreateSettings(maxPoolSize: 3, minPoolSize: 1, idleTimeoutMs: 0);
        settings.IdleConnectionTimeout = TimeSpan.Zero;
        using var pool = new ConnectionPool(settings);

        var leases = new List<PooledConnection>();
        try
        {
            for (var i = 0; i < 3; i++)
                leases.Add(await pool.GetAsync());
        }
        catch (RedisConnectionException)
        {
            foreach (var lease in leases)
                lease.Dispose();
            throw new SkipException("Redis server not available");
        }

        foreach (var lease in leases)
            lease.Dispose();

        await Task.Delay(50);
        pool.TrimIdleConnections();

        Assert.Equal(3, pool.ConnectionCount);
    }
}
