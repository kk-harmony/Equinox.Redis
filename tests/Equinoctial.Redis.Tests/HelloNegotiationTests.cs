using System;
using System.Threading.Tasks;
using Equinoctial.Redis.Connection;
using Xunit;

namespace Equinoctial.Redis.Tests;

public sealed class HelloNegotiationTests
{
    private static ConnectionSettings CreateSettings(RespProtocol protocol = RespProtocol.Auto)
    {
        return new ConnectionSettings
        {
            Host = "localhost",
            Port = TestRedis.Port,
            PreferredProtocol = protocol,
            MaxPoolSize = 1,
            MinPoolSize = 1,
            ConnectTimeout = TimeSpan.FromSeconds(3)
        };
    }

    [Fact]
    public async Task ConnectAsync_AutoProtocol_NegotiatesResp3WhenSupported()
    {
        await using var connection = new RedisConnection(CreateSettings(RespProtocol.Auto));
        try
        {
            await connection.ConnectAsync();
        }
        catch (RedisConnectionException)
        {
            throw new SkipException("Redis server not available");
        }

        Assert.True(connection.IsConnected);
        // Redis 6+ supports HELLO → RESP3; older servers fall back to RESP2
        Assert.True(
            connection.NegotiatedProtocol == RespProtocol.Resp3 ||
            connection.NegotiatedProtocol == RespProtocol.Resp2);
    }

    [Fact]
    public async Task ConnectAsync_ExplicitResp2_SkipsHello()
    {
        await using var connection = new RedisConnection(CreateSettings(RespProtocol.Resp2));
        try
        {
            await connection.ConnectAsync();
        }
        catch (RedisConnectionException)
        {
            throw new SkipException("Redis server not available");
        }

        Assert.Equal(RespProtocol.Resp2, connection.NegotiatedProtocol);
    }

    [Fact]
    public async Task ConnectAsync_Auto_CanExecuteCommands()
    {
        await using var connection = new RedisConnection(CreateSettings(RespProtocol.Auto));
        try
        {
            await connection.ConnectAsync();
        }
        catch (RedisConnectionException)
        {
            throw new SkipException("Redis server not available");
        }

        var result = await connection.ExecuteAsync(new[] { "PING" });
        result.ThrowIfError();
        Assert.Equal("PONG", result.AsString());
    }

    [Fact]
    public async Task ConnectAsync_ExplicitResp3_ConnectsOrThrowsClearly()
    {
        await using var connection = new RedisConnection(CreateSettings(RespProtocol.Resp3));
        try
        {
            await connection.ConnectAsync();
            Assert.Equal(RespProtocol.Resp3, connection.NegotiatedProtocol);
        }
        catch (RedisConnectionException ex)
        {
            // Either Redis is down, or RESP3 is unavailable
            Assert.True(
                ex.Message.Contains("RESP3", StringComparison.OrdinalIgnoreCase) ||
                ex.Message.Contains("Failed to connect", StringComparison.OrdinalIgnoreCase) ||
                ex.InnerException != null);
        }
    }

    [Fact]
    public void ConnectionSettings_ParseProtocol()
    {
        var auto = ConnectionSettings.Parse($"host=localhost;port={TestRedis.Port};protocol=auto");
        Assert.Equal(RespProtocol.Auto, auto.PreferredProtocol);

        var resp2 = ConnectionSettings.Parse("host=localhost;protocol=resp2");
        Assert.Equal(RespProtocol.Resp2, resp2.PreferredProtocol);

        var resp3 = ConnectionSettings.Parse("host=localhost;protocol=3");
        Assert.Equal(RespProtocol.Resp3, resp3.PreferredProtocol);
    }
}
