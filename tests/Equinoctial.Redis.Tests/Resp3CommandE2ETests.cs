using System;
using System.Threading.Tasks;
using Equinoctial.Redis.Connection;
using Equinoctial.Redis.Protocol;
using Xunit;

namespace Equinoctial.Redis.Tests;

/// <summary>
/// E2E coverage for RESP3-negotiated connections and typed replies.
/// </summary>
public sealed class Resp3CommandE2ETests : IAsyncLifetime
{
    private RedisClient? _client;
    private bool _redisAvailable;
    private RespProtocol _negotiated = RespProtocol.Resp2;

    public async Task InitializeAsync()
    {
        try
        {
            var settings = new ConnectionSettings
            {
                Host = "localhost",
                Port = TestRedis.Port,
                PreferredProtocol = RespProtocol.Auto,
                MaxPoolSize = 2
            };
            _client = new RedisClient(settings);
            await _client.WarmupAsync();
            _redisAvailable = await _client.Server.PingAsync() == "PONG";

            // Probe negotiated protocol via a dedicated connection
            await using var probe = new RedisConnection(settings);
            await probe.ConnectAsync();
            _negotiated = probe.NegotiatedProtocol;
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

    private void SkipIfNotResp3()
    {
        SkipIfNoRedis();
        if (_negotiated != RespProtocol.Resp3)
            throw new SkipException("Server did not negotiate RESP3");
    }

    [Fact]
    public async Task AutoProtocol_CommandsWork_AfterNegotiation()
    {
        SkipIfNoRedis();
        var key = $"test:resp3:{Guid.NewGuid()}";
        try
        {
            await _client!.Strings.SetAsync(key, "v");
            Assert.Equal("v", await _client.Strings.GetAsync(key));
            Assert.True(await _client.Keys.ExistsAsync(key) > 0);
        }
        finally
        {
            await _client!.Keys.DelAsync(key);
        }
    }

    [Fact]
    public async Task Resp3_NullBulk_IsReadable()
    {
        SkipIfNoRedis();
        var missing = await _client!.Strings.GetAsync($"test:resp3:missing:{Guid.NewGuid()}");
        Assert.Null(missing);
    }

    [Fact]
    public async Task Resp3_HelloMap_ReadableOnDedicatedConnection()
    {
        SkipIfNotResp3();
        await using var connection = new RedisConnection(new ConnectionSettings
        {
            Host = "localhost",
            Port = TestRedis.Port,
            PreferredProtocol = RespProtocol.Resp3
        });
        await connection.ConnectAsync();
        Assert.Equal(RespProtocol.Resp3, connection.NegotiatedProtocol);

        // After HELLO, a second HELLO returns a RESP3 map
        var hello = await connection.ExecuteAsync(new[] { "HELLO", "3" });
        hello.ThrowIfError();
        Assert.Equal(RespType.Map, hello.Type);
        var map = hello.AsMap();
        Assert.NotNull(map);
        Assert.True(map!.ContainsKey("proto"));
        Assert.Equal(3, map["proto"].AsInteger());
    }

    [Fact]
    public async Task Resp3_HGetAll_WorksAsMapCompatibleArray()
    {
        SkipIfNoRedis();
        var key = $"test:resp3:hash:{Guid.NewGuid()}";
        try
        {
            await _client!.Hashes.HSetAsync(key, "f1", "v1");
            await _client.Hashes.HSetAsync(key, "f2", "v2");
            var all = await _client.Hashes.HGetAllAsync(key);
            Assert.Equal("v1", all["f1"]);
            Assert.Equal("v2", all["f2"]);
        }
        finally
        {
            await _client!.Keys.DelAsync(key);
        }
    }

    [Fact]
    public async Task ExplicitResp2_StillWorks()
    {
        var settings = new ConnectionSettings
        {
            Host = "localhost",
            Port = TestRedis.Port,
            PreferredProtocol = RespProtocol.Resp2
        };
        await using var client = new RedisClient(settings);
        try
        {
            await client.WarmupAsync();
        }
        catch
        {
            throw new SkipException("Redis server not available");
        }

        Assert.Equal("PONG", await client.Server.PingAsync());
    }
}
