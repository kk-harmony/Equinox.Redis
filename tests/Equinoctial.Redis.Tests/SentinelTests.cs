using System;
using System.Threading.Tasks;
using Equinoctial.Redis.Connection;
using Xunit;
using Xunit.Abstractions;

namespace Equinoctial.Redis.Tests;

[Trait("Category", "Sentinel")]
public sealed class SentinelTests : IAsyncLifetime
{
    private readonly ITestOutputHelper _output;
    private RedisClient? _client;
    private bool _available;

    public SentinelTests(ITestOutputHelper output) => _output = output;

    public async Task InitializeAsync()
    {
        try
        {
            var settings = ConnectionSettings.Parse(
                "sentinel://127.0.0.1:26379,127.0.0.1:26380,127.0.0.1:26381/mymaster");
            settings.AddressMap["172.31.0.10:6379"] = "127.0.0.1:16379";
            settings.AddressMap["172.31.0.11:6379"] = "127.0.0.1:16380";

            _client = new RedisClient(settings);
            await _client.WarmupAsync();
            await _client.PingAsync();
            _available = true;
        }
        catch (Exception ex)
        {
            _output.WriteLine($"Sentinel not available: {ex.Message}");
            _available = false;
        }
    }

    public async Task DisposeAsync()
    {
        if (_client != null)
            await _client.DisposeAsync();
    }

    private void SkipIfUnavailable()
    {
        if (!_available)
            throw new SkipException("Redis Sentinel not available");
    }

    [Fact]
    public async Task Sentinel_SetAndGet_Works()
    {
        SkipIfUnavailable();

        var key = $"sentinel:test:{Guid.NewGuid()}";
        await _client!.Strings.SetAsync(key, "hello");
        var value = await _client.Strings.GetAsync(key);
        Assert.Equal("hello", value);
        await _client.Keys.DelAsync(key);
    }

    [Fact]
    public async Task Sentinel_Pipeline_Works()
    {
        SkipIfUnavailable();

        var key = $"sentinel:pipe:{Guid.NewGuid()}";
        var results = await _client!.CreatePipeline()
            .Queue("SET", key, "v")
            .Queue("GET", key)
            .Queue("DEL", key)
            .ExecuteAsync();

        Assert.Equal("OK", results[0].AsString());
        Assert.Equal("v", results[1].AsString());
    }

    [Fact]
    public async Task Sentinel_Transaction_Works()
    {
        SkipIfUnavailable();

        var key = $"sentinel:tx:{Guid.NewGuid()}";
        await using var tx = await _client!.BeginTransactionAsync();
        tx.Queue("SET", key, "1");
        tx.Queue("INCR", key);
        var results = await tx.ExecAsync();
        Assert.NotNull(results);
        Assert.Equal("2", (await _client.Strings.GetAsync(key))!);
        await _client.Keys.DelAsync(key);
    }
}
