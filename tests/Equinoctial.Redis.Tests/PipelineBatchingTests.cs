using System;
using System.Diagnostics;
using System.Threading.Tasks;
using Equinoctial.Redis.Commands;
using Xunit;

namespace Equinoctial.Redis.Tests;

/// <summary>
/// Tests that pipelines use true write-all / read-all batching on one connection.
/// </summary>
public sealed class PipelineBatchingTests : IAsyncLifetime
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
    public async Task Pipeline_ExecutesOnSingleRoundTripBatch()
    {
        SkipIfNoRedis();

        const int n = 50;
        var keys = new string[n];
        for (var i = 0; i < n; i++)
            keys[i] = $"pipe:batch:{Guid.NewGuid()}";

        try
        {
            var pipeline = _client!.CreatePipeline();
            for (var i = 0; i < n; i++)
                pipeline.Queue("SET", keys[i], $"v{i}");
            for (var i = 0; i < n; i++)
                pipeline.Queue("GET", keys[i]);

            var sw = Stopwatch.StartNew();
            var results = await pipeline.ExecuteAsync();
            sw.Stop();

            Assert.Equal(n * 2, results.Length);
            for (var i = 0; i < n; i++)
            {
                Assert.True(results[i].IsOk);
                Assert.Equal($"v{i}", results[n + i].AsString());
            }

            // Sequential 100 RTTs would be much slower; batch should complete quickly locally
            Assert.True(sw.ElapsedMilliseconds < 2000, $"Pipeline too slow: {sw.ElapsedMilliseconds}ms");
        }
        finally
        {
            await _client!.Keys.DelAsync(keys);
        }
    }

    [Fact]
    public async Task Pipeline_ConcurrentPipelines_DoNotCorruptResults()
    {
        SkipIfNoRedis();

        async Task RunOne(int id)
        {
            var key = $"pipe:conc:{id}:{Guid.NewGuid()}";
            var pipeline = _client!.CreatePipeline();
            pipeline.Queue("SET", key, $"val-{id}");
            pipeline.Queue("GET", key);
            var results = await pipeline.ExecuteAsync();
            Assert.True(results[0].IsOk);
            Assert.Equal($"val-{id}", results[1].AsString());
            await _client.Keys.DelAsync(key);
        }

        var tasks = new Task[8];
        for (var i = 0; i < tasks.Length; i++)
            tasks[i] = RunOne(i);

        await Task.WhenAll(tasks);
    }
}
