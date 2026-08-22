using System;
using System.Threading.Tasks;
using Equinoctial.Redis.Commands;
using Xunit;
using Xunit.Abstractions;

namespace Equinoctial.Redis.Tests;

/// <summary>
/// Tests for Redis pipeline functionality.
/// </summary>
public sealed class PipelineTests : IAsyncLifetime
{
    private readonly ITestOutputHelper _output;
    private RedisClient? _client;
    private bool _redisAvailable;

    public PipelineTests(ITestOutputHelper output)
    {
        _output = output;
    }

    public async Task InitializeAsync()
    {
        try
        {
            _client = new RedisClient(TestRedis.HostPort);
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
        {
            await _client.DisposeAsync();
        }
    }

    private void SkipIfNoRedis()
    {
        if (!_redisAvailable)
            throw new SkipException("Redis server not available");
    }

    [Fact]
    public async Task Pipeline_QueueAndExecute_ReturnsAllResults()
    {
        SkipIfNoRedis();

        var key1 = $"pipeline:test1:{Guid.NewGuid()}";
        var key2 = $"pipeline:test2:{Guid.NewGuid()}";
        var key3 = $"pipeline:test3:{Guid.NewGuid()}";

        try
        {
            var pipeline = _client!.CreatePipeline();
            
            pipeline.Queue("SET", key1, "value1");
            pipeline.Queue("SET", key2, "value2");
            pipeline.Queue("SET", key3, "value3");
            pipeline.Queue("GET", key1);
            pipeline.Queue("GET", key2);
            pipeline.Queue("GET", key3);

            Assert.Equal(6, pipeline.Count);

            var results = await pipeline.ExecuteAsync();

            Assert.Equal(6, results.Length);
            Assert.True(results[0].IsOk);
            Assert.True(results[1].IsOk);
            Assert.True(results[2].IsOk);
            Assert.Equal("value1", results[3].AsString());
            Assert.Equal("value2", results[4].AsString());
            Assert.Equal("value3", results[5].AsString());
        }
        finally
        {
            await _client!.Keys.DelAsync(key1, key2, key3);
        }
    }

    [Fact]
    public async Task Pipeline_MultipleOperationTypes_WorksCorrectly()
    {
        SkipIfNoRedis();

        var stringKey = $"pipeline:string:{Guid.NewGuid()}";
        var listKey = $"pipeline:list:{Guid.NewGuid()}";
        var hashKey = $"pipeline:hash:{Guid.NewGuid()}";

        try
        {
            var pipeline = _client!.CreatePipeline();

            pipeline.Queue("SET", stringKey, "hello");
            pipeline.Queue("RPUSH", listKey, "a", "b", "c");
            pipeline.Queue("HSET", hashKey, "field1", "value1");
            pipeline.Queue("GET", stringKey);
            pipeline.Queue("LLEN", listKey);
            pipeline.Queue("HGET", hashKey, "field1");

            var results = await pipeline.ExecuteAsync();

            Assert.Equal(6, results.Length);
            Assert.True(results[0].IsOk);
            Assert.Equal(3, results[1].AsInteger());
            Assert.Equal(1, results[2].AsInteger());
            Assert.Equal("hello", results[3].AsString());
            Assert.Equal(3, results[4].AsInteger());
            Assert.Equal("value1", results[5].AsString());
        }
        finally
        {
            await _client!.Keys.DelAsync(stringKey, listKey, hashKey);
        }
    }

    [Fact]
    public async Task Pipeline_ExecuteTwice_ThrowsException()
    {
        SkipIfNoRedis();

        var pipeline = _client!.CreatePipeline();
        pipeline.Queue("PING");

        await pipeline.ExecuteAsync();

        await Assert.ThrowsAsync<InvalidOperationException>(() => pipeline.ExecuteAsync());
    }

    [Fact]
    public async Task Pipeline_QueueAfterExecute_ThrowsException()
    {
        SkipIfNoRedis();

        var pipeline = _client!.CreatePipeline();
        pipeline.Queue("PING");

        await pipeline.ExecuteAsync();

        Assert.Throws<InvalidOperationException>(() => pipeline.Queue("PING"));
    }

    [Fact]
    public async Task Pipeline_Empty_ReturnsEmptyArray()
    {
        SkipIfNoRedis();

        var pipeline = _client!.CreatePipeline();
        Assert.Equal(0, pipeline.Count);

        var results = await pipeline.ExecuteAsync();

        Assert.Empty(results);
    }

    [Fact]
    public async Task Pipeline_IncrementOperations_WorksCorrectly()
    {
        SkipIfNoRedis();

        var key = $"pipeline:counter:{Guid.NewGuid()}";

        try
        {
            var pipeline = _client!.CreatePipeline();

            pipeline.Queue("SET", key, "0");
            pipeline.Queue("INCR", key);
            pipeline.Queue("INCR", key);
            pipeline.Queue("INCR", key);
            pipeline.Queue("INCRBY", key, "10");
            pipeline.Queue("GET", key);

            var results = await pipeline.ExecuteAsync();

            Assert.Equal(6, results.Length);
            Assert.True(results[0].IsOk);
            Assert.Equal(1, results[1].AsInteger());
            Assert.Equal(2, results[2].AsInteger());
            Assert.Equal(3, results[3].AsInteger());
            Assert.Equal(13, results[4].AsInteger());
            Assert.Equal("13", results[5].AsString());
        }
        finally
        {
            await _client!.Keys.DelAsync(key);
        }
    }

    [Fact]
    public async Task Pipeline_LargeNumberOfCommands_WorksCorrectly()
    {
        SkipIfNoRedis();

        const int commandCount = 100;
        var keys = new string[commandCount];
        
        for (int i = 0; i < commandCount; i++)
        {
            keys[i] = $"pipeline:bulk:{Guid.NewGuid()}";
        }

        try
        {
            var pipeline = _client!.CreatePipeline();

            for (int i = 0; i < commandCount; i++)
            {
                pipeline.Queue("SET", keys[i], $"value{i}");
            }

            for (int i = 0; i < commandCount; i++)
            {
                pipeline.Queue("GET", keys[i]);
            }

            Assert.Equal(commandCount * 2, pipeline.Count);

            var results = await pipeline.ExecuteAsync();

            Assert.Equal(commandCount * 2, results.Length);

            for (int i = 0; i < commandCount; i++)
            {
                Assert.True(results[i].IsOk);
                Assert.Equal($"value{i}", results[commandCount + i].AsString());
            }
        }
        finally
        {
            await _client!.Keys.DelAsync(keys);
        }
    }
}
