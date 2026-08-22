using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Equinoctial.Redis;
using Equinoctial.Redis.Connection;
using Equinoctial.Redis.Protocol;
using Xunit;
using Xunit.Abstractions;

namespace Equinoctial.Redis.Tests;

/// <summary>
/// Unit tests for the Redis client.
/// Note: These tests require a running Redis server (default localhost:6380; override with REDIS_PORT).
/// </summary>
public class RedisClientTests : IAsyncLifetime
{
    private RedisClient? _client;

    public async Task InitializeAsync()
    {
        try
        {
            _client = await RedisClient.ConnectAsync(TestRedis.ConnectionString());
        }
        catch (Exception)
        {
            // Redis server not available, tests will be skipped
            _client = null;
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
        if (_client == null)
        {
            throw new SkipException("Redis server not available");
        }
    }

    [Fact]
    public async Task Ping_ReturnsValidResponse()
    {
        SkipIfNoRedis();
        
        var result = await _client!.PingAsync();
        
        Assert.Equal("PONG", result);
    }

    [Fact]
    public async Task Strings_SetAndGet_WorksCorrectly()
    {
        SkipIfNoRedis();
        
        var key = $"test:string:{Guid.NewGuid()}";
        var value = "Hello, Redis!";

        var setResult = await _client!.Strings.SetAsync(key, value);
        Assert.True(setResult);

        var getResult = await _client.Strings.GetAsync(key);
        Assert.Equal(value, getResult);

        await _client.Keys.DelAsync(key);
    }

    [Fact]
    public async Task Strings_SetWithExpiry_ExpiresKey()
    {
        SkipIfNoRedis();
        
        var key = $"test:expiry:{Guid.NewGuid()}";
        var value = "Temporary";

        await _client!.Strings.SetAsync(key, value, TimeSpan.FromSeconds(10));

        var ttl = await _client.Keys.TtlAsync(key);
        Assert.True(ttl > 0 && ttl <= 10);

        await _client.Keys.DelAsync(key);
    }

    [Fact]
    public async Task Strings_IncrDecr_WorksCorrectly()
    {
        SkipIfNoRedis();
        
        var key = $"test:counter:{Guid.NewGuid()}";

        var incr1 = await _client!.Strings.IncrAsync(key);
        Assert.Equal(1, incr1);

        var incr2 = await _client.Strings.IncrByAsync(key, 5);
        Assert.Equal(6, incr2);

        var decr = await _client.Strings.DecrAsync(key);
        Assert.Equal(5, decr);

        await _client.Keys.DelAsync(key);
    }

    [Fact]
    public async Task Lists_PushAndPop_WorksCorrectly()
    {
        SkipIfNoRedis();
        
        var key = $"test:list:{Guid.NewGuid()}";

        await _client!.Lists.RPushAsync(key, "a", "b", "c");
        
        var len = await _client.Lists.LLenAsync(key);
        Assert.Equal(3, len);

        var first = await _client.Lists.LPopAsync(key);
        Assert.Equal("a", first);

        var last = await _client.Lists.RPopAsync(key);
        Assert.Equal("c", last);

        await _client.Keys.DelAsync(key);
    }

    [Fact]
    public async Task Lists_Range_ReturnsCorrectElements()
    {
        SkipIfNoRedis();
        
        var key = $"test:list:range:{Guid.NewGuid()}";

        await _client!.Lists.RPushAsync(key, "1", "2", "3", "4", "5");
        
        var range = await _client.Lists.LRangeAsync(key, 1, 3);
        Assert.Equal(new[] { "2", "3", "4" }, range);

        await _client.Keys.DelAsync(key);
    }

    [Fact]
    public async Task Sets_AddAndMembers_WorksCorrectly()
    {
        SkipIfNoRedis();
        
        var key = $"test:set:{Guid.NewGuid()}";

        await _client!.Sets.SAddAsync(key, "a", "b", "c");
        
        var card = await _client.Sets.SCardAsync(key);
        Assert.Equal(3, card);

        var isMember = await _client.Sets.SIsMemberAsync(key, "b");
        Assert.True(isMember);

        await _client.Keys.DelAsync(key);
    }

    [Fact]
    public async Task Hashes_SetAndGet_WorksCorrectly()
    {
        SkipIfNoRedis();
        
        var key = $"test:hash:{Guid.NewGuid()}";

        await _client!.Hashes.HSetAsync(key, "field1", "value1");
        await _client.Hashes.HSetAsync(key, new Dictionary<string, string>
        {
            { "field2", "value2" },
            { "field3", "value3" }
        });

        var value1 = await _client.Hashes.HGetAsync(key, "field1");
        Assert.Equal("value1", value1);

        var all = await _client.Hashes.HGetAllAsync(key);
        Assert.Equal(3, all.Count);

        await _client.Keys.DelAsync(key);
    }

    [Fact]
    public async Task SortedSets_AddAndRange_WorksCorrectly()
    {
        SkipIfNoRedis();
        
        var key = $"test:zset:{Guid.NewGuid()}";

        await _client!.SortedSets.ZAddAsync(key,
            (1.0, "one"),
            (2.0, "two"),
            (3.0, "three"));

        var card = await _client.SortedSets.ZCardAsync(key);
        Assert.Equal(3, card);

        var range = await _client.SortedSets.ZRangeAsync(key, 0, -1);
        Assert.Equal(new[] { "one", "two", "three" }, range);

        var score = await _client.SortedSets.ZScoreAsync(key, "two");
        Assert.Equal(2.0, score);

        await _client.Keys.DelAsync(key);
    }

    [Fact]
    public async Task Keys_ExistsAndDelete_WorksCorrectly()
    {
        SkipIfNoRedis();
        
        var key = $"test:exists:{Guid.NewGuid()}";

        await _client!.Strings.SetAsync(key, "value");

        var exists = await _client.Keys.ExistsAsync(key);
        Assert.Equal(1, exists);

        var deleted = await _client.Keys.DelAsync(key);
        Assert.Equal(1, deleted);

        exists = await _client.Keys.ExistsAsync(key);
        Assert.Equal(0, exists);
    }

    [Fact]
    public async Task Keys_Rename_WorksCorrectly()
    {
        SkipIfNoRedis();
        
        var key1 = $"test:rename1:{Guid.NewGuid()}";
        var key2 = $"test:rename2:{Guid.NewGuid()}";

        await _client!.Strings.SetAsync(key1, "value");

        var renamed = await _client.Keys.RenameAsync(key1, key2);
        Assert.True(renamed);

        var value = await _client.Strings.GetAsync(key2);
        Assert.Equal("value", value);

        await _client.Keys.DelAsync(key2);
    }

    [Fact]
    public async Task Server_DbSize_ReturnsValue()
    {
        SkipIfNoRedis();
        
        var size = await _client!.Server.DbSizeAsync();
        
        Assert.True(size >= 0);
    }

    [Fact]
    public async Task Server_Info_ReturnsServerInfo()
    {
        SkipIfNoRedis();
        
        var info = await _client!.Server.InfoAsync("server");
        
        Assert.NotEmpty(info);
        Assert.Contains("redis_version", info);
    }

    [Fact]
    public void ConnectionSettings_Parse_WorksCorrectly()
    {
        var settings = ConnectionSettings.Parse("host=myserver;port=6380;password=secret;database=5;maxpoolsize=20");

        Assert.Equal("myserver", settings.Host);
        Assert.Equal(6380, settings.Port);
        Assert.Equal("secret", settings.Password);
        Assert.Equal(5, settings.Database);
        Assert.Equal(20, settings.MaxPoolSize);
    }

    [Fact]
    public void RespWriter_BuildCommand_FormatsCorrectly()
    {
        using var writer = new RespWriter();
        var command = writer.BuildCommand("SET", "key", "value");

        // Expected: *3\r\n$3\r\nSET\r\n$3\r\nkey\r\n$5\r\nvalue\r\n
        var expected = "*3\r\n$3\r\nSET\r\n$3\r\nkey\r\n$5\r\nvalue\r\n";
        var actual = System.Text.Encoding.UTF8.GetString(command);
        
        Assert.Equal(expected, actual);
    }

    [Fact]
    public async Task Parallel_Operations_WorkCorrectly()
    {
        SkipIfNoRedis();
        
        var tasks = new List<Task>();
        var keyPrefix = $"test:parallel:{Guid.NewGuid()}";

        for (var i = 0; i < 100; i++)
        {
            var key = $"{keyPrefix}:{i}";
            var value = $"value{i}";
            tasks.Add(_client!.Strings.SetAsync(key, value).AsTask());
        }

        await Task.WhenAll(tasks);

        // Verify a few values
        var result0 = await _client!.Strings.GetAsync($"{keyPrefix}:0");
        Assert.Equal("value0", result0);

        var result50 = await _client.Strings.GetAsync($"{keyPrefix}:50");
        Assert.Equal("value50", result50);

        // Cleanup
        for (var i = 0; i < 100; i++)
        {
            await _client.Keys.DelAsync($"{keyPrefix}:{i}");
        }
    }
}

/// <summary>
/// Exception to skip tests.
/// </summary>
public class SkipException : Exception
{
    public SkipException(string message) : base(message) { }
}

/// <summary>
/// Performance tests for the Redis client.
/// </summary>
public class RedisPerformanceTests : IAsyncLifetime
{
    private readonly ITestOutputHelper _output;
    private RedisClient? _client;

    public RedisPerformanceTests(ITestOutputHelper output)
    {
        _output = output;
    }

    public async Task InitializeAsync()
    {
        try
        {
            // Use a larger pool for performance tests
            _client = await RedisClient.ConnectAsync(TestRedis.ConnectionString("maxpoolsize=50"));
        }
        catch (Exception)
        {
            _client = null;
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
        if (_client == null)
        {
            throw new SkipException("Redis server not available");
        }
    }

    [Fact]
    public async Task Performance_1000_Sequential_Operations()
    {
        SkipIfNoRedis();
        
        const int operationCount = 1000;
        var keyPrefix = $"perf:seq:{Guid.NewGuid()}";

        var sw = Stopwatch.StartNew();
        
        for (var i = 0; i < operationCount; i++)
        {
            await _client!.Strings.SetAsync($"{keyPrefix}:{i}", $"value{i}");
        }
        
        sw.Stop();
        
        var opsPerSecond = operationCount / sw.Elapsed.TotalSeconds;
        _output.WriteLine($"Sequential SET: {operationCount} operations in {sw.ElapsedMilliseconds}ms");
        _output.WriteLine($"Throughput: {opsPerSecond:N0} ops/sec");
        _output.WriteLine($"Average latency: {sw.Elapsed.TotalMilliseconds / operationCount:F3}ms");

        // Cleanup
        for (var i = 0; i < operationCount; i++)
        {
            await _client!.Keys.DelAsync($"{keyPrefix}:{i}");
        }

        Assert.True(opsPerSecond > 100, $"Expected at least 100 ops/sec, got {opsPerSecond:N0}");
    }

    [Fact]
    public async Task Performance_10000_Parallel_SET_Operations()
    {
        SkipIfNoRedis();
        
        const int operationCount = 10000;
        var keyPrefix = $"perf:parallel:set:{Guid.NewGuid()}";
        var tasks = new Task[operationCount];

        var sw = Stopwatch.StartNew();
        
        for (var i = 0; i < operationCount; i++)
        {
            var key = $"{keyPrefix}:{i}";
            var value = $"value{i}";
            tasks[i] = _client!.Strings.SetAsync(key, value).AsTask();
        }
        
        await Task.WhenAll(tasks);
        sw.Stop();

        var opsPerSecond = operationCount / sw.Elapsed.TotalSeconds;
        _output.WriteLine($"Parallel SET: {operationCount} operations in {sw.ElapsedMilliseconds}ms");
        _output.WriteLine($"Throughput: {opsPerSecond:N0} ops/sec");

        // Verify some random values
        var random = new Random();
        for (var i = 0; i < 10; i++)
        {
            var idx = random.Next(operationCount);
            var result = await _client!.Strings.GetAsync($"{keyPrefix}:{idx}");
            Assert.Equal($"value{idx}", result);
        }

        // Cleanup using parallel delete
        var deleteTasks = new Task[operationCount];
        for (var i = 0; i < operationCount; i++)
        {
            deleteTasks[i] = _client!.Keys.DelAsync($"{keyPrefix}:{i}");
        }
        await Task.WhenAll(deleteTasks);

        Assert.True(opsPerSecond > 1000, $"Expected at least 1000 ops/sec, got {opsPerSecond:N0}");
    }

    [Fact]
    public async Task Performance_10000_Parallel_GET_Operations()
    {
        SkipIfNoRedis();
        
        const int operationCount = 10000;
        var keyPrefix = $"perf:parallel:get:{Guid.NewGuid()}";

        // Setup: Create all keys first
        var setupTasks = new Task[operationCount];
        for (var i = 0; i < operationCount; i++)
        {
            setupTasks[i] = _client!.Strings.SetAsync($"{keyPrefix}:{i}", $"value{i}").AsTask();
        }
        await Task.WhenAll(setupTasks);

        // Measure GET performance
        var getTasks = new Task<string?>[operationCount];
        var sw = Stopwatch.StartNew();
        
        for (var i = 0; i < operationCount; i++)
        {
            getTasks[i] = _client!.Strings.GetAsync($"{keyPrefix}:{i}").AsTask();
        }
        
        var results = await Task.WhenAll(getTasks);
        sw.Stop();

        var opsPerSecond = operationCount / sw.Elapsed.TotalSeconds;
        _output.WriteLine($"Parallel GET: {operationCount} operations in {sw.ElapsedMilliseconds}ms");
        _output.WriteLine($"Throughput: {opsPerSecond:N0} ops/sec");

        // Verify results
        for (var i = 0; i < 100; i++)
        {
            Assert.Equal($"value{i}", results[i]);
        }

        // Cleanup
        var deleteTasks = new Task[operationCount];
        for (var i = 0; i < operationCount; i++)
        {
            deleteTasks[i] = _client!.Keys.DelAsync($"{keyPrefix}:{i}");
        }
        await Task.WhenAll(deleteTasks);

        Assert.True(opsPerSecond > 1000, $"Expected at least 1000 ops/sec, got {opsPerSecond:N0}");
    }

    [Fact]
    public async Task Performance_Mixed_ReadWrite_Operations()
    {
        SkipIfNoRedis();
        
        const int operationCount = 5000;
        var keyPrefix = $"perf:mixed:{Guid.NewGuid()}";
        var random = new Random(42); // Fixed seed for reproducibility

        // Pre-populate some keys
        var setupTasks = new Task[operationCount / 2];
        for (var i = 0; i < operationCount / 2; i++)
        {
            setupTasks[i] = _client!.Strings.SetAsync($"{keyPrefix}:{i}", $"initial{i}").AsTask();
        }
        await Task.WhenAll(setupTasks);

        // Mixed operations: 50% reads, 50% writes
        var tasks = new List<Task>();
        var sw = Stopwatch.StartNew();
        
        for (var i = 0; i < operationCount; i++)
        {
            if (random.Next(2) == 0)
            {
                // Read
                var idx = random.Next(operationCount / 2);
                tasks.Add(_client!.Strings.GetAsync($"{keyPrefix}:{idx}").AsTask());
            }
            else
            {
                // Write
                var idx = random.Next(operationCount);
                tasks.Add(_client!.Strings.SetAsync($"{keyPrefix}:{idx}", $"updated{i}").AsTask());
            }
        }
        
        await Task.WhenAll(tasks);
        sw.Stop();

        var opsPerSecond = operationCount / sw.Elapsed.TotalSeconds;
        _output.WriteLine($"Mixed Read/Write: {operationCount} operations in {sw.ElapsedMilliseconds}ms");
        _output.WriteLine($"Throughput: {opsPerSecond:N0} ops/sec");

        // Cleanup
        var keys = await _client!.Keys.KeysAsync($"{keyPrefix}:*");
        foreach (var key in keys)
        {
            await _client.Keys.DelAsync(key);
        }

        Assert.True(opsPerSecond > 1000, $"Expected at least 1000 ops/sec, got {opsPerSecond:N0}");
    }

    [Fact]
    public async Task Performance_High_Concurrency_100_Parallel_Clients()
    {
        SkipIfNoRedis();
        
        const int clientCount = 100;
        const int operationsPerClient = 100;
        var keyPrefix = $"perf:concurrent:{Guid.NewGuid()}";
        var completedOperations = new ConcurrentBag<long>();

        var sw = Stopwatch.StartNew();
        
        var clientTasks = Enumerable.Range(0, clientCount).Select(async clientId =>
        {
            var clientSw = Stopwatch.StartNew();
            
            for (var i = 0; i < operationsPerClient; i++)
            {
                var key = $"{keyPrefix}:{clientId}:{i}";
                await _client!.Strings.SetAsync(key, $"client{clientId}-value{i}");
                var result = await _client.Strings.GetAsync(key);
                Assert.Equal($"client{clientId}-value{i}", result);
            }
            
            clientSw.Stop();
            completedOperations.Add(clientSw.ElapsedMilliseconds);
        });

        await Task.WhenAll(clientTasks);
        sw.Stop();

        var totalOperations = clientCount * operationsPerClient * 2; // SET + GET
        var opsPerSecond = totalOperations / sw.Elapsed.TotalSeconds;
        var avgClientTime = completedOperations.Average();
        var maxClientTime = completedOperations.Max();
        var minClientTime = completedOperations.Min();

        _output.WriteLine($"High Concurrency Test: {clientCount} clients x {operationsPerClient} ops each");
        _output.WriteLine($"Total operations: {totalOperations} (SET + GET pairs)");
        _output.WriteLine($"Total time: {sw.ElapsedMilliseconds}ms");
        _output.WriteLine($"Throughput: {opsPerSecond:N0} ops/sec");
        _output.WriteLine($"Client times - Avg: {avgClientTime:F0}ms, Min: {minClientTime}ms, Max: {maxClientTime}ms");

        // Cleanup
        var deleteTasks = new List<Task>();
        for (var clientId = 0; clientId < clientCount; clientId++)
        {
            for (var i = 0; i < operationsPerClient; i++)
            {
                deleteTasks.Add(_client!.Keys.DelAsync($"{keyPrefix}:{clientId}:{i}"));
            }
        }
        await Task.WhenAll(deleteTasks);

        Assert.True(opsPerSecond > 500, $"Expected at least 500 ops/sec, got {opsPerSecond:N0}");
    }

    [Fact]
    public async Task Performance_INCR_Counter_Contention()
    {
        SkipIfNoRedis();
        
        const int concurrentWorkers = 50;
        const int incrementsPerWorker = 200;
        var counterKey = $"perf:counter:{Guid.NewGuid()}";

        await _client!.Strings.SetAsync(counterKey, "0");

        var sw = Stopwatch.StartNew();
        
        var tasks = Enumerable.Range(0, concurrentWorkers).Select(async _ =>
        {
            for (var i = 0; i < incrementsPerWorker; i++)
            {
                await _client!.Strings.IncrAsync(counterKey);
            }
        });

        await Task.WhenAll(tasks);
        sw.Stop();

        var finalValue = await _client!.Strings.GetAsync(counterKey);
        var expectedValue = concurrentWorkers * incrementsPerWorker;
        var totalOperations = expectedValue;
        var opsPerSecond = totalOperations / sw.Elapsed.TotalSeconds;

        _output.WriteLine($"Counter Contention: {concurrentWorkers} workers x {incrementsPerWorker} increments");
        _output.WriteLine($"Total increments: {totalOperations}");
        _output.WriteLine($"Final counter value: {finalValue}");
        _output.WriteLine($"Time: {sw.ElapsedMilliseconds}ms");
        _output.WriteLine($"Throughput: {opsPerSecond:N0} ops/sec");

        await _client.Keys.DelAsync(counterKey);

        Assert.Equal(expectedValue.ToString(), finalValue);
        Assert.True(opsPerSecond > 500, $"Expected at least 500 ops/sec, got {opsPerSecond:N0}");
    }

    [Fact]
    public async Task Performance_Large_Value_Operations()
    {
        SkipIfNoRedis();
        
        const int operationCount = 100;
        const int valueSizeKb = 100; // 100KB values
        var keyPrefix = $"perf:large:{Guid.NewGuid()}";
        var largeValue = new string('x', valueSizeKb * 1024);

        var sw = Stopwatch.StartNew();
        
        var setTasks = new Task[operationCount];
        for (var i = 0; i < operationCount; i++)
        {
            setTasks[i] = _client!.Strings.SetAsync($"{keyPrefix}:{i}", largeValue).AsTask();
        }
        await Task.WhenAll(setTasks);
        
        var setTime = sw.ElapsedMilliseconds;
        sw.Restart();

        var getTasks = new Task<string?>[operationCount];
        for (var i = 0; i < operationCount; i++)
        {
            getTasks[i] = _client!.Strings.GetAsync($"{keyPrefix}:{i}").AsTask();
        }
        var results = await Task.WhenAll(getTasks);
        
        sw.Stop();

        var totalDataMb = (operationCount * valueSizeKb * 2) / 1024.0; // SET + GET
        var throughputMbps = totalDataMb / sw.Elapsed.TotalSeconds;

        _output.WriteLine($"Large Value Test: {operationCount} operations x {valueSizeKb}KB each");
        _output.WriteLine($"SET time: {setTime}ms");
        _output.WriteLine($"GET time: {sw.ElapsedMilliseconds}ms");
        _output.WriteLine($"Total data transferred: {totalDataMb:F1}MB");
        _output.WriteLine($"Throughput: {throughputMbps:F1} MB/sec");

        // Verify
        Assert.All(results, r => Assert.Equal(largeValue.Length, r?.Length));

        // Cleanup
        var deleteTasks = new Task[operationCount];
        for (var i = 0; i < operationCount; i++)
        {
            deleteTasks[i] = _client!.Keys.DelAsync($"{keyPrefix}:{i}");
        }
        await Task.WhenAll(deleteTasks);
    }

    [Fact]
    public async Task Performance_Hash_Operations_Bulk()
    {
        SkipIfNoRedis();
        
        const int hashCount = 100;
        const int fieldsPerHash = 50;
        var keyPrefix = $"perf:hash:{Guid.NewGuid()}";

        // Create hash data
        var hashData = new Dictionary<string, string>();
        for (var i = 0; i < fieldsPerHash; i++)
        {
            hashData[$"field{i}"] = $"value{i}";
        }

        var sw = Stopwatch.StartNew();
        
        // Set all hashes
        var setTasks = new Task[hashCount];
        for (var i = 0; i < hashCount; i++)
        {
            setTasks[i] = _client!.Hashes.HSetAsync($"{keyPrefix}:{i}", hashData);
        }
        await Task.WhenAll(setTasks);
        
        var setTime = sw.ElapsedMilliseconds;
        sw.Restart();

        // Get all hashes
        var getTasks = new Task<Dictionary<string, string>>[hashCount];
        for (var i = 0; i < hashCount; i++)
        {
            getTasks[i] = _client!.Hashes.HGetAllAsync($"{keyPrefix}:{i}");
        }
        var results = await Task.WhenAll(getTasks);
        
        sw.Stop();

        var totalOperations = hashCount * 2;
        var totalFields = hashCount * fieldsPerHash * 2;
        var opsPerSecond = totalOperations / (setTime + sw.ElapsedMilliseconds) * 1000.0;

        _output.WriteLine($"Hash Operations: {hashCount} hashes x {fieldsPerHash} fields");
        _output.WriteLine($"HSET time: {setTime}ms");
        _output.WriteLine($"HGETALL time: {sw.ElapsedMilliseconds}ms");
        _output.WriteLine($"Total field operations: {totalFields}");
        _output.WriteLine($"Hash ops/sec: {opsPerSecond:N0}");

        // Verify
        Assert.All(results, r => Assert.Equal(fieldsPerHash, r.Count));

        // Cleanup
        var deleteTasks = new Task[hashCount];
        for (var i = 0; i < hashCount; i++)
        {
            deleteTasks[i] = _client!.Keys.DelAsync($"{keyPrefix}:{i}");
        }
        await Task.WhenAll(deleteTasks);
    }

    [Fact]
    public async Task Performance_List_Operations_Bulk()
    {
        SkipIfNoRedis();
        
        const int listCount = 100;
        const int itemsPerList = 100;
        var keyPrefix = $"perf:list:{Guid.NewGuid()}";
        var items = Enumerable.Range(0, itemsPerList).Select(i => $"item{i}").ToArray();

        var sw = Stopwatch.StartNew();
        
        // Push to all lists
        var pushTasks = new Task[listCount];
        for (var i = 0; i < listCount; i++)
        {
            pushTasks[i] = _client!.Lists.RPushAsync($"{keyPrefix}:{i}", items);
        }
        await Task.WhenAll(pushTasks);
        
        var pushTime = sw.ElapsedMilliseconds;
        sw.Restart();

        // Get range from all lists
        var rangeTasks = new Task<string[]>[listCount];
        for (var i = 0; i < listCount; i++)
        {
            rangeTasks[i] = _client!.Lists.LRangeAsync($"{keyPrefix}:{i}", 0, -1);
        }
        var results = await Task.WhenAll(rangeTasks);
        
        sw.Stop();

        var totalItems = listCount * itemsPerList;
        _output.WriteLine($"List Operations: {listCount} lists x {itemsPerList} items");
        _output.WriteLine($"RPUSH time: {pushTime}ms");
        _output.WriteLine($"LRANGE time: {sw.ElapsedMilliseconds}ms");
        _output.WriteLine($"Total items: {totalItems}");

        // Verify
        Assert.All(results, r => Assert.Equal(itemsPerList, r.Length));

        // Cleanup
        var deleteTasks = new Task[listCount];
        for (var i = 0; i < listCount; i++)
        {
            deleteTasks[i] = _client!.Keys.DelAsync($"{keyPrefix}:{i}");
        }
        await Task.WhenAll(deleteTasks);
    }

    [Fact]
    public async Task Performance_Connection_Pool_Stress()
    {
        SkipIfNoRedis();
        
        const int burstCount = 10;
        const int operationsPerBurst = 1000;
        var keyPrefix = $"perf:burst:{Guid.NewGuid()}";
        var burstTimes = new List<long>();

        for (var burst = 0; burst < burstCount; burst++)
        {
            var tasks = new Task[operationsPerBurst];
            var sw = Stopwatch.StartNew();
            
            for (var i = 0; i < operationsPerBurst; i++)
            {
                var key = $"{keyPrefix}:{burst}:{i}";
                tasks[i] = _client!.Strings.SetAsync(key, $"burst{burst}-value{i}").AsTask();
            }
            
            await Task.WhenAll(tasks);
            sw.Stop();
            burstTimes.Add(sw.ElapsedMilliseconds);
            
            // Small delay between bursts
            await Task.Delay(50);
        }

        var totalOperations = burstCount * operationsPerBurst;
        var totalTime = burstTimes.Sum();
        var avgBurstTime = burstTimes.Average();
        var opsPerSecond = totalOperations / (totalTime / 1000.0);

        _output.WriteLine($"Connection Pool Stress: {burstCount} bursts x {operationsPerBurst} ops");
        _output.WriteLine($"Burst times (ms): {string.Join(", ", burstTimes)}");
        _output.WriteLine($"Average burst time: {avgBurstTime:F0}ms");
        _output.WriteLine($"Total time: {totalTime}ms");
        _output.WriteLine($"Overall throughput: {opsPerSecond:N0} ops/sec");

        // Cleanup
        var deleteTasks = new List<Task>();
        for (var burst = 0; burst < burstCount; burst++)
        {
            for (var i = 0; i < operationsPerBurst; i++)
            {
                deleteTasks.Add(_client!.Keys.DelAsync($"{keyPrefix}:{burst}:{i}"));
            }
        }
        await Task.WhenAll(deleteTasks);

        // Check that performance doesn't degrade significantly across bursts
        var firstBurst = burstTimes.First();
        var lastBurst = burstTimes.Last();
        var degradation = (lastBurst - firstBurst) / (double)firstBurst * 100;
        _output.WriteLine($"Performance degradation: {degradation:F1}%");
        
        Assert.True(opsPerSecond > 500, $"Expected at least 500 ops/sec, got {opsPerSecond:N0}");
    }
}
