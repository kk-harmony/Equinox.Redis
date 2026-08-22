using System;
using System.Collections.Generic;
using System.Threading.Tasks;
using Equinoctial.Redis.Commands;
using Xunit;

namespace Equinoctial.Redis.Tests;

/// <summary>
/// Deeper E2E coverage for command APIs beyond the smoke tests in RedisClientTests.
/// </summary>
public sealed class CommandSurfaceE2ETests : IAsyncLifetime
{
    private RedisClient? _client;
    private bool _redisAvailable;

    public async Task InitializeAsync()
    {
        try
        {
            _client = new RedisClient(TestRedis.HostPort);
            _redisAvailable = await _client.Server.PingAsync() == "PONG";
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
    public async Task Strings_MGet_MSet_GetDel_Work()
    {
        SkipIfNoRedis();
        var k1 = $"test:s:{Guid.NewGuid()}";
        var k2 = $"test:s:{Guid.NewGuid()}";
        try
        {
            await _client!.Strings.MSetAsync(new Dictionary<string, string> { [k1] = "a", [k2] = "b" });
            var values = await _client.Strings.MGetAsync(new[] { k1, k2, "missing" });
            Assert.Equal(new[] { "a", "b", null }, values);

            var deleted = await _client.Strings.GetDelAsync(k1);
            Assert.Equal("a", deleted);
            Assert.Null(await _client.Strings.GetAsync(k1));
        }
        finally
        {
            await _client!.Keys.DelAsync(k1, k2);
        }
    }

    [Fact]
    public async Task Lists_LMove_And_LPos_Work()
    {
        SkipIfNoRedis();
        var src = $"test:list:src:{Guid.NewGuid()}";
        var dst = $"test:list:dst:{Guid.NewGuid()}";
        try
        {
            await _client!.Lists.RPushAsync(src, "a", "b", "c");
            var moved = await _client.Lists.LMoveAsync(src, dst, ListSide.Left, ListSide.Right);
            Assert.Equal("a", moved);
            Assert.Equal(new[] { "a" }, await _client.Lists.LRangeAsync(dst, 0, -1));

            var pos = await _client.Lists.LPosAsync(src, "c");
            Assert.Equal(1, pos);
        }
        finally
        {
            await _client!.Keys.DelAsync(src, dst);
        }
    }

    [Fact]
    public async Task Sets_Algebra_Works()
    {
        SkipIfNoRedis();
        var a = $"test:set:a:{Guid.NewGuid()}";
        var b = $"test:set:b:{Guid.NewGuid()}";
        var dest = $"test:set:d:{Guid.NewGuid()}";
        try
        {
            await _client!.Sets.SAddAsync(a, "1", "2", "3");
            await _client.Sets.SAddAsync(b, "2", "3", "4");

            var inter = await _client.Sets.SInterAsync(new[] { a, b });
            Assert.Contains("2", inter);
            Assert.Contains("3", inter);

            await _client.Sets.SUnionStoreAsync(dest, new[] { a, b });
            Assert.Equal(4, await _client.Sets.SCardAsync(dest));
        }
        finally
        {
            await _client!.Keys.DelAsync(a, b, dest);
        }
    }

    [Fact]
    public async Task Hashes_Scan_And_Incr_Work()
    {
        SkipIfNoRedis();
        var key = $"test:hash:{Guid.NewGuid()}";
        try
        {
            await _client!.Hashes.HSetAsync(key, new Dictionary<string, string>
            {
                ["name"] = "ada",
                ["count"] = "1"
            });
            Assert.Equal(6, await _client.Hashes.HIncrByAsync(key, "count", 5));

            var (cursor, entries) = await _client.Hashes.HScanAsync(key, 0, count: 10);
            Assert.True(entries.Count >= 1 || cursor == 0);
        }
        finally
        {
            await _client!.Keys.DelAsync(key);
        }
    }

    [Fact]
    public async Task SortedSets_Pop_And_Store_Work()
    {
        SkipIfNoRedis();
        var z1 = $"test:z:1:{Guid.NewGuid()}";
        var z2 = $"test:z:2:{Guid.NewGuid()}";
        var dest = $"test:z:d:{Guid.NewGuid()}";
        try
        {
            await _client!.SortedSets.ZAddAsync(z1, (1.0, "a"), (2.0, "b"), (3.0, "c"));
            await _client.SortedSets.ZAddAsync(z2, (2.0, "b"), (4.0, "d"));

            var popped = await _client.SortedSets.Range.ZPopMinAsync(z1);
            Assert.Equal("a", popped[0].Member);

            await _client.SortedSets.Range.ZUnionStoreAsync(dest, new[] { z1, z2 });
            Assert.True(await _client.SortedSets.ZCardAsync(dest) >= 2);
        }
        finally
        {
            await _client!.Keys.DelAsync(z1, z2, dest);
        }
    }

    [Fact]
    public async Task Keys_Scan_Unlink_Type_Work()
    {
        SkipIfNoRedis();
        var key = $"test:keys:scan:{Guid.NewGuid()}";
        try
        {
            await _client!.Strings.SetAsync(key, "v");
            Assert.Equal("string", await _client.Keys.TypeAsync(key));

            var found = false;
            long cursor = 0;
            do
            {
                var (next, keys) = await _client.Keys.ScanAsync(cursor, pattern: "test:keys:scan:*", count: 100);
                cursor = next;
                if (Array.IndexOf(keys, key) >= 0)
                    found = true;
            } while (cursor != 0 && !found);

            Assert.True(found);
            Assert.Equal(1, await _client.Keys.UnlinkAsync(key));
        }
        finally
        {
            await _client!.Keys.DelAsync(key);
        }
    }

    [Fact]
    public async Task Server_Echo_Time_ClientName_Work()
    {
        SkipIfNoRedis();
        Assert.Equal("hello", await _client!.Server.EchoAsync("hello"));

        var (seconds, micros) = await _client.Server.TimeAsync();
        Assert.True(seconds > 0);
        Assert.True(micros >= 0);

        var name = $"equinoctial-e2e-{Guid.NewGuid():N}";
        await _client.Server.Client.SetNameAsync(name);
        Assert.Equal(name, await _client.Server.Client.GetNameAsync());
    }
}
