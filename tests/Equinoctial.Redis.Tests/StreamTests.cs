using System;
using System.Collections.Generic;
using System.Threading.Tasks;
using Xunit;

namespace Equinoctial.Redis.Tests;

public sealed class StreamTests : IAsyncLifetime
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
    public async Task XAdd_XLen_XRange_RoundTrips()
    {
        SkipIfNoRedis();
        var key = $"test:stream:{Guid.NewGuid()}";
        try
        {
            var id = await _client!.Streams.XAddAsync(key, new Dictionary<string, string>
            {
                ["temp"] = "36.5",
                ["sensor"] = "a1"
            });
            Assert.False(string.IsNullOrEmpty(id));
            Assert.Equal(1, await _client.Streams.XLenAsync(key));

            var entries = await _client.Streams.XRangeAsync(key, "-", "+");
            Assert.Single(entries);
            Assert.Equal(id, entries[0].Id);
            Assert.Equal("36.5", entries[0].Fields["temp"]);
        }
        finally
        {
            await _client!.Keys.DelAsync(key);
        }
    }

    [Fact]
    public async Task XRead_ReturnsNewEntries()
    {
        SkipIfNoRedis();
        var key = $"test:stream:{Guid.NewGuid()}";
        try
        {
            var id = await _client!.Streams.XAddAsync(key, new Dictionary<string, string> { ["v"] = "1" });
            var result = await _client.Streams.XReadAsync(new[] { key }, new[] { "0-0" }, count: 10);
            Assert.NotNull(result);
            Assert.NotEmpty(result!);
            Assert.Contains(result[0], e => e.Id == id);
        }
        finally
        {
            await _client!.Keys.DelAsync(key);
        }
    }

    [Fact]
    public async Task XDel_And_XTrim_Work()
    {
        SkipIfNoRedis();
        var key = $"test:stream:{Guid.NewGuid()}";
        try
        {
            var id1 = await _client!.Streams.XAddAsync(key, new Dictionary<string, string> { ["n"] = "1" });
            await _client.Streams.XAddAsync(key, new Dictionary<string, string> { ["n"] = "2" });
            await _client.Streams.XAddAsync(key, new Dictionary<string, string> { ["n"] = "3" });

            Assert.Equal(1, await _client.Streams.XDelAsync(key, id1));
            var trimmed = await _client.Streams.XTrimAsync(key, maxLen: 1, approximate: false);
            Assert.True(trimmed >= 1);
            Assert.Equal(1, await _client.Streams.XLenAsync(key));
        }
        finally
        {
            await _client!.Keys.DelAsync(key);
        }
    }

    [Fact]
    public async Task ConsumerGroup_ReadAckPending_Works()
    {
        SkipIfNoRedis();
        var key = $"test:stream:cg:{Guid.NewGuid()}";
        var group = "g1";
        try
        {
            await _client!.Streams.Consumers.CreateGroupAsync(key, group, id: "0", mkStream: true);
            var id = await _client.Streams.XAddAsync(key, new Dictionary<string, string> { ["msg"] = "hello" });

            var read = await _client.Streams.Consumers.ReadGroupAsync(
                group, "c1", new[] { key }, new[] { ">" }, count: 10);
            Assert.NotNull(read);
            Assert.NotEmpty(read!.Entries);
            Assert.Equal(id, read.Entries[0].Id);

            var pending = await _client.Streams.Consumers.GetPendingAsync(key, group);
            Assert.True(pending.Count >= 1);

            Assert.Equal(1, await _client.Streams.Consumers.AckAsync(key, group, id));
            pending = await _client.Streams.Consumers.GetPendingAsync(key, group);
            Assert.Equal(0, pending.Count);

            var groups = await _client.Streams.Consumers.GetGroupsInfoAsync(key);
            Assert.NotNull(groups);
            Assert.NotEmpty(groups!);
        }
        finally
        {
            try { await _client!.Streams.Consumers.DestroyGroupAsync(key, group); } catch { /* ignore */ }
            await _client!.Keys.DelAsync(key);
        }
    }

    [Fact]
    public async Task ConsumerGroup_Claim_TransfersPending()
    {
        SkipIfNoRedis();
        var key = $"test:stream:claim:{Guid.NewGuid()}";
        var group = "g-claim";
        try
        {
            await _client!.Streams.Consumers.CreateGroupAsync(key, group, id: "0", mkStream: true);
            var id = await _client.Streams.XAddAsync(key, new Dictionary<string, string> { ["msg"] = "claim-me" });

            await _client.Streams.Consumers.ReadGroupAsync(group, "c1", new[] { key }, new[] { ">" }, count: 1);
            var claimed = await _client.Streams.Consumers.ClaimAsync(key, group, "c2", minIdleTimeMs: 0, new[] { id });
            Assert.NotEmpty(claimed);
            Assert.Equal(id, claimed[0].Id);
            Assert.Equal(1, await _client.Streams.Consumers.AckAsync(key, group, id));
        }
        finally
        {
            try { await _client!.Streams.Consumers.DestroyGroupAsync(key, group); } catch { /* ignore */ }
            await _client!.Keys.DelAsync(key);
        }
    }

    [Fact]
    public async Task XInfoStream_ReturnsMetadata()
    {
        SkipIfNoRedis();
        var key = $"test:stream:info:{Guid.NewGuid()}";
        try
        {
            await _client!.Streams.XAddAsync(key, new Dictionary<string, string> { ["a"] = "b" });
            var info = await _client.Streams.XInfoStreamAsync(key);
            Assert.NotEmpty(info);
            Assert.True(info.ContainsKey("length") || info.ContainsKey("Length"));
        }
        finally
        {
            await _client!.Keys.DelAsync(key);
        }
    }
}
