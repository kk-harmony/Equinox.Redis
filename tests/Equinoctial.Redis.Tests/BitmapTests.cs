using System;
using System.Threading.Tasks;
using Equinoctial.Redis.Commands;
using Xunit;

namespace Equinoctial.Redis.Tests;

public sealed class BitmapTests : IAsyncLifetime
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
    public async Task SetBit_And_GetBit_RoundTrips()
    {
        SkipIfNoRedis();
        var key = $"test:bitmap:{Guid.NewGuid()}";
        try
        {
            var previous = await _client!.Bitmaps.SetBitAsync(key, 7, true);
            Assert.Equal(0, previous);
            Assert.True(await _client.Bitmaps.GetBitAsync(key, 7));
            Assert.False(await _client.Bitmaps.GetBitAsync(key, 0));
        }
        finally
        {
            await _client!.Keys.DelAsync(key);
        }
    }

    [Fact]
    public async Task BitCount_ReturnsCorrectCount()
    {
        SkipIfNoRedis();
        var key = $"test:bitmap:{Guid.NewGuid()}";
        try
        {
            await _client!.Bitmaps.SetBitAsync(key, 0, true);
            await _client.Bitmaps.SetBitAsync(key, 1, true);
            await _client.Bitmaps.SetBitAsync(key, 8, true);
            Assert.Equal(3, await _client.Bitmaps.BitCountAsync(key));
        }
        finally
        {
            await _client!.Keys.DelAsync(key);
        }
    }

    [Fact]
    public async Task BitOp_Or_CombinesBits()
    {
        SkipIfNoRedis();
        var a = $"test:bit:a:{Guid.NewGuid()}";
        var b = $"test:bit:b:{Guid.NewGuid()}";
        var dest = $"test:bit:d:{Guid.NewGuid()}";
        try
        {
            await _client!.Bitmaps.SetBitAsync(a, 0, true);
            await _client.Bitmaps.SetBitAsync(b, 1, true);
            await _client.Bitmaps.BitOpAsync(BitOperation.Or, dest, a, b);
            Assert.True(await _client.Bitmaps.GetBitAsync(dest, 0));
            Assert.True(await _client.Bitmaps.GetBitAsync(dest, 1));
        }
        finally
        {
            await _client!.Keys.DelAsync(a, b, dest);
        }
    }

    [Fact]
    public async Task BitPos_FindsFirstSetBit()
    {
        SkipIfNoRedis();
        var key = $"test:bitmap:{Guid.NewGuid()}";
        try
        {
            await _client!.Bitmaps.SetBitAsync(key, 5, true);
            Assert.Equal(5, await _client.Bitmaps.BitPosAsync(key, true));
        }
        finally
        {
            await _client!.Keys.DelAsync(key);
        }
    }

    [Fact]
    public async Task BitField_SetAndGet()
    {
        SkipIfNoRedis();
        var key = $"test:bitfield:{Guid.NewGuid()}";
        try
        {
            var results = await _client!.Bitmaps.BitFieldAsync(key, new[]
            {
                BitFieldOperation.Set("u8", 0, 100),
                BitFieldOperation.Get("u8", 0)
            });

            Assert.Equal(2, results.Length);
            Assert.Equal(100, results[1]);
        }
        finally
        {
            await _client!.Keys.DelAsync(key);
        }
    }
}
