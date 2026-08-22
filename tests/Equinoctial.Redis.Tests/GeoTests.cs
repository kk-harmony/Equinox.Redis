using System;
using System.Threading.Tasks;
using Equinoctial.Redis.Commands;
using Xunit;

namespace Equinoctial.Redis.Tests;

public sealed class GeoTests : IAsyncLifetime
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
    public async Task Add_And_Pos_RoundTrips()
    {
        SkipIfNoRedis();
        var key = $"test:geo:{Guid.NewGuid()}";
        try
        {
            var added = await _client!.Geo.AddAsync(key,
                new GeoEntry(13.361389, 38.115556, "Palermo"),
                new GeoEntry(15.087269, 37.502669, "Catania"));
            Assert.Equal(2, added);

            var positions = await _client.Geo.PosAsync(key, "Palermo", "Catania", "Missing");
            Assert.NotNull(positions[0]);
            Assert.NotNull(positions[1]);
            Assert.Null(positions[2]);
            Assert.Equal(13.361389, positions[0]!.Value.Longitude, 4);
        }
        finally
        {
            await _client!.Keys.DelAsync(key);
        }
    }

    [Fact]
    public async Task Dist_ReturnsDistanceBetweenMembers()
    {
        SkipIfNoRedis();
        var key = $"test:geo:{Guid.NewGuid()}";
        try
        {
            await _client!.Geo.AddAsync(key,
                new GeoEntry(13.361389, 38.115556, "Palermo"),
                new GeoEntry(15.087269, 37.502669, "Catania"));

            var dist = await _client.Geo.DistAsync(key, "Palermo", "Catania", GeoUnit.Kilometers);
            Assert.NotNull(dist);
            Assert.InRange(dist!.Value, 100, 200);
        }
        finally
        {
            await _client!.Keys.DelAsync(key);
        }
    }

    [Fact]
    public async Task Hash_ReturnsGeohashStrings()
    {
        SkipIfNoRedis();
        var key = $"test:geo:{Guid.NewGuid()}";
        try
        {
            await _client!.Geo.AddAsync(key, new GeoEntry(13.361389, 38.115556, "Palermo"));
            var hashes = await _client.Geo.HashAsync(key, "Palermo");
            Assert.Single(hashes);
            Assert.False(string.IsNullOrEmpty(hashes[0]));
        }
        finally
        {
            await _client!.Keys.DelAsync(key);
        }
    }

    [Fact]
    public async Task Search_ByRadius_FindsMembers()
    {
        SkipIfNoRedis();
        var key = $"test:geo:{Guid.NewGuid()}";
        try
        {
            await _client!.Geo.AddAsync(key,
                new GeoEntry(13.361389, 38.115556, "Palermo"),
                new GeoEntry(15.087269, 37.502669, "Catania"));

            var results = await _client.Geo.SearchAsync(key, new GeoSearchQuery
            {
                FromLonLat = (15, 37),
                ByRadius = (200, GeoUnit.Kilometers),
                WithDist = true,
                WithCoord = true
            });

            Assert.NotEmpty(results);
            Assert.Contains(results, r => r.Member == "Catania");
            Assert.NotNull(results[0].Distance);
        }
        finally
        {
            await _client!.Keys.DelAsync(key);
        }
    }

    [Fact]
    public async Task SearchStore_StoresResults()
    {
        SkipIfNoRedis();
        var key = $"test:geo:{Guid.NewGuid()}";
        var dest = $"test:geo:store:{Guid.NewGuid()}";
        try
        {
            await _client!.Geo.AddAsync(key,
                new GeoEntry(13.361389, 38.115556, "Palermo"),
                new GeoEntry(15.087269, 37.502669, "Catania"));

            var count = await _client.Geo.SearchStoreAsync(dest, key, new GeoSearchQuery
            {
                FromMember = "Palermo",
                ByRadius = (200, GeoUnit.Kilometers)
            });

            Assert.True(count >= 1);
            Assert.True(await _client.Keys.ExistsAsync(dest) > 0);
        }
        finally
        {
            await _client!.Keys.DelAsync(key, dest);
        }
    }
}
