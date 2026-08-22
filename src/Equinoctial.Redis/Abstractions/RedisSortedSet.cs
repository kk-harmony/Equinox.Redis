using System;
using System.Threading.Tasks;

namespace Equinoctial.Redis.Abstractions;

/// <summary>
/// High-level sorted set abstraction over Redis sorted sets with JSON serialization.
/// </summary>
public sealed class RedisSortedSet<T> : IRedisSortedSet<T>
{
    private readonly RedisClient _client;
    private readonly string _key;

    /// <inheritdoc />
    public string Key => _key;

    /// <summary>
    /// Creates a new Redis sorted set with the specified key.
    /// </summary>
    public RedisSortedSet(RedisClient client, string key)
    {
        _client = client ?? throw new ArgumentNullException(nameof(client));
        _key = key ?? throw new ArgumentNullException(nameof(key));
    }

    /// <inheritdoc />
    public async Task<bool> AddAsync(T member, double score)
    {
        var serialized = RedisSerializer.SerializeValue(member);
        var added = await _client.SortedSets.ZAddAsync(_key, (score, serialized));
        return added > 0;
    }

    /// <inheritdoc />
    public async Task<bool> RemoveAsync(T member)
    {
        var serialized = RedisSerializer.SerializeValue(member);
        var removed = await _client.SortedSets.ZRemAsync(_key, serialized);
        return removed > 0;
    }

    /// <inheritdoc />
    public Task<double?> GetScoreAsync(T member)
    {
        var serialized = RedisSerializer.SerializeValue(member);
        return _client.SortedSets.ZScoreAsync(_key, serialized);
    }

    /// <inheritdoc />
    public Task<long?> GetRankAsync(T member)
    {
        var serialized = RedisSerializer.SerializeValue(member);
        return _client.SortedSets.ZRankAsync(_key, serialized);
    }

    /// <inheritdoc />
    public Task<long?> GetReverseRankAsync(T member)
    {
        var serialized = RedisSerializer.SerializeValue(member);
        return _client.SortedSets.ZRevRankAsync(_key, serialized);
    }

    /// <inheritdoc />
    public Task<double> IncrementScoreAsync(T member, double increment)
    {
        var serialized = RedisSerializer.SerializeValue(member);
        return _client.SortedSets.ZIncrByAsync(_key, increment, serialized);
    }

    /// <inheritdoc />
    public Task<long> CountAsync()
    {
        return _client.SortedSets.ZCardAsync(_key);
    }

    /// <inheritdoc />
    public async Task<T?[]> GetRangeByRankAsync(long start, long stop)
    {
        var members = await _client.SortedSets.ZRangeAsync(_key, start, stop);
        return DeserializeArray(members);
    }

    /// <inheritdoc />
    public async Task<T?[]> GetRangeByScoreAsync(double min, double max)
    {
        var members = await _client.SortedSets.Range.ZRangeByScoreAsync(_key, min, max);
        return DeserializeArray(members);
    }

    /// <inheritdoc />
    public async Task<T?[]> GetTopAsync(int count)
    {
        var members = await _client.SortedSets.ZRevRangeAsync(_key, 0, count - 1);
        return DeserializeArray(members);
    }

    /// <inheritdoc />
    public async Task<T?[]> GetBottomAsync(int count)
    {
        var members = await _client.SortedSets.ZRangeAsync(_key, 0, count - 1);
        return DeserializeArray(members);
    }

    /// <inheritdoc />
    public Task ClearAsync()
    {
        return _client.Keys.DelAsync(_key);
    }

    /// <inheritdoc />
    public Task<bool> SetExpiryAsync(TimeSpan expiry)
    {
        return _client.Keys.ExpireAsync(_key, expiry);
    }

    /// <inheritdoc />
    public async Task<TimeSpan?> GetTimeToLiveAsync()
    {
        var ttl = await _client.Keys.TtlAsync(_key);

        if (ttl < 0)
            return null;

        return TimeSpan.FromSeconds(ttl);
    }

    private static T?[] DeserializeArray(string[] members)
    {
        var result = new T?[members.Length];
        for (int i = 0; i < members.Length; i++)
        {
            result[i] = RedisSerializer.DeserializeValue<T>(members[i]);
        }
        return result;
    }
}
