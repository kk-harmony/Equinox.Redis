using System;
using System.Threading.Tasks;

namespace Equinoctial.Redis.Abstractions;

/// <summary>
/// High-level queue (FIFO) abstraction over Redis lists with JSON serialization.
/// </summary>
public sealed class RedisQueue<T> : IRedisQueue<T>
{
    private readonly RedisClient _client;
    private readonly string _key;

    /// <inheritdoc />
    public string Key => _key;

    /// <summary>
    /// Creates a new Redis queue with the specified key.
    /// </summary>
    public RedisQueue(RedisClient client, string key)
    {
        _client = client ?? throw new ArgumentNullException(nameof(client));
        _key = key ?? throw new ArgumentNullException(nameof(key));
    }

    /// <inheritdoc />
    public async Task EnqueueAsync(T item)
    {
        var serialized = RedisSerializer.SerializeValue(item);
        await _client.Lists.RPushAsync(_key, serialized);
    }

    /// <inheritdoc />
    public async Task<T?> DequeueAsync()
    {
        var value = await _client.Lists.LPopAsync(_key);
        
        if (value == null)
            return default;

        return RedisSerializer.DeserializeValue<T>(value);
    }

    /// <inheritdoc />
    public async Task<T?> PeekAsync()
    {
        var value = await _client.Lists.LIndexAsync(_key, 0);
        
        if (value == null)
            return default;

        return RedisSerializer.DeserializeValue<T>(value);
    }

    /// <inheritdoc />
    public Task<long> LengthAsync()
    {
        return _client.Lists.LLenAsync(_key);
    }

    /// <inheritdoc />
    public Task ClearAsync()
    {
        return _client.Keys.DelAsync(_key);
    }

    /// <inheritdoc />
    public async Task<T?[]> GetAllAsync()
    {
        var values = await _client.Lists.LRangeAsync(_key, 0, -1);
        var result = new T?[values.Length];

        for (int i = 0; i < values.Length; i++)
        {
            result[i] = RedisSerializer.DeserializeValue<T>(values[i]);
        }

        return result;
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
}
