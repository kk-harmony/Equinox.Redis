using System;
using System.Threading.Tasks;
using Equinoctial.Redis.Commands;

namespace Equinoctial.Redis.Abstractions;

/// <summary>
/// High-level cache abstraction over Redis strings with JSON serialization.
/// </summary>
public sealed class RedisCache : IRedisCache
{
    private readonly RedisClient _client;
    private readonly string _keyPrefix;

    /// <inheritdoc />
    public string KeyPrefix => _keyPrefix;

    /// <summary>
    /// Creates a new Redis cache with the specified key prefix.
    /// </summary>
    public RedisCache(RedisClient client, string keyPrefix = "")
    {
        _client = client ?? throw new ArgumentNullException(nameof(client));
        _keyPrefix = keyPrefix ?? string.Empty;
    }

    private string GetFullKey(string key) =>
        string.IsNullOrEmpty(_keyPrefix) ? key : $"{_keyPrefix}:{key}";

    /// <inheritdoc />
    public async Task SetAsync<T>(string key, T value, TimeSpan? expiry = null)
    {
        var fullKey = GetFullKey(key);
        var serialized = RedisSerializer.SerializeValue(value);

        if (expiry.HasValue)
        {
            await _client.Strings.SetWithOptionsAsync(
                fullKey, serialized,
                expiry: expiry,
                condition: SetCondition.None);
        }
        else
        {
            await _client.Strings.SetAsync(fullKey, serialized);
        }
    }

    /// <inheritdoc />
    public async Task<T?> GetAsync<T>(string key)
    {
        var fullKey = GetFullKey(key);
        var value = await _client.Strings.GetAsync(fullKey);

        if (value == null)
            return default;

        return RedisSerializer.DeserializeValue<T>(value);
    }

    /// <inheritdoc />
    public async Task<bool> ExistsAsync(string key)
    {
        var fullKey = GetFullKey(key);
        return await _client.Keys.ExistsAsync(fullKey) > 0;
    }

    /// <inheritdoc />
    public async Task<bool> RemoveAsync(string key)
    {
        var fullKey = GetFullKey(key);
        return await _client.Keys.DelAsync(fullKey) > 0;
    }

    /// <inheritdoc />
    public async Task<T?> GetOrSetAsync<T>(string key, Func<Task<T>> factory, TimeSpan? expiry = null)
    {
        var existing = await GetAsync<T>(key);
        if (existing != null)
            return existing;

        var value = await factory();
        await SetAsync(key, value, expiry);
        return value;
    }

    /// <inheritdoc />
    public async Task<bool> SetExpiryAsync(string key, TimeSpan expiry)
    {
        var fullKey = GetFullKey(key);
        return await _client.Keys.ExpireAsync(fullKey, expiry);
    }

    /// <inheritdoc />
    public async Task<TimeSpan?> GetTimeToLiveAsync(string key)
    {
        var fullKey = GetFullKey(key);
        var ttl = await _client.Keys.TtlAsync(fullKey);

        if (ttl < 0)
            return null;

        return TimeSpan.FromSeconds(ttl);
    }
}
