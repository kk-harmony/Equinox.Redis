using System;
using System.Threading.Tasks;

namespace Equinoctial.Redis.Abstractions;

/// <summary>
/// High-level counter abstraction over Redis strings using INCR/DECR.
/// </summary>
public sealed class RedisCounter : IRedisCounter
{
    private readonly RedisClient _client;
    private readonly string _keyPrefix;

    /// <inheritdoc />
    public string KeyPrefix => _keyPrefix;

    /// <summary>
    /// Creates a new Redis counter with the specified key prefix.
    /// </summary>
    public RedisCounter(RedisClient client, string keyPrefix = "")
    {
        _client = client ?? throw new ArgumentNullException(nameof(client));
        _keyPrefix = keyPrefix ?? string.Empty;
    }

    private string GetFullKey(string key) =>
        string.IsNullOrEmpty(_keyPrefix) ? key : $"{_keyPrefix}:{key}";

    /// <inheritdoc />
    public Task<long> IncrementAsync(string key)
    {
        var fullKey = GetFullKey(key);
        return _client.Strings.IncrAsync(fullKey).AsTask();
    }

    /// <inheritdoc />
    public Task<long> IncrementByAsync(string key, long amount)
    {
        var fullKey = GetFullKey(key);
        return _client.Strings.IncrByAsync(fullKey, amount);
    }

    /// <inheritdoc />
    public Task<long> DecrementAsync(string key)
    {
        var fullKey = GetFullKey(key);
        return _client.Strings.DecrAsync(fullKey);
    }

    /// <inheritdoc />
    public Task<long> DecrementByAsync(string key, long amount)
    {
        var fullKey = GetFullKey(key);
        return _client.Strings.DecrByAsync(fullKey, amount);
    }

    /// <inheritdoc />
    public async Task<long> GetAsync(string key)
    {
        var fullKey = GetFullKey(key);
        var value = await _client.Strings.GetAsync(fullKey);
        
        if (string.IsNullOrEmpty(value))
            return 0;

        return long.Parse(value);
    }

    /// <inheritdoc />
    public async Task SetAsync(string key, long value)
    {
        var fullKey = GetFullKey(key);
        await _client.Strings.SetAsync(fullKey, value.ToString());
    }

    /// <inheritdoc />
    public async Task ResetAsync(string key)
    {
        var fullKey = GetFullKey(key);
        await _client.Strings.SetAsync(fullKey, "0");
    }

    /// <inheritdoc />
    public Task<bool> SetExpiryAsync(string key, TimeSpan expiry)
    {
        var fullKey = GetFullKey(key);
        return _client.Keys.ExpireAsync(fullKey, expiry);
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
