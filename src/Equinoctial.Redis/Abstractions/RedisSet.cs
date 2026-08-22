using System;
using System.Threading.Tasks;

namespace Equinoctial.Redis.Abstractions;

/// <summary>
/// High-level set abstraction over Redis sets with JSON serialization.
/// </summary>
public sealed class RedisSet<T> : IRedisSet<T>
{
    private readonly RedisClient _client;
    private readonly string _key;

    /// <inheritdoc />
    public string Key => _key;

    /// <summary>
    /// Creates a new Redis set with the specified key.
    /// </summary>
    public RedisSet(RedisClient client, string key)
    {
        _client = client ?? throw new ArgumentNullException(nameof(client));
        _key = key ?? throw new ArgumentNullException(nameof(key));
    }

    /// <inheritdoc />
    public async Task<bool> AddAsync(T member)
    {
        var serialized = RedisSerializer.SerializeValue(member);
        var added = await _client.Sets.SAddAsync(_key, serialized);
        return added > 0;
    }

    /// <inheritdoc />
    public async Task<bool> RemoveAsync(T member)
    {
        var serialized = RedisSerializer.SerializeValue(member);
        var removed = await _client.Sets.SRemAsync(_key, serialized);
        return removed > 0;
    }

    /// <inheritdoc />
    public Task<bool> ContainsAsync(T member)
    {
        var serialized = RedisSerializer.SerializeValue(member);
        return _client.Sets.SIsMemberAsync(_key, serialized);
    }

    /// <inheritdoc />
    public Task<long> CountAsync()
    {
        return _client.Sets.SCardAsync(_key);
    }

    /// <inheritdoc />
    public async Task<T?[]> GetAllAsync()
    {
        var members = await _client.Sets.SMembersAsync(_key);
        var result = new T?[members.Length];

        for (int i = 0; i < members.Length; i++)
        {
            result[i] = RedisSerializer.DeserializeValue<T>(members[i]);
        }

        return result;
    }

    /// <inheritdoc />
    public async Task<T?> GetRandomAsync()
    {
        var member = await _client.Sets.SRandMemberAsync(_key);
        
        if (member == null)
            return default;

        return RedisSerializer.DeserializeValue<T>(member);
    }

    /// <inheritdoc />
    public async Task<T?> PopAsync()
    {
        var member = await _client.Sets.SPopAsync(_key);
        
        if (member == null)
            return default;

        return RedisSerializer.DeserializeValue<T>(member);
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
}
