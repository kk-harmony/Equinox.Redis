using System;
using System.Collections.Generic;
using System.Threading.Tasks;

namespace Equinoctial.Redis.Abstractions;

/// <summary>
/// High-level hash map abstraction over Redis hashes with POCO mapping support.
/// </summary>
public sealed class RedisHashMap : IRedisHashMap
{
    private readonly RedisClient _client;
    private readonly string _key;

    /// <inheritdoc />
    public string Key => _key;

    /// <summary>
    /// Creates a new Redis hash map with the specified key.
    /// </summary>
    public RedisHashMap(RedisClient client, string key)
    {
        _client = client ?? throw new ArgumentNullException(nameof(client));
        _key = key ?? throw new ArgumentNullException(nameof(key));
    }

    /// <inheritdoc />
    public Task<bool> SetFieldAsync(string field, string value)
    {
        return _client.Hashes.HSetAsync(_key, field, value).AsTask();
    }

    /// <inheritdoc />
    public Task SetFieldsAsync(Dictionary<string, string> fields)
    {
        return _client.Hashes.HMSetAsync(_key, fields);
    }

    /// <inheritdoc />
    public Task<string?> GetFieldAsync(string field)
    {
        return _client.Hashes.HGetAsync(_key, field).AsTask();
    }

    /// <inheritdoc />
    public async Task<Dictionary<string, string?>> GetFieldsAsync(params string[] fields)
    {
        var values = await _client.Hashes.HMGetAsync(_key, fields);
        var result = new Dictionary<string, string?>();
        
        for (int i = 0; i < fields.Length; i++)
        {
            result[fields[i]] = values[i];
        }

        return result;
    }

    /// <inheritdoc />
    public Task<Dictionary<string, string>> GetAllAsync()
    {
        return _client.Hashes.HGetAllAsync(_key);
    }

    /// <inheritdoc />
    public Task<bool> FieldExistsAsync(string field)
    {
        return _client.Hashes.HExistsAsync(_key, field);
    }

    /// <inheritdoc />
    public async Task<bool> DeleteFieldAsync(string field)
    {
        return await _client.Hashes.HDelAsync(_key, field) > 0;
    }

    /// <inheritdoc />
    public Task<long> GetFieldCountAsync()
    {
        return _client.Hashes.HLenAsync(_key);
    }

    /// <inheritdoc />
    public Task<string[]> GetFieldNamesAsync()
    {
        return _client.Hashes.HKeysAsync(_key);
    }

    /// <inheritdoc />
    public Task<long> IncrementFieldAsync(string field, long increment = 1)
    {
        return _client.Hashes.HIncrByAsync(_key, field, increment);
    }

    /// <inheritdoc />
    public Task SetObjectAsync<T>(T obj) where T : class
    {
        var entries = RedisHashMapper.ToHashEntries(obj);
        return SetFieldsAsync(entries);
    }

    /// <inheritdoc />
    public async Task<T?> GetObjectAsync<T>() where T : class, new()
    {
        var entries = await GetAllAsync();
        
        if (entries.Count == 0)
            return default;

        var dict = new Dictionary<string, string?>();
        foreach (var entry in entries)
        {
            dict[entry.Key] = entry.Value;
        }

        return RedisHashMapper.FromHashEntries<T>(dict);
    }

    /// <inheritdoc />
    public Task UpdateFieldsAsync<T>(T? oldObj, T newObj) where T : class
    {
        var changed = RedisHashMapper.GetChangedFields(oldObj, newObj);
        
        if (changed.Count == 0)
            return Task.CompletedTask;

        return SetFieldsAsync(changed);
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
