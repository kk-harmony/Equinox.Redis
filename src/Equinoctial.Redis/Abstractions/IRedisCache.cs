using System;
using System.Threading.Tasks;

namespace Equinoctial.Redis.Abstractions;

/// <summary>
/// High-level interface for Redis cache operations with JSON serialization.
/// </summary>
public interface IRedisCache
{
    /// <summary>
    /// Gets the key prefix used for all operations.
    /// </summary>
    string KeyPrefix { get; }

    /// <summary>
    /// Sets a value in the cache.
    /// </summary>
    Task SetAsync<T>(string key, T value, TimeSpan? expiry = null);

    /// <summary>
    /// Gets a value from the cache.
    /// </summary>
    Task<T?> GetAsync<T>(string key);

    /// <summary>
    /// Checks if a key exists in the cache.
    /// </summary>
    Task<bool> ExistsAsync(string key);

    /// <summary>
    /// Removes a key from the cache.
    /// </summary>
    Task<bool> RemoveAsync(string key);

    /// <summary>
    /// Gets a value from cache or sets it using the factory if not present.
    /// </summary>
    Task<T?> GetOrSetAsync<T>(string key, Func<Task<T>> factory, TimeSpan? expiry = null);

    /// <summary>
    /// Sets the expiry time for a key.
    /// </summary>
    Task<bool> SetExpiryAsync(string key, TimeSpan expiry);

    /// <summary>
    /// Gets the remaining time to live for a key.
    /// </summary>
    Task<TimeSpan?> GetTimeToLiveAsync(string key);
}
