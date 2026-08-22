using System;
using System.Threading.Tasks;

namespace Equinoctial.Redis.Abstractions;

/// <summary>
/// High-level interface for Redis counter operations.
/// </summary>
public interface IRedisCounter
{
    /// <summary>
    /// Gets the key prefix used for all operations.
    /// </summary>
    string KeyPrefix { get; }

    /// <summary>
    /// Increments the counter by 1.
    /// </summary>
    Task<long> IncrementAsync(string key);

    /// <summary>
    /// Increments the counter by the specified amount.
    /// </summary>
    Task<long> IncrementByAsync(string key, long amount);

    /// <summary>
    /// Decrements the counter by 1.
    /// </summary>
    Task<long> DecrementAsync(string key);

    /// <summary>
    /// Decrements the counter by the specified amount.
    /// </summary>
    Task<long> DecrementByAsync(string key, long amount);

    /// <summary>
    /// Gets the current counter value.
    /// </summary>
    Task<long> GetAsync(string key);

    /// <summary>
    /// Sets the counter to a specific value.
    /// </summary>
    Task SetAsync(string key, long value);

    /// <summary>
    /// Resets the counter to zero.
    /// </summary>
    Task ResetAsync(string key);

    /// <summary>
    /// Sets the expiry time for the counter.
    /// </summary>
    Task<bool> SetExpiryAsync(string key, TimeSpan expiry);

    /// <summary>
    /// Gets the remaining time to live for the counter.
    /// </summary>
    Task<TimeSpan?> GetTimeToLiveAsync(string key);
}
