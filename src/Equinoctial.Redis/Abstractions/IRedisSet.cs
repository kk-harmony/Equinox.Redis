using System;
using System.Threading.Tasks;

namespace Equinoctial.Redis.Abstractions;

/// <summary>
/// High-level interface for Redis set operations with JSON serialization.
/// </summary>
public interface IRedisSet<T>
{
    /// <summary>
    /// Gets the key used for the set.
    /// </summary>
    string Key { get; }

    /// <summary>
    /// Adds a member to the set.
    /// </summary>
    Task<bool> AddAsync(T member);

    /// <summary>
    /// Removes a member from the set.
    /// </summary>
    Task<bool> RemoveAsync(T member);

    /// <summary>
    /// Checks if a member exists in the set.
    /// </summary>
    Task<bool> ContainsAsync(T member);

    /// <summary>
    /// Gets the number of members in the set.
    /// </summary>
    Task<long> CountAsync();

    /// <summary>
    /// Gets all members of the set.
    /// </summary>
    Task<T?[]> GetAllAsync();

    /// <summary>
    /// Gets a random member without removing it.
    /// </summary>
    Task<T?> GetRandomAsync();

    /// <summary>
    /// Removes and returns a random member.
    /// </summary>
    Task<T?> PopAsync();

    /// <summary>
    /// Clears all members from the set.
    /// </summary>
    Task ClearAsync();

    /// <summary>
    /// Sets the expiry time for the set.
    /// </summary>
    Task<bool> SetExpiryAsync(TimeSpan expiry);

    /// <summary>
    /// Gets the remaining time to live for the set.
    /// </summary>
    Task<TimeSpan?> GetTimeToLiveAsync();
}
