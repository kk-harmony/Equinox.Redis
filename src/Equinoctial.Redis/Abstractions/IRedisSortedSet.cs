using System;
using System.Threading.Tasks;

namespace Equinoctial.Redis.Abstractions;

/// <summary>
/// High-level interface for Redis sorted set operations with JSON serialization.
/// </summary>
public interface IRedisSortedSet<T>
{
    /// <summary>
    /// Gets the key used for the sorted set.
    /// </summary>
    string Key { get; }

    /// <summary>
    /// Adds a member with the specified score.
    /// </summary>
    Task<bool> AddAsync(T member, double score);

    /// <summary>
    /// Removes a member from the sorted set.
    /// </summary>
    Task<bool> RemoveAsync(T member);

    /// <summary>
    /// Gets the score of a member.
    /// </summary>
    Task<double?> GetScoreAsync(T member);

    /// <summary>
    /// Gets the rank (0-based) of a member (lowest to highest).
    /// </summary>
    Task<long?> GetRankAsync(T member);

    /// <summary>
    /// Gets the reverse rank (0-based) of a member (highest to lowest).
    /// </summary>
    Task<long?> GetReverseRankAsync(T member);

    /// <summary>
    /// Increments the score of a member.
    /// </summary>
    Task<double> IncrementScoreAsync(T member, double increment);

    /// <summary>
    /// Gets the number of members in the sorted set.
    /// </summary>
    Task<long> CountAsync();

    /// <summary>
    /// Gets members by rank range (lowest to highest).
    /// </summary>
    Task<T?[]> GetRangeByRankAsync(long start, long stop);

    /// <summary>
    /// Gets members by score range.
    /// </summary>
    Task<T?[]> GetRangeByScoreAsync(double min, double max);

    /// <summary>
    /// Gets the top N members by score (highest first).
    /// </summary>
    Task<T?[]> GetTopAsync(int count);

    /// <summary>
    /// Gets the bottom N members by score (lowest first).
    /// </summary>
    Task<T?[]> GetBottomAsync(int count);

    /// <summary>
    /// Clears all members from the sorted set.
    /// </summary>
    Task ClearAsync();

    /// <summary>
    /// Sets the expiry time for the sorted set.
    /// </summary>
    Task<bool> SetExpiryAsync(TimeSpan expiry);

    /// <summary>
    /// Gets the remaining time to live for the sorted set.
    /// </summary>
    Task<TimeSpan?> GetTimeToLiveAsync();
}
