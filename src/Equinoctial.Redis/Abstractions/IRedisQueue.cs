using System;
using System.Threading.Tasks;

namespace Equinoctial.Redis.Abstractions;

/// <summary>
/// High-level interface for Redis queue operations (FIFO) with JSON serialization.
/// </summary>
public interface IRedisQueue<T>
{
    /// <summary>
    /// Gets the key used for the queue.
    /// </summary>
    string Key { get; }

    /// <summary>
    /// Adds an item to the end of the queue.
    /// </summary>
    Task EnqueueAsync(T item);

    /// <summary>
    /// Removes and returns an item from the front of the queue.
    /// </summary>
    Task<T?> DequeueAsync();

    /// <summary>
    /// Returns the item at the front without removing it.
    /// </summary>
    Task<T?> PeekAsync();

    /// <summary>
    /// Gets the number of items in the queue.
    /// </summary>
    Task<long> LengthAsync();

    /// <summary>
    /// Clears all items from the queue.
    /// </summary>
    Task ClearAsync();

    /// <summary>
    /// Gets all items without removing them.
    /// </summary>
    Task<T?[]> GetAllAsync();

    /// <summary>
    /// Sets the expiry time for the queue.
    /// </summary>
    Task<bool> SetExpiryAsync(TimeSpan expiry);

    /// <summary>
    /// Gets the remaining time to live for the queue.
    /// </summary>
    Task<TimeSpan?> GetTimeToLiveAsync();
}
